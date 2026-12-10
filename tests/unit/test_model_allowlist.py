# -*- coding: utf-8 -*-
"""
ALLOWED_MODELS: only the listed models are shown by /v1/models and accepted by
/v1/messages and /v1/chat/completions. A refused model must never reach account
selection or Kiro.
"""

from unittest.mock import patch

import pytest

from kiro.account_manager import AccountManager
from kiro.model_allowlist import filter_model_list, is_model_allowed

ALLOW = ["claude-opus-5.5", "claude-sonnet-5.5", "claude-haiku-5.5"]


@pytest.fixture
def allowlist():
    with patch("kiro.config.ALLOWED_MODELS", ALLOW):
        yield


class TestMatching:
    @pytest.mark.parametrize("name", [
        "claude-opus-5.5", "claude-opus-5-5", "claude-opus-5.5[1M]", "Claude-Opus-5.5",
        "claude-sonnet-5-5", "claude-haiku-5.5", "claude-opus-5-5-20261001",
    ])
    def test_allowed_spellings(self, allowlist, name):
        assert is_model_allowed(name)

    @pytest.mark.parametrize("name", [
        "claude-opus-5", "claude-sonnet-5", "claude-opus-4.8", "gpt-5.6-sol",
        "auto", "auto-kiro", "opus-5.5", "claude-opus-5.55", "", None,
    ])
    def test_refused(self, allowlist, name):
        assert not is_model_allowed(name)

    def test_no_allowlist_means_everything_allowed(self):
        with patch("kiro.config.ALLOWED_MODELS", []):
            assert is_model_allowed("claude-opus-4.8")
            assert filter_model_list(["a", "b"]) == ["a", "b"]

    def test_filter_keeps_only_allowed(self, allowlist):
        assert filter_model_list(["claude-opus-5", "claude-opus-5.5", "gpt-5.6-sol", "claude-haiku-5.5"]) == [
            "claude-opus-5.5", "claude-haiku-5.5"]


class TestRoutes:
    def _spy_selection(self):
        calls = []

        async def spy(self, *a, **k):
            calls.append(a)
            return None
        return calls, patch.object(AccountManager, "get_next_account", spy)

    def test_models_endpoint_lists_only_allowed(self, test_client, valid_proxy_api_key, allowlist):
        r = test_client.get("/v1/models", headers={"Authorization": f"Bearer {valid_proxy_api_key}"})
        assert r.status_code == 200
        ids = {m["id"] for m in r.json()["data"]}
        assert ids == set(ALLOW), ids

    def test_models_endpoint_unchanged_without_allowlist(self, test_client, valid_proxy_api_key):
        with patch("kiro.config.ALLOWED_MODELS", []):
            r = test_client.get("/v1/models", headers={"Authorization": f"Bearer {valid_proxy_api_key}"})
        ids = {m["id"] for m in r.json()["data"]}
        assert "claude-opus-4.8" in ids and "claude-opus-5.5" in ids

    def test_anthropic_refuses_disallowed_before_upstream(self, test_client, valid_proxy_api_key, allowlist):
        calls, p = self._spy_selection()
        with p, patch("kiro.http_client.KiroHttpClient.request_with_retry") as upstream:
            r = test_client.post("/v1/messages", headers={"x-api-key": valid_proxy_api_key}, json={
                "model": "claude-opus-5", "max_tokens": 10, "messages": [{"role": "user", "content": "hi"}]})
        assert r.status_code == 400
        body = r.json()
        assert body["type"] == "error" and body["error"]["type"] == "invalid_request_error"
        assert "claude-opus-5" in body["error"]["message"]
        assert not calls and not upstream.called

    def test_anthropic_refuses_web_search_path_too(self, test_client, valid_proxy_api_key, allowlist):
        with patch("kiro.routes_anthropic.handle_native_web_search") as ws:
            r = test_client.post("/v1/messages", headers={"x-api-key": valid_proxy_api_key}, json={
                "model": "gpt-5.6-sol", "max_tokens": 10, "messages": [{"role": "user", "content": "hi"}],
                "tools": [{"type": "web_search_20250305", "name": "web_search"}]})
        assert r.status_code == 400 and not ws.called

    def test_openai_refuses_disallowed_before_upstream(self, test_client, valid_proxy_api_key, allowlist):
        calls, p = self._spy_selection()
        with p, patch("kiro.http_client.KiroHttpClient.request_with_retry") as upstream:
            r = test_client.post("/v1/chat/completions", headers={"Authorization": f"Bearer {valid_proxy_api_key}"},
                                 json={"model": "gpt-5.6-sol", "messages": [{"role": "user", "content": "hi"}]})
        assert r.status_code == 400
        err = r.json()["error"]
        assert err["code"] == "model_not_found" and err["param"] == "model"
        assert not calls and not upstream.called

    def test_allowed_model_goes_through(self, test_client, valid_proxy_api_key, allowlist):
        sent = []

        async def fake(self_client, method, url, json_data, stream=False, **kw):
            sent.append(json_data)
            raise RuntimeError("stop after capture")

        with patch("kiro.http_client.KiroHttpClient.request_with_retry", new=fake):
            test_client.post("/v1/messages", headers={"x-api-key": valid_proxy_api_key}, json={
                "model": "claude-opus-5-5", "max_tokens": 10, "messages": [{"role": "user", "content": "hi"}]})
        assert sent, "allowed model should reach upstream"
        assert sent[0]["conversationState"]["currentMessage"]["userInputMessage"]["modelId"] == "claude-opus-5.5"
