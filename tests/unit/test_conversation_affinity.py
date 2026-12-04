# -*- coding: utf-8 -*-
"""
Conversation cache affinity: the conversationId sent to Kiro must stay the same
across the turns of one client session (so Kiro's server-side prefix cache can
hit) and must differ between sessions and between gateway users.
"""

import json
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from kiro.models_anthropic import AnthropicMessagesRequest
from kiro.models_openai import ChatCompletionRequest
from kiro.utils import resolve_conversation_id


def _anthropic(messages, metadata=None):
    return AnthropicMessagesRequest(
        model="claude-sonnet-4-5", max_tokens=100, messages=messages, metadata=metadata
    )


def _claude_code_metadata(session_id):
    return {"user_id": json.dumps({"device_id": "dev-1", "account_uuid": "", "session_id": session_id})}


TURN1 = [{"role": "user", "content": "refactor foo.py"}]
TURN2 = TURN1 + [
    {"role": "assistant", "content": "done"},
    {"role": "user", "content": "now add tests"},
]


class TestResolveConversationId:
    def test_claude_code_session_id_is_stable_across_turns(self):
        meta = _claude_code_metadata("sess-abc")
        id1, src1 = resolve_conversation_id(_anthropic(TURN1, meta), "u1")
        id2, src2 = resolve_conversation_id(_anthropic(TURN2, meta), "u1")
        assert id1 == id2
        assert src1 == src2 == "metadata.user_id.session_id"
        uuid.UUID(id1)  # always a valid UUID upstream

    def test_different_sessions_get_different_ids(self):
        a, _ = resolve_conversation_id(_anthropic(TURN1, _claude_code_metadata("s1")), "u1")
        b, _ = resolve_conversation_id(_anthropic(TURN1, _claude_code_metadata("s2")), "u1")
        assert a != b

    def test_device_id_alone_is_not_used(self):
        """device_id is per machine; keying on it would merge every conversation."""
        meta = {"user_id": json.dumps({"device_id": "dev-1", "session_id": ""})}
        _, src = resolve_conversation_id(_anthropic(TURN1, meta), "u1")
        assert src == "first_message"

    def test_first_message_fallback_is_stable_as_conversation_grows(self):
        id1, src = resolve_conversation_id(_anthropic(TURN1), "u1")
        id2, _ = resolve_conversation_id(_anthropic(TURN2), "u1")
        assert src == "first_message"
        assert id1 == id2

    def test_same_first_message_different_users_do_not_collide(self):
        a, _ = resolve_conversation_id(_anthropic(TURN1), "alice")
        b, _ = resolve_conversation_id(_anthropic(TURN1), "bob")
        assert a != b

    def test_same_session_id_different_users_do_not_collide(self):
        meta = _claude_code_metadata("sess-abc")
        a, _ = resolve_conversation_id(_anthropic(TURN1, meta), "alice")
        b, _ = resolve_conversation_id(_anthropic(TURN1, meta), "bob")
        assert a != b

    @pytest.mark.parametrize("placeholder", ["user", "anonymous", "  ", "x" * 300, "a\nb"])
    def test_placeholder_or_bad_ids_fall_through(self, placeholder):
        req = ChatCompletionRequest(model="m", messages=TURN1, user=placeholder)
        _, src = resolve_conversation_id(req, "u1")
        assert src == "first_message"

    def test_openai_user_field(self):
        req1 = ChatCompletionRequest(model="m", messages=TURN1, user="chat-42")
        req2 = ChatCompletionRequest(model="m", messages=TURN2, user="chat-42")
        id1, src = resolve_conversation_id(req1, "u1")
        id2, _ = resolve_conversation_id(req2, "u1")
        assert src == "user" and id1 == id2

    def test_prompt_cache_key_has_priority(self):
        req = ChatCompletionRequest(model="m", messages=TURN1, user="chat-42", prompt_cache_key="pck-1")
        _, src = resolve_conversation_id(req, "u1")
        assert src == "prompt_cache_key"

    def test_disabled_returns_random_ids(self):
        with patch("kiro.config.CONVERSATION_CACHE_AFFINITY", False):
            a, src = resolve_conversation_id(_anthropic(TURN1), "u1")
            b, _ = resolve_conversation_id(_anthropic(TURN1), "u1")
        assert src == "disabled" and a != b

    def test_no_identity_and_no_user_message_is_random(self):
        req = SimpleNamespace(messages=[{"role": "assistant", "content": "hi"}])
        a, src = resolve_conversation_id(req, "u1")
        b, _ = resolve_conversation_id(req, "u1")
        assert src == "random" and a != b

    def test_content_block_first_message(self):
        blocks = [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
        id1, src = resolve_conversation_id(_anthropic(blocks), "u1")
        id2, _ = resolve_conversation_id(
            _anthropic(blocks + [{"role": "assistant", "content": "x"}, {"role": "user", "content": "y"}]), "u1"
        )
        assert src == "first_message" and id1 == id2


class TestRouteSendsStableConversationId:
    """End to end through /v1/messages: capture the payload actually sent upstream."""

    def _capture(self, test_client, api_key, messages, metadata=None):
        captured = []

        async def fake_request(self_client, method, url, json_data, stream=False, **kw):
            captured.append(json_data)
            raise RuntimeError("stop after capture")

        body = {"model": "claude-sonnet-4-5", "max_tokens": 100, "messages": messages}
        if metadata:
            body["metadata"] = metadata
        with patch("kiro.http_client.KiroHttpClient.request_with_retry", new=fake_request):
            try:
                test_client.post("/v1/messages", headers={"x-api-key": api_key}, json=body)
            except Exception:
                pass
        assert captured, "upstream request was not reached"
        return captured[0]["conversationState"]["conversationId"]

    def test_two_turns_same_session_share_conversation_id(self, test_client, valid_proxy_api_key):
        meta = _claude_code_metadata("sess-route")
        id1 = self._capture(test_client, valid_proxy_api_key, TURN1, meta)
        id2 = self._capture(test_client, valid_proxy_api_key, TURN2, meta)
        assert id1 == id2

    def test_different_sessions_differ(self, test_client, valid_proxy_api_key):
        id1 = self._capture(test_client, valid_proxy_api_key, TURN1, _claude_code_metadata("s-a"))
        id2 = self._capture(test_client, valid_proxy_api_key, TURN1, _claude_code_metadata("s-b"))
        assert id1 != id2
