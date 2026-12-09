# -*- coding: utf-8 -*-
"""
Session-to-account affinity: Kiro's prefix cache lives on one account, so every
turn of a conversation must prefer the same account, while many conversations
still spread across all accounts and failover still works.
"""

import time
from collections import Counter
from unittest.mock import MagicMock, patch

import pytest

from kiro.account_manager import Account, AccountManager, _rendezvous_order


def _manager(tmp_path, names, mode="round_robin"):
    m = AccountManager(
        credentials_file=str(tmp_path / "credentials.json"),
        state_file=str(tmp_path / "state.json"),
    )
    m._accounts = {
        n: Account(id=n, auth_manager=MagicMock(), models_cached_at=0.0, current_usage=0, usage_limit=10000)
        for n in names
    }
    m._load_balance_mode = mode
    m._probabilistic_retry_chance = 0.0
    return m


ACCOUNTS = ["a", "b", "c", "d"]
MODEL = "claude-opus-4.8"


async def _turn(m, key, exclude=None):
    """One request: select, then report success like the routes do."""
    acc = await m.get_next_account(MODEL, exclude_accounts=exclude or set(), affinity_key=key)
    await m.report_success(acc.id, MODEL)
    return acc.id


class TestSameSessionSameAccount:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("mode", ["round_robin", "sticky"])
    async def test_every_turn_of_one_session_hits_one_account(self, tmp_path, mode):
        m = _manager(tmp_path, ACCOUNTS, mode)
        picks = []
        for turn in range(8):
            picks.append(await _turn(m, "conv-1"))
            await _turn(m, f"other-{turn}")  # interleaved traffic from other sessions
        assert len(set(picks)) == 1, picks

    @pytest.mark.asyncio
    async def test_without_key_round_robin_is_unchanged(self, tmp_path):
        m = _manager(tmp_path, ACCOUNTS, "round_robin")
        picks = [await _turn(m, None) for _ in range(8)]
        assert picks == ["a", "b", "c", "d", "a", "b", "c", "d"]

    @pytest.mark.asyncio
    async def test_switch_off_restores_global_index(self, tmp_path):
        m = _manager(tmp_path, ACCOUNTS, "round_robin")
        with patch("kiro.account_manager.SESSION_ACCOUNT_AFFINITY", False):
            picks = [await _turn(m, "conv-1") for _ in range(4)]
        assert picks == ["a", "b", "c", "d"]


class TestSpread:
    @pytest.mark.asyncio
    async def test_many_sessions_spread_evenly(self, tmp_path):
        m = _manager(tmp_path, ACCOUNTS)
        counts = Counter([await _turn(m, f"conv-{i}") for i in range(4000)])
        assert set(counts) == set(ACCOUNTS)
        for n in counts.values():  # 1000 expected each
            assert 850 < n < 1150, counts

    def test_removing_an_account_only_moves_its_own_sessions(self):
        keys = [f"conv-{i}" for i in range(2000)]
        before = {k: _rendezvous_order(k, ACCOUNTS)[0] for k in keys}
        after = {k: _rendezvous_order(k, ["a", "b", "c"])[0] for k in keys}
        moved = [k for k in keys if before[k] != after[k]]
        assert moved and all(before[k] == "d" for k in moved)


class TestFailoverStillWorks:
    @pytest.mark.asyncio
    async def test_tried_account_is_skipped_then_next_preference_used(self, tmp_path):
        m = _manager(tmp_path, ACCOUNTS)
        order = _rendezvous_order("conv-1", ACCOUNTS)
        first = await m.get_next_account(MODEL, exclude_accounts=set(), affinity_key="conv-1")
        second = await m.get_next_account(MODEL, exclude_accounts={first.id}, affinity_key="conv-1")
        assert [first.id, second.id] == order[:2]

    @pytest.mark.asyncio
    async def test_circuit_open_preferred_account_is_skipped(self, tmp_path):
        m = _manager(tmp_path, ACCOUNTS)
        preferred = _rendezvous_order("conv-1", ACCOUNTS)[0]
        m._accounts[preferred].failures = 3
        m._accounts[preferred].last_failure_time = time.time()
        acc = await m.get_next_account(MODEL, exclude_accounts=set(), affinity_key="conv-1")
        assert acc.id != preferred

    @pytest.mark.asyncio
    async def test_over_quota_preferred_account_is_skipped(self, tmp_path):
        m = _manager(tmp_path, ACCOUNTS)
        preferred = _rendezvous_order("conv-1", ACCOUNTS)[0]
        m._accounts[preferred].current_usage = 9900
        acc = await m.get_next_account(MODEL, exclude_accounts=set(), affinity_key="conv-1")
        assert acc.id != preferred

    @pytest.mark.asyncio
    async def test_session_returns_home_after_recovery(self, tmp_path):
        m = _manager(tmp_path, ACCOUNTS)
        preferred = _rendezvous_order("conv-1", ACCOUNTS)[0]
        m._accounts[preferred].disabled = True
        assert (await m.get_next_account(MODEL, set(), "conv-1")).id != preferred
        m._accounts[preferred].disabled = False
        assert (await m.get_next_account(MODEL, set(), "conv-1")).id == preferred

    @pytest.mark.asyncio
    async def test_all_excluded_returns_none(self, tmp_path):
        m = _manager(tmp_path, ACCOUNTS)
        assert await m.get_next_account(MODEL, set(ACCOUNTS), "conv-1") is None


class TestRoutesKeepSessionOnOneAccount:
    """
    Through the real failover loops of both routes, with a real AccountManager in
    round_robin mode and Kiro faked: the account each upstream call went to is
    recorded, and every turn of one session must go to the same account.
    """

    @staticmethod
    def _client(routes_module, manager, used):
        import json as _json
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        class FakeHttpClient:
            def __init__(self, auth_manager, *a, **k):
                self.auth_manager = auth_manager

            async def request_with_retry(self, *a, **k):
                used.append(self.auth_manager.account_name)
                raise RuntimeError("stop after the upstream call")

            async def close(self):
                pass

        app = FastAPI()
        app.include_router(routes_module.router)
        dep = getattr(routes_module, "verify_api_key", None) or getattr(routes_module, "verify_anthropic_api_key")
        app.dependency_overrides[dep] = lambda: True
        app.state.account_system = True
        app.state.account_manager = manager
        app.state.http_client = None
        patcher = patch.object(routes_module, "KiroHttpClient", FakeHttpClient)
        patcher.start()
        return TestClient(app, raise_server_exceptions=False), patcher

    @staticmethod
    def _manager(tmp_path):
        m = _manager(tmp_path, ACCOUNTS, "round_robin")
        for name, acc in m._accounts.items():
            acc.auth_manager.account_name = name
            acc.auth_manager.profile_arn = "arn:aws:codewhisperer:us-east-1:1:profile/X"
            acc.auth_manager.api_host = "https://runtime.example.invalid"
        return m

    @staticmethod
    async def _advance(m, n):
        # other traffic moving the global round_robin index between turns
        for _ in range(n):
            acc = await m.get_next_account(MODEL)
            await m.report_success(acc.id, MODEL)

    @pytest.mark.asyncio
    async def test_anthropic_turns_of_one_session_use_one_account(self, tmp_path):
        import json as _json
        import kiro.routes_anthropic as routes_module
        m = self._manager(tmp_path)
        used, firsts = [], []
        client, patcher = self._client(routes_module, m, used)
        meta = {"user_id": _json.dumps({"device_id": "d", "session_id": "route-sess"})}
        msgs = [{"role": "user", "content": "hi"}]
        try:
            for turn in range(4):
                before = len(used)
                client.post("/v1/messages", json={"model": "claude-sonnet-4-5", "max_tokens": 10,
                                                  "messages": msgs, "metadata": meta})
                assert len(used) > before, "upstream was not called"
                # the first upstream call of a request is where the session was routed;
                # any later ones are failover after the fake error
                firsts.append(used[before])
                msgs = msgs + [{"role": "assistant", "content": f"a{turn}"}, {"role": "user", "content": f"u{turn}"}]
                await self._advance(m, 1)
        finally:
            patcher.stop()
        assert len(set(firsts)) == 1, (firsts, used)

    @pytest.mark.asyncio
    async def test_openai_turns_of_one_session_use_one_account(self, tmp_path):
        import kiro.routes_openai as routes_module
        m = self._manager(tmp_path)
        used, firsts = [], []
        client, patcher = self._client(routes_module, m, used)
        msgs = [{"role": "user", "content": "hi"}]
        try:
            for turn in range(4):
                before = len(used)
                client.post("/v1/chat/completions", json={"model": "claude-sonnet-4-5", "messages": msgs,
                                                          "user": "chat-9", "stream": False})
                assert len(used) > before, "upstream was not called"
                # the first upstream call of a request is where the session was routed;
                # any later ones are failover after the fake error
                firsts.append(used[before])
                msgs = msgs + [{"role": "assistant", "content": f"a{turn}"}, {"role": "user", "content": f"u{turn}"}]
                await self._advance(m, 1)
        finally:
            patcher.stop()
        assert len(set(firsts)) == 1, (firsts, used)
