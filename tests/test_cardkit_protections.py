"""Tests for SDK connection pooling, CardKit production protections (300317/200937/200850/540s),
and Feishu Markdown readback damage verdicts.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import AsyncMock, Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from moonawn_feishu.engine import Engine, STREAM_RENEW_AGE_SECONDS
from moonawn_feishu.fake_lark import FakeLark
from moonawn_feishu.feishu_transport import FeishuTransport, HTTPResult, LarkSDKWire
from moonawn_feishu.model import Event, Identity, Phase, Route
from moonawn_feishu.plugin import adapter_class
from moonawn_feishu.render import (ReadbackVerdict, body_text,
                                   feishu_card_content_equivalent,
                                   feishu_markdown_projection, render, verify_feishu_card_readback)
from moonawn_feishu.store import Store
from moonawn_feishu.transport import RateLimited, Ref, StreamSessionExpired, Unavailable, UnknownOutcome


class _SyntheticCardWire:
    def __init__(self):
        self.calls = []
        self.server_seq = 0
        self.next_code = None
        self.fail_settings_404 = False
        self.last_card = None

    async def request(self, method, path, body=None):
        self.calls.append((method, path, deepcopy(body)))
        if self.next_code is not None:
            code = self.next_code
            self.next_code = None
            return HTTPResult(400, {"code": code})
        if self.fail_settings_404 and path.endswith("/settings"):
            return HTTPResult(404, {"code": 404})
        if path.endswith("/cards") and method == "POST":
            self.last_card = json.loads(body["data"])
            return HTTPResult(200, {"code": 0, "data": {"card_id": "card_1"}})
        if "/im/v1/messages" in path and method == "POST":
            return HTTPResult(200, {"code": 0, "data": {"message_id": "om_1", "chat_id": "oc_1"}})
        if method == "GET" and "/im/v1/messages/" in path:
            item = {"message_id": "om_1", "chat_id": "oc_1", "msg_type": "interactive",
                    "sender": {"id_type": "app_id", "id": "app1"},
                    "body": {"content": json.dumps(self.last_card)}}
            return HTTPResult(200, {"code": 0, "data": {"items": [item]}})
        if "/cards/" in path and body and "sequence" in body:
            if body["sequence"] <= self.server_seq:
                return HTTPResult(400, {"code": 300317})
            self.server_seq = body["sequence"]
            if "card" in body:
                self.last_card = json.loads(body["card"]["data"])
            return HTTPResult(200, {"code": 0, "data": {}})
        return HTTPResult(200, {"code": 0, "data": {}})

class SDKWireTests(unittest.IsolatedAsyncioTestCase):
    class Native:
        async def connect(self, **kwargs):
            return True

        async def disconnect(self):
            pass

    def setUp(self):
        # The offline suite runs without the host's SDK or requests installed.
        lark, self.http, self.requests = Mock(), Mock(), Mock()
        builder = lark.BaseRequest.builder.return_value
        builder.http_method.return_value = builder.uri.return_value = builder
        builder.token_types.return_value = builder.body.return_value = builder
        self.req = builder.build.return_value
        self.req.uri, self.req.paths, self.req.queries = "/cards", {}, []
        self.req.http_method.name, self.req.body = "PUT", {"sequence": 2}
        lark.core.JSON.marshal.side_effect = json.dumps
        self.http._build_url.side_effect = lambda domain, uri, paths: domain + uri
        self.http._build_header.side_effect = lambda req, opt, conf: {"test": opt.tenant_access_token}
        self.token = lark.core.token.manager.TokenManager.get_self_tenant_token
        self.token.return_value = "fixture"
        self.enterContext(patch.dict(sys.modules, {
            "lark_oapi": lark, "lark_oapi.core": lark.core,
            "lark_oapi.core.http.transport": self.http, "lark_oapi.core.token.manager": lark.core.token.manager,
            "requests": self.requests, "requests.adapters": self.requests.adapters,
        }))
        self.conf = types.SimpleNamespace(domain="https://api.invalid", app_id="app", app_secret="fixture", timeout=7)
        raw = types.SimpleNamespace(status_code=429, headers={"Retry-After": "3"}, content=b'{"code":200937}')
        self.client = types.SimpleNamespace(_config=self.conf, request=Mock(return_value=types.SimpleNamespace(raw=raw)))
        self.session = self.requests.Session.return_value
        self.session.request.return_value = raw
        self.expected = HTTPResult(429, {"code": 200937}, {"Retry-After": "3"})

    async def test_reuses_pool_and_disconnect_closes_it(self):
        wire = LarkSDKWire(self.client, asyncio.to_thread)
        for method in ("POST", "PUT", "PATCH", "GET"):
            body = None if method == "GET" else {"sequence": 2}
            self.req.http_method.name, self.req.body = method, body
            self.assertEqual(await wire.request(method, "/cards", body), self.expected)
            self.session.request.assert_called_with(
                method, self.conf.domain + "/cards", headers={"test": "fixture"}, params=[],
                data=json.dumps(body).encode() if body else None, timeout=7)
        self.requests.Session.assert_called_once_with()
        self.requests.adapters.HTTPAdapter.assert_called_once_with(pool_connections=4, pool_maxsize=8)
        self.session.mount.assert_called_once_with(self.conf.domain, self.requests.adapters.HTTPAdapter.return_value)
        self.assertEqual(self.token.call_count, 4)
        self.client.request.assert_not_called()

        adapter = adapter_class(self.Native)()
        adapter._moonawn = Mock(close=AsyncMock())
        adapter._moonawn.engine.transport.wire = wire
        await adapter.disconnect()
        self.session.close.assert_called_once_with()

    async def test_failed_connection_closes_pool(self):
        adapter = adapter_class(self.Native)()
        adapter._client, adapter._run_blocking, adapter._app_id = self.client, asyncio.to_thread, ""
        home = self.enterContext(tempfile.TemporaryDirectory())
        with patch.dict(sys.modules, {"hermes_constants": types.SimpleNamespace(get_hermes_home=lambda: home)}):
            with self.assertRaisesRegex(ValueError, "binding required"):
                await adapter.connect()
        self.session.close.assert_called_once_with()

    async def test_missing_or_unsupported_config_uses_native_request(self):
        del self.client._config
        for config in (None, Mock(), types.SimpleNamespace(**vars(self.conf), app_type="other")):
            if config is not None:
                self.client._config = config
            wire = LarkSDKWire(self.client, asyncio.to_thread)
            self.assertEqual(await wire.request("PUT", "/cards", self.req.body), self.expected)
            self.client.request.assert_called_with(self.req)
        self.assertEqual(self.client.request.call_count, 3)
        self.requests.Session.assert_not_called()

    async def test_sdk_incompatibility_falls_back_only_before_dispatch(self):
        wire = LarkSDKWire(self.client, asyncio.to_thread)
        self.addCleanup(wire.close)
        for error in (ImportError, AttributeError):
            self.http._build_header.side_effect = error
            self.assertEqual(await wire.request("PUT", "/cards", self.req.body), self.expected)
        self.session.request.assert_not_called()
        self.http._build_header.side_effect = None
        self.session.request.side_effect = AttributeError
        with self.assertRaises(AttributeError):
            await wire.request("PUT", "/cards", self.req.body)
        self.assertEqual(self.client.request.call_count, 2)

class CardKitProtectionsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.tmp.name) / "delivery.db")
        self.route = Route("app1", "app1", "prof1", "oc_1")
        self.wire = _SyntheticCardWire()
        self.transport = FeishuTransport(self.store, self.wire, tenant="app1", bot="app1", profile="prof1", send_interval=0)

    async def asyncTearDown(self):
        self.store.close()
        self.tmp.cleanup()

    async def test_300317_sequence_conflict_auto_heals_by_skipping_ahead(self):
        ref = await self.transport.create(self.route, {"schema": "2.0", "config": {}, "body": {"elements": []}}, "k1")
        # Server moved ahead to sequence 2 out-of-band.
        self.wire.server_seq = 2
        healed = await self.transport.update_body(self.route, ref, "hello", 1)
        self.assertEqual(healed, 3)
        self.assertEqual(self.wire.server_seq, 3)

    async def test_200937_card_rate_limit_backs_off_progressively_and_resets(self):
        ref = await self.transport.create(self.route, {"schema": "2.0", "config": {}, "body": {"elements": []}}, "k2")
        delays = []
        for expected_seq in (1, 2, 3):
            self.wire.next_code = 200937
            with self.assertRaises(RateLimited) as ctx:
                await self.transport.update_body(self.route, ref, "hello", expected_seq)
            self.assertEqual(ctx.exception.scope, "card")
            delays.append(ctx.exception.retry_after)
        self.assertEqual(delays, [1.0, 3.0, 6.0])
        # A successful write resets per-card backoff counter.
        await self.transport.update_body(self.route, ref, "hello", 4)
        self.wire.next_code = 200937
        with self.assertRaises(RateLimited) as ctx:
            await self.transport.update_body(self.route, ref, "hello2", 5)
        self.assertEqual(ctx.exception.retry_after, 1.0)

    async def test_close_falls_back_to_full_card_put_when_settings_returns_404(self):
        ref = await self.transport.create(self.route, {"schema": "2.0", "config": {"streaming_mode": True}, "body": {"elements": []}}, "k3")
        self.wire.fail_settings_404 = True
        seq = await self.transport.close(self.route, ref, 1, card={"schema": "2.0", "config": {"streaming_mode": True}, "body": {"elements": []}})
        self.assertEqual(seq, 2)
        self.assertFalse(self.wire.last_card["config"]["streaming_mode"])
        self.assertIsNotNone(self.store.operation("sealed:" + ref.card_id))

    async def test_close_permission_denial_never_triggers_replacement_put(self):
        card = {"schema": "2.0", "config": {"streaming_mode": True}, "body": {"elements": []}}
        ref = await self.transport.create(self.route, card, "permission")
        self.wire.next_code = 300311
        with self.assertRaises(Unavailable):
            await self.transport.close(self.route, ref, 1, card=card)
        self.assertEqual(self.wire.calls[-1][0], "PATCH")
        self.assertIsNone(self.store.operation("sealed:" + ref.card_id))

    async def test_incomplete_2xx_is_not_a_final_card_ack(self):
        self.wire.request = AsyncMock(return_value=HTTPResult(202, {"code": 0}))
        with self.assertRaises(UnknownOutcome):
            await self.transport.update(self.route, Ref("card", "msg"), {}, 1)

    async def test_settings_auth_errors_never_fall_back(self):
        for status in (401, 403):
            self.wire.request = AsyncMock(return_value=HTTPResult(status, {"code": status}))
            with self.assertRaises(Unavailable):
                await self.transport.close(self.route, Ref("card", "msg"), status, card={})
            self.wire.request.assert_awaited_once()
            self.assertEqual(self.wire.request.await_args.args[0], "PATCH")

    async def test_405_and_empty_404_require_fresh_explicit_seal(self):
        card = {"schema": "2.0", "config": {"streaming_mode": True}, "body": {"elements": []}}
        ref = await self.transport.create(self.route, card, "empty-settings")
        real = self.wire.request
        for status in (404, 405):
            async def unsupported(method, path, body=None):
                if path.endswith("/settings"):
                    return HTTPResult(status, {})
                return await real(method, path, body)

            self.wire.request = unsupported
            await self.transport.close(self.route, ref, self.wire.server_seq + 1, card=card)
            self.assertEqual(self.wire.calls[-1][0], "GET")
            self.assertIs(self.wire.last_card["config"]["streaming_mode"], False)

        async def stale(method, path, body=None):
            if method == "GET":
                self.wire.last_card["config"].pop("streaming_mode", None)
            return await unsupported(method, path, body)

        self.wire.request = stale
        with self.assertRaises(UnknownOutcome):
            await self.transport.close(self.route, ref, self.wire.server_seq + 1, card=card)

    async def test_static_seal_put_cannot_confirm_corrupt_body(self):
        card = {"schema": "2.0", "config": {"streaming_mode": True},
                "body": {"elements": [{"element_id": "answer", "tag": "markdown", "content": "full answer"}]}}
        ref = await self.transport.create(self.route, card, "corrupt")
        self.wire.fail_settings_404 = True
        request = self.wire.request

        async def corrupt(method, path, body=None):
            if method == "GET":
                self.wire.last_card["body"]["elements"][0]["content"] = "half"
            return await request(method, path, body)

        self.wire.request = corrupt
        with self.assertRaises(UnknownOutcome):
            await self.transport.close(self.route, ref, 1, card=card)
        self.assertIsNone(self.store.operation("sealed:" + ref.card_id))

    async def test_malformed_answer_is_isolated_from_valid_markdown(self):
        bad = {"element_id": "answer", "tag": "plain_text"}
        good = {"element_id": "answer", "tag": "markdown", "content": "ok"}
        card = {"schema": "2.0", "config": {}, "body": {"elements": [bad, good]}}
        self.assertEqual(body_text(card), "ok")
        ref = await self.transport.create(self.route, card, "malformed")
        with self.assertRaises(UnknownOutcome):
            await self.transport.read(self.route, ref)
        for value in (None, [bad], [{**good, "content": None}], [None]):
            card["body"]["elements"] = value
            self.assertEqual(body_text(card), "")

    async def test_540s_proactive_renewal_and_200850_self_heal_in_engine(self):
        now = [1000.0]
        engine = Engine(self.store, self.transport, clock=lambda: now[0])
        ident = Identity(self.route, "long-turn")
        engine.accept(Event(ident, "e0", 0, "begin"))
        engine.accept(Event(ident, "e1", 1, "snapshot", "第一段"))
        p = await engine.sync(ident.key)
        self.assertEqual(p.card_created_at, 1000.0)

        # Advance past 540s proactive renewal threshold.
        now[0] = 1000.0 + STREAM_RENEW_AGE_SECONDS + 5.0
        engine.accept(Event(ident, "e2", 2, "snapshot", "第一段\n第二段"))
        p = await engine.sync(ident.key)
        self.assertEqual(p.diagnostic, "stream_session_renewed")
        self.assertEqual(p.stream_reopened_at, now[0])

        # Simulate unexpected 200850 mid-stream -> engine auto-reopens instead of attention.
        now[0] += 10.0
        self.wire.next_code = 200850
        engine.accept(Event(ident, "e3", 3, "snapshot", "第一段\n第二段\n第三段"))
        p = await engine.sync(ident.key)
        self.assertEqual(p.diagnostic, "stream_session_reopened_after_200850")
        self.assertNotEqual(p.delivery, "attention")

class ProjectionVerdictTests(unittest.TestCase):
    def test_only_exact_and_known_projection_verify(self):
        text = "## Title\n\nBody"
        for observed in (text, feishu_markdown_projection(text)):
            self.assertTrue(feishu_card_content_equivalent(observed, text))
        changed = text.replace("Body", "**Body**")
        self.assertFalse(feishu_card_content_equivalent(changed, text, allow_layout_whitespace=True))
        self.assertEqual(verify_feishu_card_readback(changed, text).verdict, ReadbackVerdict.MISMATCH)
        self.assertEqual(verify_feishu_card_readback(changed, text, allow_unverifiable=True).verdict,
                         ReadbackVerdict.UNVERIFIABLE)

    def test_positive_damage_evidence(self):
        url = "https://example.com/a__b"
        block = "```python\nif ok:\n    run()\n```"
        text = "prefix" * 15 + "\n" + block + "\n[x](" + url + ")\n" + "end" * 40
        for obs, reason in [
            ("", "empty"), ("Full reply sent as text.", "retired"),
            (text[60:], "truncated"), ("bad" + text, "head"), (text + "old", "tail"),
            (text.replace(url, ""), "missing_url"), (text.replace("a__b", "ab"), "missing_url"),
            (text.replace(block, ""), "code_fence_count"), (text.replace("    run", "run"), "code_body"),
            (text.replace("[x](" + url + ")", f'<a data-href="{url}">x</a>'), "missing_url"),
            (text.replace("[x](" + url + ")", f'<a data-href="{url}" href="https://example.com/b">x</a>'), "missing_url"),
        ]:
            with self.subTest(reason=reason):
                result = verify_feishu_card_readback(obs, text, allow_unverifiable=True)
                self.assertEqual((result.verdict, result.branch), (ReadbackVerdict.MISMATCH, reason))
                self.assertNotIn(url, result.summary)

    def test_only_edges_and_size_gate_unknown_middle_changes(self):
        expected = "A" * 16 + "M" * 68 + "Z" * 16
        for size, verdict in ((84, ReadbackVerdict.MISMATCH), (85, ReadbackVerdict.UNVERIFIABLE)):
            observed = "A" * 16 + "X" * (size - 32) + "Z" * 16
            result = verify_feishu_card_readback(observed, expected, allow_unverifiable=True)
            self.assertEqual(result.verdict, verdict)

    def test_text_fences_allow_layout_but_require_content(self):
        exp = "head\n```text\nA   B\n↓\n```\ntail"
        for body, expected in [("A\n B\n↓", ReadbackVerdict.UNVERIFIABLE), ("A   B", ReadbackVerdict.MISMATCH)]:
            obs = "head\n```Text\n" + body + "\n```\ntail"
            self.assertEqual(verify_feishu_card_readback(obs, exp, allow_unverifiable=True).verdict, expected)

    def test_urls_are_unique_and_only_ampersands_are_decoded(self):
        url = "https://example.com/a__b?q=1&copy=2"
        for entity in ("&amp;", "&#38;", "&#x26;"):
            encoded = url.replace("&", entity)
            obs = f"<a href = '{encoded}'><b>{encoded}</b></a>推荐"
            result = verify_feishu_card_readback(obs, url + "推荐", allow_unverifiable=True)
            self.assertEqual(result.verdict, ReadbackVerdict.UNVERIFIABLE, result.summary)
            self.assertEqual(verify_feishu_card_readback(obs.replace(entity + "copy", "©"), url + "推荐",
                                                       allow_unverifiable=True).branch, "missing_url")

if __name__ == "__main__":
    unittest.main()
