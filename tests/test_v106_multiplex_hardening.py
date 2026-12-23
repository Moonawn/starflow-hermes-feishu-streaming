"""Tests for Hermes 1.0.6 Multiplex isolation, profile identity, native telemetry,
CardKit production protections (300317/200937/200850/540s), and tail-latency convergence.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import types
import unittest
from unittest.mock import AsyncMock, Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from moonawn_feishu.diagnostics import Diagnostics
from moonawn_feishu.engine import Engine, STREAM_RENEW_AGE_SECONDS
from moonawn_feishu.fake_lark import FakeLark
from moonawn_feishu.feishu_transport import FeishuTransport, HTTPResult, LarkSDKWire
from moonawn_feishu.identity_profile import resolve_profile_identity, resolve_profile_name, resolve_recipient_identity
from moonawn_feishu.model import Conflict, Event, Identity, Phase, Route
from moonawn_feishu.plugin import Dispatch, ManagedConsumer, _dispatch, adapter_class
from moonawn_feishu.render import (CARD_BYTES, CardBudgetExceeded, ReadbackVerdict, body_text,
                                   card_chunks, feishu_card_content_equivalent,
                                   feishu_markdown_projection, render, verify_feishu_card_readback)
from moonawn_feishu.runtime import Runtime
from moonawn_feishu.store import Store
from moonawn_feishu.telemetry import TurnTelemetry
from moonawn_feishu.tool_display import native_action, native_preview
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


class IdentityAndDelegationTests(unittest.TestCase):
    def test_profile_name_and_identity_defaults_preserve_backward_compat(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            default_home = root / ".hermes"
            work_home = root / ".hermes" / "profiles" / "work"
            self.assertEqual(resolve_profile_name(default_home), "default")
            self.assertEqual(resolve_profile_name(work_home), "work")

            default_id = resolve_profile_identity("default", home_path=default_home, env={})
            self.assertEqual(default_id, {"profile_name": "default", "identity_label": "", "default_style": ""})

            work_id = resolve_profile_identity("work", home_path=work_home, env={})
            self.assertEqual(work_id["profile_name"], "work")
            self.assertEqual(work_id["identity_label"], "work")
            self.assertEqual(work_id["default_style"], "dust")

    def test_identity_file_and_secret_sanitization(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "profiles" / "work"
            cfg = home / "moonawn-feishu" / "identity.json"
            cfg.parent.mkdir(parents=True)
            cfg.write_text(json.dumps({"label": "工作子体", "default_style": "atlas"}), encoding="utf-8")
            ident = resolve_profile_identity("work", home_path=home, env={})
            self.assertEqual(ident["identity_label"], "工作子体")
            self.assertEqual(ident["default_style"], "atlas")

            # Secret-looking labels must be stripped/ignored.
            bad = resolve_profile_identity("default", env={"MOONAWN_FEISHU_IDENTITY_LABEL": "sk-secret123456"})
            self.assertEqual(bad["identity_label"], "")

    def test_thinking_card_delay_is_opt_in_and_bounded(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            cfg = home / "moonawn-feishu" / "identity.json"
            cfg.parent.mkdir()
            cfg.write_text('{"thinking_card_delay_s": 2.75}', encoding="utf-8")
            key = "thinking_card_delay_s"
            self.assertEqual(resolve_profile_identity("default", home_path=home, env={})[key], 2.75)
            for value, expected in (("0.1", 0.5), ("31", 30.0), ("1.25", 1.25),
                                    ("0", None), ("-1", None), ("bad", None), ("nan", None), ("inf", None)):
                with self.subTest(value=value):
                    env = {"MOONAWN_FEISHU_THINKING_CARD_DELAY_S": value}
                    identity = resolve_profile_identity("default", home_path=home, env=env)
                    self.assertEqual(identity.get(key), expected)

    def test_identity_header_renders_for_child_profile(self):
        route = Route("app_w", "app_w", "prof_work", "oc_work")
        phase = Phase(Identity(route, "turn-1"))
        phase.header = {"style": "starflow", "edition": "dust", "identity_label": "工作子体", "title": "日程"}
        phase.body = "已完成检查"
        card = render(phase)
        header_md = card["body"]["elements"][0]["columns"][0]["elements"][0]["content"]
        self.assertIn("**工作子体**", header_md)
        self.assertIn("日程", header_md)

    def test_delegate_task_preview_hides_private_prompt(self):
        preview = native_preview("delegate_task", {
            "profile": "work",
            "role": "Work Assistant",
            "prompt": "PRIVATE_SECRET_DO_NOT_LEAK sk-abc123456789",
        })
        self.assertIn("Delegate work", preview)
        self.assertIn("Work Assistant", preview)
        self.assertNotIn("PRIVATE_SECRET", preview)
        self.assertNotIn("sk-abc", preview)
        self.assertEqual(native_action("delegate_task"), "委派子体")

    def test_transient_banner_stops_and_collapses_image_on_terminal(self):
        route = Route("app_1", "app_1", "prof_1", "oc_1")
        phase = Phase(Identity(route, "turn-banner"))
        phase.header = {
            "style": "starflow", "edition": "veil",
            "identity_label": "月芒", "locale": "en", "transient_banner": True,
            "png": "img_still", "gif": "img_wait", "tool": "img_tool", "write": "img_write",
        }
        phase.body = ""
        # While thinking/running: banner image is present.
        live_card = render(phase)
        self.assertIn("img_wait", json.dumps(live_card, ensure_ascii=False))
        # Once terminal: banner image is removed and replaced with minimal 1-line identity bar.
        phase.terminal = "final"
        phase.body = "All good."
        done_card = render(phase)
        header_json = json.dumps(done_card["body"]["elements"][0], ensure_ascii=False)
        self.assertNotIn('"tag": "img"', header_json)
        self.assertNotIn("img_still", header_json)
        self.assertIn("**月芒**", header_json)

    def test_studio_dual_state_header_transitions_from_gif_to_settled_done_badge(self):
        route = Route("app_1", "app_1", "prof_1", "oc_1")
        phase = Phase(Identity(route, "turn-studio"))
        phase.header = {
            "style": "starflow", "edition": "veil",
            "identity_label": "月芒", "locale": "en", "header_mode": "studio",
            "png": "img_still", "gif": "img_wait", "tool": "img_tool", "write": "img_write",
        }
        phase.body = ""
        # Live thinking: animated GIF + blue Thinking tag, live telemetry stays column_set-free.
        live_card = render(phase)
        live_hdr = json.dumps(live_card["body"]["elements"][0], ensure_ascii=False)
        self.assertIn("img_wait", live_hdr)
        self.assertIn("Thinking", live_hdr)
        live_metrics = json.dumps(live_card["body"]["elements"][-1], ensure_ascii=False)
        self.assertNotIn('"column_set"', live_metrics)

        # Completed: settled still PNG + green ✓ Done badge + elapsed duration + 3-column KPI grid.
        phase.terminal = "final"
        phase.body = "All good."
        phase.metrics = {
            "elapsed": 65, "elapsed_s": 65.2, "iteration": 6, "session_tag": "1130F5",
            "model": "gpt-6.3-astra", "output_rate": 17.7, "rate_basis": "turn_elapsed",
            "api_calls": 6, "tools_started": 13, "tools_done": 13, "cache_warm_s": 1750,
            "request_context": {"input": 155402, "limit": 272000}, "reasoning_effort": "high",
            "usage": {"input": 896471, "output": 1153, "cache_read": 873022, "cache_write": 0, "reasoning": 11},
        }
        done_card = render(phase)
        done_hdr = json.dumps(done_card["body"]["elements"][0], ensure_ascii=False)
        self.assertIn("img_still", done_hdr)
        self.assertIn("✓ Done", done_hdr)
        self.assertIn("**月芒**", done_hdr)
        self.assertIn("1m05s", done_hdr)
        done_metrics = json.dumps(done_card["body"]["elements"][-1], ensure_ascii=False)
        self.assertIn('"column_set"', done_metrics)
        self.assertIn("CONTEXT", done_metrics)
        self.assertIn("CACHE", done_metrics)
        self.assertIn("TOKENS", done_metrics)

    def test_studio_waiting_badge_overrides_live_activity_in_both_locales(self):
        phase = Phase(Identity(Route("app", "app", "profile", "chat"), "turn"))
        phase.header = {"style": "starflow", "edition": "veil", "header_mode": "studio",
                        "png": "still", "gif": "animated"}
        phase.metrics = {"waiting": True}
        phase.body = "In progress"
        phase.tools = {"call": {"label": "terminal", "state": "running"}}
        for locale, waiting, confirm, choose in (("en", "Waiting", "Confirm", "Choose"),
                                                ("zh", "等待确认", "待确认", "待选择")):
            phase.header["locale"] = locale
            for prompt, badge in (("", confirm), ("Pick one", choose)):
                with self.subTest(locale=locale, prompt=prompt):
                    phase.clarify_prompt = prompt
                    columns = render(phase)["body"]["elements"][0]["columns"]
                    self.assertIn(waiting, columns[0]["elements"][0]["content"])
                    self.assertEqual(columns[1]["elements"][0]["img_key"], "still")
                    self.assertEqual(columns[-1]["elements"][0]["content"], f"<text_tag color='orange'>{badge}</text_tag>")
        phase.terminal = "final"
        self.assertIn("✓ 已完成", json.dumps(render(phase)["body"]["elements"][0], ensure_ascii=False))

    def test_english_visual_kpi_dashboard_replaces_chinese_chrome(self):
        route = Route("app_1", "app_1", "prof_1", "oc_1")
        phase = Phase(Identity(route, "turn-en"))
        phase.header = {"style": "starflow", "edition": "veil", "identity_label": "月芒", "locale": "en", "transient_banner": True}
        phase.terminal = "final"
        phase.body = "Done."
        phase.tools = {"t1": {"label": "execute_code", "state": "done", "iteration": 1, "elapsed": 2.4}}
        phase.metrics = {
            "elapsed": 12, "elapsed_s": 12.3, "iteration": 2, "session_tag": "1130F5",
            "model": "gpt-6.3-astra", "output_rate": 18.5, "rate_basis": "turn_elapsed",
            "api_calls": 2, "tools_started": 1, "tools_done": 1, "cache_warm_s": 1750,
            "request_context": {"input": 155402, "limit": 272000}, "reasoning_effort": "high",
            "usage": {"input": 896471, "output": 1153, "cache_read": 873022, "cache_write": 0, "reasoning": 11},
            "timeline": [{"iteration": 1, "model_elapsed": 4.2, "model_active": False, "tools_started": 1, "tools_done": 1, "ended": True}],
        }
        card = render(phase)
        text = json.dumps(card, ensure_ascii=False)
        self.assertIn("Done", text)
        self.assertIn("Loop", text)
        self.assertIn("CONTEXT", text)
        self.assertIn("CACHE", text)
        self.assertIn("TOKENS", text)
        self.assertIn("█", text)
        self.assertIn("warm 29m", text)
        self.assertNotIn("用量", text)
        self.assertNotIn("缓存热态", text)
        self.assertNotIn("最近输入", text)

    def test_projection_matches_reasoning_fence_and_emoji_lead_before_list(self):
        from moonawn_feishu.render import feishu_markdown_projection
        source = (
            "💭 **推理：**\n```\n**Checking PATCH vs PUT**\n```\n\n"
            "后台看，流式已经恢复了。✅\n\n"
            "- 模型正在正常流式输出。\n"
            "- 飞书卡片连续更新成功。\n\n"
            "下一段提问。"
        )
        projected = feishu_markdown_projection(source)
        self.assertIn("💭 **推理：**```", projected)
        self.assertIn("后台看，流式已经恢复了。✅\n- 模型正在正常流式输出。", projected)
        # Ordinary paragraph-to-paragraph spacing must remain untouched.
        self.assertIn("飞书卡片连续更新成功。\n下一段提问。", projected)


class NativeRecipientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        class Native:
            async def _process_message_background(self, event, session_key):
                return _dispatch.get().scope

        home = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.adapter = adapter_class(Native)()
        self.adapter._moonawn = object()
        self.adapter._moonawn_home = home
        self.adapter._moonawn_profile, self.adapter._app_id = "profile", "app"
        self.enterContext(patch.dict(sys.modules, {
            "hermes_constants": types.SimpleNamespace(get_hermes_home=lambda: home),
            "gateway.platforms.base": types.SimpleNamespace(_reply_anchor_for_event=lambda event: event.message_id),
        }))

    async def test_raw_internal_owner_and_external_source_member(self):
        ns = types.SimpleNamespace
        internal, external = "ou" + "_owner123", "ou" + "_member456"
        self.adapter._admins = {"tenant-1"}
        raw = ns(event=ns(sender=ns(sender_id=ns(open_id=internal))))
        for source, envelope, oid, role, color in (
            (ns(user_id="tenant-1", user_name=None), raw, internal, "Owner", "indigo"),
            (ns(user_id=external, user_name="用户123456"), None, external, "Member", "neutral"),
        ):
            source.chat_id, source.chat_type = "chat", "group"
            event = ns(source=source, message_id="inbound", raw_message=envelope)
            scope = await self.adapter._process_message_background(event, "session")
            self.assertEqual(scope.header["recipient_open_id"], oid)
            phase = Phase(Identity(scope.route, scope.turn), body="Answer", header={**scope.header, "locale": "en"})
            card = render(phase)
            bar = next(e for e in card["body"]["elements"] if e.get("element_id") == "recipient")
            self.assertEqual(bar["content"], f"<font color='grey'>↳ To</font>  <at id={oid}></at>  "
                                             f"<text_tag color='{color}'>{role}</text_tag>")
            self.assertEqual(body_text(card), "Answer")
            phase.header["locale"] = "zh"
            label = "主人" if role == "Owner" else "群成员"
            self.assertIn(f"↳ 回复</font>  <at id={oid}></at>  <text_tag color='{color}'>{label}</text_tag>",
                          json.dumps(render(phase), ensure_ascii=False))

    def test_recipient_precedence_validation_and_dm_policy(self):
        oid, raw = "ou" + "_source123", "ou" + "_explicit123"
        source = types.SimpleNamespace(chat_type="dm", user_id=oid, user_name=None)
        self.assertEqual(resolve_recipient_identity(source, open_id=raw), {})
        self.assertEqual(resolve_recipient_identity(source, show_recipient="always")["recipient_open_id"], oid)
        for chat in ("group", "channel", "thread"):
            source.chat_type = chat
            self.assertEqual(resolve_recipient_identity(source, show_recipient="off"), {})
            info = resolve_recipient_identity(source, open_id=raw, admin_ids={raw})
            self.assertEqual((info["recipient_open_id"], info["recipient_role"]), (raw, "owner"))
            self.assertEqual(resolve_recipient_identity(source, open_id=raw + ">")["recipient_open_id"], oid)

        source.user_id = "local"
        for bad in (oid + "></at><at id=all", oid + "\n", "ou" + "_short", oid + "x" * 64, 123):
            with self.subTest(bad=bad):
                rec = resolve_recipient_identity(source, open_id=bad)
                self.assertNotIn("recipient_open_id", rec)
                phase = Phase(Identity(Route("app", "bot", "profile", "chat"), "turn"),
                              header={**rec, "recipient_name": oid, "recipient_open_id": bad, "locale": "en"})
                content = json.dumps(render(phase))
                self.assertNotIn("<at ", content)
                self.assertNotIn("source123", content)
                self.assertIn("Group Member", content)

    def test_aliases_ignored_and_oversize_mode_persisted_in_scope(self):
        home = self.adapter._moonawn_home
        cfg = home / "moonawn-feishu" / "identity.json"
        cfg.parent.mkdir()
        cfg.write_text(json.dumps({"recipient_aliases": {"user": "Old alias"}, "oversize_mode": "split_cards"}))
        identity = resolve_profile_identity("default", home_path=home, env={})
        self.assertNotIn("recipient_aliases", identity)
        self.adapter._moonawn_identity = identity
        source = types.SimpleNamespace(chat_id="chat", chat_type="dm")
        scope = self.adapter._moonawn_scope(source, "session", "inbound", "")
        self.assertEqual(scope.header["oversize_mode"], "split_cards")
        env = {"MOONAWN_FEISHU_OVERSIZE_MODE": "text"}
        self.assertEqual(resolve_profile_identity("default", home_path=home, env=env)["oversize_mode"], "text")
        env["MOONAWN_FEISHU_OVERSIZE_MODE"] = "unknown"
        self.assertNotIn("oversize_mode", resolve_profile_identity("default", home_path=home, env=env))


class ThinkingCardTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        home = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        store = Store(home / "delivery.db")
        self.addCleanup(store.close)
        self.fake = FakeLark()
        self.adapter = adapter_class(object)()
        self.adapter._moonawn_home = home
        self.adapter._moonawn_profile, self.adapter._app_id = "profile", "app"
        self.adapter._moonawn = Runtime(Engine(store, self.fake), interval=0)
        self.addAsyncCleanup(self.adapter._moonawn.close)
        self.now = 100.0

    def consumer(self, env):
        adapter = self.adapter
        adapter._moonawn_identity = resolve_profile_identity("default", env=env)
        constants = types.SimpleNamespace(get_hermes_home=lambda: adapter._moonawn_home)
        with patch.dict(sys.modules, {"hermes_constants": constants}):
            scope = adapter._moonawn_scope(types.SimpleNamespace(chat_id="chat"), "session", "inbound", "")
        token = _dispatch.set(Dispatch(adapter, scope))
        try:
            consumer = ManagedConsumer(adapter, "chat")
        finally:
            _dispatch.reset(token)
        consumer._metrics_clock = consumer.telemetry.clock = lambda: self.now
        consumer.telemetry.started = self.now
        agent = types.SimpleNamespace()
        consumer.observe_agent(agent)
        self.addCleanup(consumer.restore_callbacks)
        return consumer, agent

    async def tick(self, consumer, elapsed):
        self.now = consumer.telemetry.started + elapsed
        consumer._drain_mailbox()
        consumer.update_metrics()
        await consumer.session.queue.drain()

    async def test_early_reveal_requires_step_and_elapsed_delay(self):
        consumer, agent = self.consumer({"MOONAWN_FEISHU_THINKING_CARD_DELAY_S": "3",
                                        "MOONAWN_FEISHU_DEFAULT_STYLE": "veil",
                                        "MOONAWN_FEISHU_HEADER_MODE": "studio", "MOONAWN_FEISHU_LOCALE": "en"})
        phase = consumer.session.phase
        self.now = 101.0
        agent.step_callback(1)
        await self.tick(consumer, 2.99)
        self.assertEqual(phase.metrics, {})
        await self.tick(consumer, 3.0)
        card = self.fake.cards[phase.card_id]["card"]
        self.assertIn("Thinking", json.dumps(card["body"]["elements"][0]))
        self.assertEqual((phase.body, phase.tools, phase.metrics["iteration"]), ("", {}, 1))
        consumer.on_delta("Answer")
        await self.tick(consumer, 3.1)
        self.assertEqual(self.fake.history[-1][2], "Answer")
        self.assertEqual(self.fake.counts["create"], 1)

    async def test_elapsed_delay_without_a_model_step_stays_invisible(self):
        consumer, _ = self.consumer({"MOONAWN_FEISHU_THINKING_CARD_DELAY_S": "1"})
        self.assertEqual(consumer.session.phase.header["thinking_card_delay_s"], 1.0)
        await self.tick(consumer, 60)
        self.assertEqual(consumer.session.phase.metrics, {})
        self.assertFalse(self.fake.cards)

    async def test_default_stays_invisible_even_after_model_step(self):
        consumer, agent = self.consumer({})
        agent.step_callback(1)
        await self.tick(consumer, 60)
        self.assertEqual(consumer.session.phase.metrics, {})
        self.assertFalse(self.fake.cards)

    async def test_fast_no_reply_never_creates_a_card(self):
        consumer, agent = self.consumer({"MOONAWN_FEISHU_THINKING_CARD_DELAY_S": "3"})
        agent.step_callback(1)
        consumer.on_delta("NO_REPLY")
        await self.tick(consumer, 2)
        with patch("moonawn_feishu.plugin.clean_final", return_value="NO_REPLY"):
            self.assertFalse(await consumer.finalize_from_host("NO_REPLY"))
        self.assertEqual(consumer.session.phase.delivery, "withdrawn")
        self.assertFalse(self.fake.cards)


class V106TelemetryTests(unittest.TestCase):
    def test_v106_usage_stats_fields_flow_into_snapshot_and_render(self):
        fake_mod = types.ModuleType("gateway.session_usage")
        fake_mod.usage_stats = lambda agent: {
            "fallback_model": "deepseek-flash",
            "prompt_cache_warm_until": 10_000_000_000.0,
            "plan_gauge": {"five_hour": {"used_percent": 32}, "weekly": {"used_percent": 68}},
        }
        prev_gateway = sys.modules.get("gateway")
        prev_usage = sys.modules.get("gateway.session_usage")
        gw_pkg = prev_gateway or types.ModuleType("gateway")
        sys.modules["gateway"] = gw_pkg
        sys.modules["gateway.session_usage"] = fake_mod
        try:
            class _Agent:
                session_id = "sess_1"
                provider = "openai-codex"
                model = "gpt-6.3-astra"
                session_prompt_tokens = 1000
                session_completion_tokens = 200
                session_cache_read_tokens = 800
                session_cache_write_tokens = 0
                session_reasoning_tokens = 20
                session_api_calls = 1
                _last_turn_usage = {"prompt_tokens": 1000}

            tel = TurnTelemetry()
            tel.attach(_Agent())
            _Agent.session_prompt_tokens = 2500
            _Agent.session_completion_tokens = 500
            _Agent.session_cache_read_tokens = 2000
            _Agent._last_turn_usage = {"prompt_tokens": 1500}
            snap = tel.snapshot()
            self.assertEqual(snap.get("fallback_model"), "deepseek-flash")
            self.assertGreater(snap.get("cache_warm_s", 0), 0)
            self.assertEqual(snap.get("plan_gauge"), "5h 32% · 周 68%")

            phase = Phase(Identity(Route("a", "a", "p", "c"), "t1"))
            phase.metrics = snap
            phase.body = "ok"
            card = render(phase)
            rendered = json.dumps(card, ensure_ascii=False)
            self.assertIn("降级 deepseek-flash", rendered)
            self.assertIn("缓存热态", rendered)
            self.assertIn("额度 5h 32% · 周 68%", rendered)
        finally:
            if prev_usage is None:
                sys.modules.pop("gateway.session_usage", None)
            else:
                sys.modules["gateway.session_usage"] = prev_usage
            if prev_gateway is None:
                sys.modules.pop("gateway", None)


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


class MultiCardTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "delivery.db"
        self.fake = FakeLark()
        self.ident = Identity(Route("app", "bot", "profile", "chat", "thread", "anchor"), "turn")
        self.now = 100.0
        self.restart()
        header = {"oversize_mode": "split_cards", "locale": "en", "style": "starflow", "edition": "veil",
                  "header_mode": "studio", "gif": "motion", "png": "still"}
        self.phase = self.engine.accept(Event(self.ident, "begin", 0, "begin", data={"header": header}))
        self.phase.metrics = {"iteration": 2, "elapsed_s": 90, "request_context": {"input": 400, "limit": 4096},
                              "usage": {"input": 400, "output": 120, "cache_read": 200}}
        self.text = "甲" * 6000 + "乙" * 5000

    def restart(self):
        if hasattr(self, "store"):
            self.store.close()
        self.store = Store(self.path)
        self.addCleanup(self.store.close)
        self.engine = Engine(self.store, self.fake, clock=lambda: self.now)

    async def send(self, kind=None, text=""):
        if kind:
            self.engine.accept(Event(self.ident, kind, 1 if kind == "snapshot" else 2, kind, text))
        return await self.engine.sync(self.ident.key)

    def project(self, transform):
        read = self.fake.read

        async def projected(route, ref):
            obs = await read(route, ref)
            return replace(obs, projection="feishu_card", body=transform(obs.body))

        self.fake.read = projected

    async def test_studio_keeps_three_text_fences_and_logs_only_structure(self):
        text = ("PrivateExample" * 5 + "\n- **[sample](https://example.com/a__b)**\n\n---\n\n"
                "| | count |\n|---|---:|\n| x | 21 |\n"
                + "```text\nfirst\n    ↓\nsecond\n```\n" * 3 + "tail" * 20)
        text = "文" * (5233 - len(text)) + text
        await self.send("snapshot", "preview")
        self.project(lambda body: feishu_markdown_projection(body)
                     .replace("```text", "```Text", 1)
                     .replace("- **[sample]", "* [**sample**]").replace("a__b)**", "a__b)"))
        with self.assertLogs("moonawn_feishu.engine", "WARNING") as captured:
            p = await self.send("final", text)
        self.assertEqual((p.mode, p.delivery, p.seal, p.update_attempts), ("card", "attention", "closed", 1))
        self.assertEqual(p.diagnostic, "unverifiable_card_kept:unknown_projection")
        self.assertFalse(p.preview_retired or self.fake.messages)
        self.assertTrue(self.fake.cards[p.card_id]["closed"])
        self.assertEqual([v for op, _, v in self.fake.history if op == "update"], [text])
        self.assertEqual(len(captured.output), 1)
        log = captured.output[0]
        for field in ("verdict=unverifiable", "reason=unknown_projection", "exp_len=5233", "obs_len=",
                      "exp_fences=3", "obs_fences=3", "head_ok=True", "tail_ok=True", "urls_ok=True"):
            self.assertIn(field, log)
        self.assertNotIn("PrivateExample", log)
        self.assertNotIn("example.com", log)
        self.restart()
        await self.send()
        self.assertEqual(self.fake.counts["update"], 1)

    async def test_unacknowledged_preview_must_receive_final_before_unverifiable_acceptance(self):
        text = "first\n```text\nalpha\nbeta\n```\nlast"
        await self.send("snapshot", text)
        self.restart()
        self.project(lambda body: body.replace("alpha\n", "alpha\n\n"))
        with self.assertLogs("moonawn_feishu.engine", "WARNING"):
            p = await self.send("final", text)
        self.assertEqual(self.fake.counts["update"], 1)
        self.assertEqual((p.delivery, p.seal, p.diagnostic),
                         ("attention", "closed", "unverifiable_card_kept:unknown_projection"))

    async def test_hard_failures_require_reconciliation_before_confirmation(self):
        text = "start" * 30 + "[x](https://example.com/a__b)" + "tail" * 40 + "END"
        p = await self.send("snapshot", "preview")
        receipt = await self.fake.read(self.ident.route, Ref(p.card_id, p.message_id))
        for i, observed in enumerate((text[:-3], text[:int(len(text) * .7)], text.replace("a__b", "a__c"))):
            result = verify_feishu_card_readback(observed, text, allow_unverifiable=True)
            self.assertEqual(result.verdict, ReadbackVerdict.MISMATCH)
            projection = replace(receipt, projection="feishu_card", body=observed)
            with self.assertLogs("moonawn_feishu.engine", "WARNING"):
                with patch.object(self.fake, "read", return_value=projection):
                    p = await self.send("final", text) if i == 0 else await self.send()
            self.assertEqual((p.delivery, p.update_attempts), ("unknown", i + 1))
            self.assertFalse(self.fake.messages)
        p = await self.send()
        self.assertEqual((p.delivery, p.mode), ("confirmed", "card"))

    async def test_unverifiable_close_retry_recovers_without_body_rewrite(self):
        text = "lead\n```text\nalpha\nbeta\n```\nend"
        await self.send("snapshot", "preview")
        self.project(lambda body: body.replace("```text", "```Text"))
        self.fake.fail_next("close", "offline")
        with self.assertLogs("moonawn_feishu.engine", "WARNING"):
            p = await self.send("final", text)
            self.assertEqual((p.delivery, p.seal), ("attention", "unknown"))
            self.now += 5
            self.restart()
            p = await self.send()
        self.assertEqual((p.delivery, p.seal), ("attention", "closed"))
        self.assertEqual((self.fake.counts["update"], self.fake.counts["close"]), (1, 2))
        self.assertFalse(self.fake.messages)

    async def test_non_studio_requires_strict_fence_match(self):
        self.phase.header.pop("header_mode")
        await self.send("snapshot", "preview")
        self.project(lambda body: body.replace("```text", "```Text"))
        with self.assertLogs("moonawn_feishu.engine", "WARNING") as logs:
            p = await self.send("final", "lead\n```text\nalpha\n```\nend")
        self.assertEqual((p.delivery, p.seal), ("unknown", "open"))
        self.assertIn("verdict=mismatch reason=strict", logs.output[0])

    async def test_second_unverifiable_part_seals_and_third_part_is_sent(self):
        text = "甲" * 5999 + "\n" + "```text\nfirst\nsecond\n```\n" + "乙" * 5900 + "\n" + "丙" * 3000
        self.project(lambda body: body.replace("first\n", "first\n\n"))
        with self.assertLogs("moonawn_feishu.engine", "WARNING"):
            p = await self.send("final", text)
        self.assertEqual(len(p.parts), 3)
        self.assertIn("```text\nfirst\nsecond\n```", p.parts[1]["text"])
        self.assertEqual(p.parts[1]["diagnostic"], "unverifiable_card_kept:unknown_projection")
        self.assertEqual((p.mode, p.delivery, p.seal), ("cards", "confirmed", "closed"))
        self.assertEqual("".join(body_text(c["card"]) for c in self.fake.cards.values()), text)
        self.assertTrue(all(c["closed"] for c in self.fake.cards.values()))
        self.assertFalse(self.fake.messages)

    async def test_unverifiable_part_is_kept_and_sealed_without_a_text_handoff(self):
        text = "甲" * 5999 + "\n1. alpha\n2. beta\n" + "乙" * 5000
        self.project(lambda b: b.replace("2. beta", "1. beta"))
        with self.assertLogs("moonawn_feishu.engine", "WARNING"):
            p = await self.send("final", text)
        self.assertEqual((p.delivery, p.seal), ("confirmed", "closed"))
        self.assertTrue(all(part["sealed"] for part in p.parts))
        self.assertTrue(p.parts[1]["verified"])
        self.assertTrue(p.parts[1]["diagnostic"].startswith("unverifiable_card_kept:"))
        self.assertFalse(self.fake.messages)
        self.restart()
        counts = self.fake.counts.copy()
        await Runtime(self.engine).recover_once()
        self.assertEqual(self.fake.counts, counts)

    async def test_second_text_post_failure_preserves_preview(self):
        self.phase.header.pop("oversize_mode")
        p = await self.send("snapshot", "preview")
        original = deepcopy(self.fake.cards[p.card_id]["card"])
        self.fake.fail_next("send_text", "")
        self.fake.fail_next("send_text", "reject")
        p = await self.send("final", self.text)
        self.assertEqual((p.delivery, p.preview_retired), ("attention", False))
        self.assertEqual(self.fake.cards[p.card_id]["card"], original)
        self.assertEqual(len(self.fake.messages), 1)

    async def test_retire_only_after_all_text_readbacks_even_on_restart(self):
        self.phase.header.pop("oversize_mode")
        p = await self.send("snapshot", "preview")
        original = deepcopy(self.fake.cards[p.card_id]["card"])
        self.fake.fail_next("read_text", "")
        self.fake.fail_next("read_text", "offline")
        p = await self.send("final", self.text)
        self.assertEqual((p.delivery, p.preview_retired), ("unknown", False))
        self.assertEqual(self.fake.cards[p.card_id]["card"], original)
        self.restart()
        p = await self.send()
        self.assertTrue(all(part["verified"] for part in p.parts))
        self.assertEqual(self.fake.counts["send_text"], len(p.parts))
        self.assertEqual(self.fake.counts["read_text"], len(p.parts) + 1)
        self.assertEqual([op for op, _, _ in self.fake.history][-3:], ["text", "update", "close"])
        self.assertEqual(body_text(self.fake.cards[p.card_id]["card"]), "Full reply sent as text.")

    async def test_retirement_rejected_does_not_revoke_verified_text(self):
        self.phase.header.pop("oversize_mode")
        await self.send("snapshot", "preview")
        self.fake.fail_next("update", "reject")
        p = await self.send("final", self.text)
        self.assertEqual((p.delivery, p.seal, p.preview_retired), ("confirmed", "closed", False))
        self.assertTrue(all(part["verified"] for part in p.parts))
        self.restart()
        await self.send()
        self.assertEqual(self.fake.counts["send_text"], len(p.parts))

    async def test_engine_settings_404_seals_final_and_explicit_reopen_wins(self):
        from test_transport import DocumentedAPI
        wire = DocumentedAPI(self.ident.route)
        request = wire.request

        async def without_settings(method, path, body=None):
            if path.endswith("/settings"):
                return HTTPResult(404, {"code": 404})
            return await request(method, path, body)

        wire.request = without_settings
        transport = self.engine.transport = FeishuTransport(
            self.store, wire, tenant="app", bot="bot", profile="profile", send_interval=0)
        await self.send("snapshot", "preview")
        p = await self.send("final", "final body")
        self.assertEqual((p.delivery, p.seal), ("confirmed", "closed"))
        card = wire.cards[p.card_id]["card"]
        self.assertEqual(body_text(card), "final body")
        self.assertIs(card["config"]["streaming_mode"], False)
        ref = Ref(p.card_id, p.message_id)
        for value, closed in ((True, False), (False, True), (None, True)):
            card["config"]["streaming_mode"] = value
            self.assertEqual((await transport.read(self.ident.route, ref)).closed, closed)
        del card["config"]["streaming_mode"]
        self.assertTrue((await transport.read(self.ident.route, ref)).closed)

    def bind_api(self, wire):
        self.engine.transport = FeishuTransport(self.store, wire, tenant="app", bot="bot",
                                                profile="profile", send_interval=0, clock=lambda: self.now)

    async def test_rate_limited_preview_entity_gets_real_final_put_after_restart(self):
        from test_transport import DocumentedAPI
        from moonawn_feishu.render import fingerprint
        wire = DocumentedAPI(self.ident.route)
        self.bind_api(wire)
        wire.fail("send", "rate")
        p = await self.send("snapshot", "收益 12.5%")
        entity = next(iter(wire.cards.values()))
        old_hash = fingerprint(entity["card"])
        self.assertEqual(body_text(entity["card"]), "收益 12.5%")
        await self.send("final", "收益 -12.5%")
        self.assertFalse(p.final_ack_hash)
        self.restart()
        self.now += 4
        self.bind_api(wire)
        request = wire.request
        async def inspect(method, path, body=None):
            if method == "PUT":
                phase = self.engine.phases[self.ident.key]
                self.assertEqual(phase.last_render_hash, old_hash)
                self.assertFalse(phase.final_ack_hash)
            return await request(method, path, body)
        wire.request = inspect
        p = await self.send()
        self.assertEqual((p.delivery, p.seal, p.update_attempts), ("confirmed", "closed", 1))
        self.assertEqual(body_text(entity["card"]), "收益 -12.5%")
        self.assertEqual(p.final_ack_hash, fingerprint(entity["card"]))
        self.assertEqual(len(wire.messages), 1)
        self.assertEqual([m for m, _, _ in wire.requests].count("PUT"), 1)
        recovered = await self.engine.transport.recover_create(self.ident.route, self.ident.key + ":card")
        self.assertEqual(recovered.render_hash, old_hash)

    async def test_recovered_old_entity_is_repaired_in_place(self):
        from test_transport import DocumentedAPI
        wire = DocumentedAPI(self.ident.route)
        self.bind_api(wire)
        wire.fail("send", "lost_ack")
        await self.send("snapshot", "draft 12%")
        self.restart()
        self.bind_api(wire)
        p = await self.send("final", "draft -12%")
        self.assertEqual((p.delivery, p.update_attempts, len(wire.messages)), ("confirmed", 1, 1))
        self.assertEqual(body_text(wire.cards[p.card_id]["card"]), "draft -12%")

    async def test_split_recovers_lost_preview_receipt_before_planning_cards(self):
        self.fake.fail_next("create", "lost_ack")
        await self.send("snapshot", "draft")
        ref = self.fake.requests[self.ident.key + ":card"]
        self.restart()
        self.fake.recover_create = AsyncMock(return_value=ref)
        p = await self.send("final", self.text)
        self.assert_series(p, self.text)
        self.assertEqual(p.parts[0]["card_id"], ref.card_id)
        self.assertNotEqual(p.parts[0]["ack_hash"], ref.render_hash)
        self.assertEqual(self.fake.counts["update"], 1)
        self.assertEqual(self.fake.counts["create"], len(p.parts))

    async def test_mismatched_split_receipt_repairs_only_that_part(self):
        create = self.fake.create
        async def stale(route, card, key):
            if ":card:1:" in key:
                card = deepcopy(card)
                next(el for el in card["body"]["elements"] if el.get("element_id") == "answer")["content"] = "old"
            return await create(route, card, key)
        self.fake.create = stale
        p = await self.send("final", self.text)
        self.assert_series(p, self.text)
        self.assertEqual(self.fake.counts["update"], 1)
        self.assertEqual([cid for op, cid, _ in self.fake.history if op == "update"], [p.parts[1]["card_id"]])

    async def test_405_seal_accepts_same_review_projection_without_confirming_delivery(self):
        from test_transport import DocumentedAPI
        wire = DocumentedAPI(self.ident.route)
        self.bind_api(wire)
        request = wire.request

        async def project(method, path, body=None):
            if path.endswith("/settings"):
                return HTTPResult(405, {})
            response = await request(method, path, body)
            if method == "GET":
                item = response.data["data"]["items"][0]["body"]
                item["content"] = item["content"].replace("2. beta", "1. beta")
            return response

        wire.request = project
        await self.send("snapshot", "draft")
        with self.assertLogs("moonawn_feishu.engine", "WARNING"):
            p = await self.send("final", "1. alpha\n2. beta")
        self.assertEqual((p.delivery, p.seal), ("attention", "closed"))
        self.assertEqual(len(wire.messages), 1)
        self.assertIsNotNone(self.store.operation("sealed:" + p.card_id))
        self.assertEqual(body_text(wire.cards[p.card_id]["card"]), p.body)

    async def test_unverifiable_is_sealed_and_not_retried_or_resent(self):
        await self.send("snapshot", "draft")
        self.project(lambda b: b.replace("2. beta", "1. beta"))
        with self.assertLogs("moonawn_feishu.engine", "WARNING") as logs:
            p = await self.send("final", "private content\n1. alpha\n2. beta")
        self.assertIn("verdict=unverifiable", logs.output[0])
        self.assertNotIn("private content", logs.output[0])
        self.assertEqual((p.delivery, p.mode, p.seal), ("attention", "card", "closed"))
        self.assertEqual(p.diagnostic, "unverifiable_card_kept:unknown_projection")
        self.assertFalse(self.engine.confirmed(self.ident, p.body))
        counts = self.fake.counts.copy()
        self.restart()
        await Runtime(self.engine).recover_once()
        await self.send()
        self.assertEqual(self.fake.counts, counts)
        self.assertFalse(self.fake.messages)
        self.assertEqual(body_text(self.fake.cards[p.card_id]["card"]), p.body)

    async def test_review_seal_recovers_after_restart_without_resending(self):
        await self.send("snapshot", "draft")
        self.project(lambda b: b.replace("2. beta", "1. beta"))
        self.fake.fail_next("close", "rate_limit")
        with self.assertLogs("moonawn_feishu.engine", "WARNING"):
            p = await self.send("final", "1. alpha\n2. beta")
        self.assertTrue(p.needs_attention_close)
        self.restart()
        self.now += 5
        self.fake.read = AsyncMock(side_effect=AssertionError("no revalidation"))
        await Runtime(self.engine).recover_once()
        p = self.engine.phases[self.ident.key]
        self.assertEqual((p.delivery, p.seal), ("attention", "closed"))
        self.assertEqual(p.diagnostic, "unverifiable_card_kept:unknown_projection")
        self.assertEqual((self.fake.counts["close"], self.fake.counts["update"]), (2, 1))
        self.assertFalse(self.fake.messages)

    async def test_attention_seal_budget_persists_across_restarts(self):
        self.phase.header.pop("oversize_mode")
        await self.send("snapshot", "draft")
        self.fake.fail_next("send_text", "reject")
        for _ in range(4):
            self.fake.fail_next("close", "offline")
        await self.send("final", self.text)
        for _ in range(4):
            self.restart()
            self.now += 30
            await Runtime(self.engine).recover_once()
        p = self.engine.phases[self.ident.key]
        self.assertEqual((p.delivery, p.diagnostic), ("attention", "text_rejected"))
        self.assertEqual((self.fake.counts["close"], self.fake.counts["send_text"]), (3, 1))
        self.assertFalse(p.needs_attention_close)

    async def test_mixed_reply_recovers_unsealed_prefix_without_replacing_it(self):
        await self.send("snapshot", "draft")
        self.fake.fail_next("close", "offline")
        self.fake.fail_next("close", "offline")
        self.fake.fail_next("create", "reject")
        p = await self.send("final", self.text)
        self.assertEqual((p.delivery, p.seal, p.mode), ("confirmed", "unknown", "text"))
        counts = self.fake.counts.copy()
        self.restart()
        p = await self.send()
        self.assertTrue(p.parts[0]["sealed"])
        self.assertEqual(p.seal, "closed")
        self.assertEqual(body_text(self.fake.cards[p.card_id]["card"]), p.parts[0]["text"])
        self.assertEqual(self.fake.counts["close"], counts["close"] + 1)
        for method in ("create", "update", "send_text"):
            self.assertEqual(self.fake.counts[method], counts[method])

    async def test_styled_automatic_link_never_retires_long_card(self):
        url = "https://x.com/a"
        text = "甲" * 5100 + "\n" + url + "\nend"
        self.project(lambda b: b.replace(url, f'<a href="{url}"><b>{url}</b></a>'))
        await self.send("snapshot", "draft")
        p = await self.send("final", text)
        for _ in range(4):
            await self.send()
        self.assertEqual((p.delivery, p.mode, p.seal), ("attention", "card", "closed"))
        self.assertFalse(self.fake.messages or p.preview_retired)

    async def test_seal_only_never_reads_body_again(self):
        await self.send("snapshot", "draft")
        self.project(lambda b: b.replace("```text", "```Text"))
        self.fake.fail_next("close", "rate_limit")
        with self.assertLogs("moonawn_feishu.engine", "WARNING"):
            p = await self.send("final", "lead\n```text\nline\n```\nend")
        self.assertEqual((p.delivery, p.seal), ("attention", "open"))
        self.now += 4
        self.restart()
        self.fake.read = AsyncMock(side_effect=AssertionError("must not revalidate confirmed body"))
        p = await self.send()
        self.assertEqual((p.delivery, p.seal), ("attention", "closed"))
        self.assertFalse(self.fake.messages)

    async def test_rejected_part_two_seal_allows_three_then_recovers_independently(self):
        self.fake.fail_next("close", "")
        self.fake.fail_next("close", "reject")
        text = self.text + "丙" * 4000
        p = await self.send("final", text)
        self.assertEqual(self.fake.counts["create"], 3)
        self.assertTrue(all(part["verified"] for part in p.parts))
        self.assertEqual([part["sealed"] for part in p.parts], [True, False, True])
        self.restart()
        self.assert_series(await self.send(), text)
        self.assertEqual(self.fake.counts["create"], 3)
        self.assertEqual(self.fake.counts["update"], 0)

    async def test_rejected_text_handoff_closes_untouched_original(self):
        self.phase.header.pop("oversize_mode")
        await self.send("snapshot", "preview")
        self.fake.fail_next("send_text", "reject")
        p = await self.send("final", self.text)
        self.assertEqual((p.delivery, p.seal, p.preview_retired), ("attention", "closed", False))
        self.assertEqual(body_text(self.fake.cards[p.card_id]["card"]), "preview")
        self.assertEqual(self.fake.counts["update"], 0)

    async def test_broken_phase_cannot_stop_other_chat_recovery(self):
        other = Identity(replace(self.ident.route, chat="other"), "turn2")
        self.engine.accept(Event(self.ident, "f", 1, "final", "first"))
        self.engine.accept(Event(other, "b", 0, "begin"))
        self.engine.accept(Event(other, "f", 1, "final", "second"))
        sync = self.engine.sync
        async def isolated(key):
            if key == self.ident.key:
                raise KeyError("private payload")
            return await sync(key)
        self.engine.sync = isolated
        with self.assertLogs("moonawn_feishu.runtime", "WARNING") as logs:
            await Runtime(self.engine).recover_once()
        self.assertNotIn("private payload", logs.output[0])
        self.assertTrue(self.engine.confirmed(other, "second"))

    async def test_private_studio_review_keeps_card_and_corrects_only_its_reaction(self):
        from enum import Enum
        from test_hermes_plugin import NativeAdapter, Result
        from moonawn_feishu.runtime import Scope

        outcome = Enum("Outcome", "SUCCESS FAILURE")
        reactions = []

        class Native(NativeAdapter):
            async def on_processing_complete(self, event, result):
                reactions.append(result)

        adapter = adapter_class(Native)()
        adapter.native_calls = []
        adapter._moonawn = runtime = Runtime(self.engine)
        scope = Scope(replace(self.ident.route, thread=""), "session", "incoming",
                      {**self.phase.header, "chat_type": "p2p"})
        reply = runtime.begin(scope)
        dispatch = Dispatch(adapter, scope, session=reply)
        event = types.SimpleNamespace(message_id="incoming", source=types.SimpleNamespace(chat_id="chat"))
        module = types.ModuleType("gateway.platforms.base")
        module.SendResult = Result
        text = ("# 私聊测试\n## 状态\n|项目|结果|\n|---|---|\n|甲|✅|\n|乙|⚠️|\n"
                "### 详情\n> private sample  \n> `code`  \n" + "```text\nA   B\n    ↓\nC\n```\n" * 3)
        text += "文" * (3995 - len(text))
        def rewrite(value):
            return (value.replace("```text", "```Text").replace("⚠️", "⚠")
                    .replace("> ", "&gt; ").replace("  \n", "\n").replace("A   B", "A B")
                    .replace("`code`", "<code>code</code>"))

        self.project(rewrite)
        reply.emit("snapshot", "preview")
        await reply.queue.drain()
        token = _dispatch.set(dispatch)
        with patch.dict(sys.modules, {"gateway.platforms.base": module}), self.assertLogs(
                "moonawn_feishu.engine", "WARNING") as logs:
            result = await adapter.send("chat", text, metadata={"notify": True})
        _dispatch.reset(token)
        self.assertFalse(result.success)
        self.assertTrue(adapter._send_retry_is_final(result))
        p = reply.phase
        self.assertEqual((p.delivery, p.seal, p.preview_retired), ("attention", "closed", False))
        self.assertEqual(body_text(self.fake.cards[p.card_id]["card"]), text)
        self.assertFalse(self.fake.messages or adapter.native_calls)
        self.assertNotIn("private sample", str(logs.output))
        path = self.path.with_name("last_readback_mismatch.json")
        record = json.loads(path.read_text())
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual((record["expected"], record["observed"], record["verdict"]),
                         (text, rewrite(text), "unverifiable"))

        async def complete(ev, expected):
            await adapter.on_processing_complete(ev, outcome.FAILURE)
            await adapter._moonawn_reactions.close()
            self.assertEqual(reactions[-1], expected)

        await complete(types.SimpleNamespace(message_id="other", source=event.source), outcome.FAILURE)
        await complete(event, outcome.SUCCESS)
        await complete(event, outcome.FAILURE)  # result consumed once
        for failed, state, card, expected in (
            (True, "attention", p.card_id, outcome.FAILURE),
            (False, "confirmed", p.card_id, outcome.SUCCESS),
            (False, "unknown", p.card_id, outcome.FAILURE),
            (False, "attention", "", outcome.FAILURE),
            (False, "attention", p.card_id, outcome.FAILURE),
        ):
            p.delivery, p.card_id = state, card
            if not failed:
                p.diagnostic = "operation_rejected"
            dispatch.consumer = types.SimpleNamespace(host_failed=failed)
            adapter._track_card_result(dispatch)
            await complete(event, expected)

    async def test_evidence_replaces_previous_and_failed_write_is_nonfatal(self):
        await self.send("snapshot", "draft")
        self.project(lambda _: "short")
        with self.assertLogs("moonawn_feishu.engine", "WARNING"):
            await self.send("final", "private text " * 30)
            path = self.path.with_name("last_readback_mismatch.json")
            self.assertEqual(json.loads(path.read_text())["verdict"], "mismatch")
            self.project(lambda _: "new")
            await self.send()
            self.assertEqual(json.loads(path.read_text())["observed"], "new")
            with patch("moonawn_feishu.store.os.replace", side_effect=OSError):
                await self.send()
        self.assertEqual(list(path.parent.glob("last_readback*")), [path])

    async def test_host_never_calls_native_for_existing_card_on_store_close_or_attention(self):
        from test_hermes_plugin import NativeAdapter, Result
        from moonawn_feishu.runtime import Scope
        adapter = adapter_class(NativeAdapter)()
        adapter.native_calls = []
        adapter._moonawn = runtime = Runtime(self.engine)
        scope = Scope(self.ident.route, "session", "inbound")
        reply = runtime.begin(scope)
        reply.emit("snapshot", "preview")
        await reply.queue.drain()
        token = _dispatch.set(Dispatch(adapter, scope, session=reply))
        self.addCleanup(_dispatch.reset, token)
        module = types.ModuleType("gateway.platforms.base")
        module.SendResult = Result
        with patch.dict(sys.modules, {"gateway.platforms.base": module}):
            for mode in ("attention", "closed", "exception", "detached"):
                reply.phase.delivery = "attention" if mode in ("attention", "detached") else "pending"
                reply.phase.diagnostic = "unverifiable_card_kept:unknown_projection"
                if mode == "closed":
                    self.store.close()
                if mode == "detached":
                    adapter._moonawn = None
                reply.commit = AsyncMock(return_value=False, side_effect=(
                    sqlite3.ProgrammingError("closed") if mode == "exception" else None))
                result = await adapter.send(self.ident.route.chat, "final", metadata={"notify": True})
                self.assertFalse(result.success)
                self.assertTrue(adapter._send_retry_is_final(result))
                self.assertEqual(adapter.native_calls, [])

    def assert_series(self, p, text):
        self.assertEqual((p.mode, p.delivery, p.seal), ("cards", "confirmed", "closed"))
        self.assertEqual(p.diagnostic, "multi_card_continuation_confirmed")
        self.assertTrue(all(part["verified"] and part["sealed"] for part in p.parts))
        self.assertEqual([part["card_id"] for part in p.parts], list(self.fake.cards))
        self.assertEqual("".join(part["text"] for part in p.parts), text)
        self.assertEqual("".join(body_text(c["card"]) for c in self.fake.cards.values()), text)
        self.assertTrue(all(c["closed"] for c in self.fake.cards.values()))
        self.assertEqual(self.fake.counts["send_text"], 0)
        for c in self.fake.cards.values():
            self.assertLessEqual(len(json.dumps(c["card"], ensure_ascii=False).encode()), CARD_BYTES)

    def test_card_chunks_preserve_fences_tables_headings_and_utf8(self):
        fence = "~~~~python\r\nprint('甲')\r\n\r\nprint('乙')\r\n~~~~\r\n"
        table = "| 项目 | 数 |\n| --- | --- |\n| 甲 | 1 |\n"
        heading = "## 后续\n下一段正文\n"
        text = "首段" * 9 + "\r\n\r\n" + fence + table + heading + "尾段😀" * 40
        parts = card_chunks(text, 64)
        self.assertEqual(parts[0], "首段" * 9 + "\r\n\r\n")
        for block in (fence, table, heading):
            self.assertTrue(any(block in part for part in parts))
        for size in (4, 7, 19, 64, 101, 18_000):
            parts = card_chunks(text, size)
            self.assertEqual("".join(parts), text)
            self.assertTrue(all(0 < len(part.encode()) <= size for part in parts))
            self.assertFalse(any(a.endswith("\r") and b.startswith("\n") for a, b in zip(parts, parts[1:])))
        self.assertEqual(card_chunks(""), [])
        for size in (0, 3):
            with self.assertRaises(ValueError):
                card_chunks("😀", size)

    async def test_live_card_reused_for_first_part_and_kpis_only_on_last(self):
        live = await self.send("snapshot", "甲" * 400)
        original = live.card_id, live.message_id, live.sequence
        text = self.text + "丙" * 3000
        p = await self.send("final", text)
        self.assert_series(p, text)
        self.assertEqual((p.card_id, p.message_id), original[:2])
        self.assertEqual(p.sequence, original[2] + 2)
        self.assertEqual(p.parts[0]["sequence"], p.sequence)
        self.assertEqual(len(p.parts), 3)
        self.assertEqual([v for op, _, v in self.fake.history if op == "update"], [p.parts[0]["text"]])
        for i, entry in enumerate(self.fake.cards.values(), 1):
            elements = entry["card"]["body"]["elements"]
            status = json.dumps(elements[0], ensure_ascii=False)
            self.assertIn(f"Part {i}/3", status)
            self.assertIn("still", status)
            self.assertNotIn("motion", status)
            if i < 3:
                self.assertNotIn("Done", status)
                self.assertEqual(elements[-1]["tag"], "markdown")
                self.assertIn(f"Continued below ↓ · Part {i}/3", elements[-1]["content"])
            else:
                self.assertIn("✓ Done", status)
                self.assertEqual(elements[-1]["tag"], "collapsible_panel")
                for label in ("CONTEXT", "CACHE", "TOKENS"):
                    self.assertIn(label, json.dumps(elements[-1]))
        self.assertTrue(self.engine.confirmed(self.ident, text))
        counts = self.fake.counts.copy()
        self.restart()
        await self.send()
        self.assertEqual(self.fake.counts, counts)

    async def test_restart_after_first_seal_creates_only_remaining_card(self):
        await self.send("snapshot", "preview")
        self.fake.fail_next("create", "rate_limit")
        p = await self.send("final", self.text)
        self.assertNotEqual(p.delivery, "confirmed")
        self.assertTrue(p.parts[0]["verified"] and p.parts[0]["sealed"])
        self.assertFalse(p.parts[1]["attempted"])
        first_history = list(self.fake.history)
        self.restart()
        self.now += 3
        p = await self.send()
        self.assert_series(p, self.text)
        self.assertEqual([op for op, _, _ in self.fake.history[len(first_history):]], ["create", "close"])
        self.assertIn(f"{self.ident.key}:card:1:{p.content_hash}", self.fake.requests)

    async def test_lost_preview_update_or_close_ack_is_reconciled_before_continuing(self):
        await self.send("snapshot", "preview")
        self.fake.fail_next("update", "lost_ack")
        p = await self.send("final", self.text)
        self.assertEqual((p.delivery, len(self.fake.cards)), ("unknown", 1))
        self.restart()
        self.fake.fail_next("close", "lost_ack")
        p = await self.send()
        self.assertNotEqual(p.delivery, "confirmed")
        self.assertFalse(p.parts[0]["sealed"])
        self.restart()
        self.assert_series(await self.send(), self.text)
        self.assertEqual(self.fake.counts["update"], 1)
        self.assertEqual(self.fake.counts["close"], 2)

    async def test_direct_create_lost_ack_requires_receipt_and_never_resends(self):
        self.fake.fail_next("create", "lost_ack")
        p = await self.send("final", self.text)
        key = f"{self.ident.key}:card:0:{p.content_hash}"
        self.assertIn(key, self.fake.requests)
        self.restart()
        self.assertEqual((await self.send()).delivery, "unknown")
        self.assertEqual(self.fake.counts["create"], 1)
        self.fake.recover_create = AsyncMock(return_value=self.fake.requests[key])
        self.assert_series(await self.send(), self.text)
        self.fake.recover_create.assert_awaited_once_with(self.ident.route, key)

    async def test_continuation_lost_send_ack_uses_durable_outbox_and_compacts(self):
        from test_transport import DocumentedAPI
        wire = DocumentedAPI(self.ident.route)
        def bind():
            self.engine.transport = FeishuTransport(self.store, wire, tenant="app", bot="bot",
                                                    profile="profile", send_interval=0)
        bind()
        await self.send("snapshot", "preview")
        wire.fail("send", "lost_ack")
        p = await self.send("final", self.text)
        self.assertEqual(p.delivery, "unknown")
        self.assertTrue(p.parts[1]["attempted"])
        self.assertFalse(p.parts[1]["card_id"])
        self.restart()
        bind()
        p = await self.send()
        self.assertEqual((p.delivery, p.seal, len(wire.messages), len(wire.cards)), ("confirmed", "closed", 2, 2))
        self.assertEqual("".join(body_text(c["card"]) for c in wire.cards.values()), self.text)
        self.assertTrue(all(c["card"]["config"]["streaming_mode"] is False for c in wire.cards.values()))
        self.assertEqual(self.store.compact(before=p.updated_at + 1), 1)
        self.restart()
        count = len(wire.requests)
        bind()
        p = await self.send()
        self.assertTrue(p.archived and not p.parts and not p.body)
        self.assertTrue(self.engine.confirmed(self.ident, self.text))
        self.assertEqual(len(wire.requests), count)

    async def test_rejected_continuation_sends_only_unverified_suffix_as_text(self):
        await self.send("snapshot", "preview")
        self.fake.fail_next("create", "reject")
        p = await self.send("final", self.text)
        self.assertEqual((p.delivery, p.mode, p.seal), ("confirmed", "text", "closed"))
        first = body_text(self.fake.cards[p.card_id]["card"])
        self.assertEqual(first, self.text[:6000])
        self.assertEqual(first + "".join(m["text"] for m in self.fake.messages.values()), self.text)
        self.restart()
        counts = self.fake.counts.copy()
        await self.send()
        self.assertEqual(self.fake.counts, counts)

    async def test_wrong_readback_stops_series_without_claiming_delivery(self):
        self.fake.fail_next("read", "wrong_body")
        p = await self.send("final", self.text)
        self.assertEqual((p.delivery, len(self.fake.cards)), ("unknown", 1))
        self.assertFalse(self.engine.confirmed(self.ident, self.text))
        self.assertFalse(p.parts[0]["verified"])
        self.assertFalse(self.fake.messages)
        self.assert_series(await self.send(), self.text)

    async def test_budget_preflight_handles_escaped_content_or_falls_back_losslessly(self):
        text = '"\\' * 12_000
        self.assert_series(await self.send("final", text), text)
        self.assertGreater(len(self.phase.parts), 2)

    async def test_indivisible_card_budget_failure_uses_verified_text(self):
        with patch.object(self.engine, "_part_card", side_effect=CardBudgetExceeded):
            p = await self.send("final", self.text)
        self.assertEqual((p.mode, p.delivery, p.seal), ("text", "confirmed", "closed"))
        self.assertEqual("".join(m["text"] for m in self.fake.messages.values()), self.text)

    async def test_legacy_default_uses_text_even_after_a_preview(self):
        self.phase.header.pop("oversize_mode")
        await self.send("snapshot", "preview")
        p = await self.send("final", self.text)
        self.assertEqual(p.mode, "text")
        self.assertEqual(body_text(self.fake.cards[p.card_id]["card"]), "Full reply sent as text.")
        self.assertEqual("".join(m["text"] for m in self.fake.messages.values()), self.text)


class TailLatencyAndStoreTests(unittest.IsolatedAsyncioTestCase):
    async def test_store_uses_wal_normal_and_supports_online_backup(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "delivery.db"
            store = Store(db_path)
            try:
                mode = store.db.execute("PRAGMA journal_mode").fetchone()[0]
                sync = store.db.execute("PRAGMA synchronous").fetchone()[0]
                busy = store.db.execute("PRAGMA busy_timeout").fetchone()[0]
                self.assertEqual(mode.lower(), "wal")
                self.assertEqual(sync, 1)  # NORMAL
                self.assertEqual(busy, 5000)

                store.save_operation("k", {"state": "done"})
                backup_path = Path(tmp) / "backup.db"
                store.backup(backup_path)
                conn = sqlite3.connect(backup_path)
                try:
                    row = conn.execute("SELECT state FROM operations WHERE key='k'").fetchone()
                    self.assertEqual(json.loads(row[0])["state"], "done")
                finally:
                    conn.close()
            finally:
                store.close()

    async def test_diagnostics_skips_idle_disk_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            health = Path(tmp) / "health.json"
            writes = [0]
            diag = Diagnostics(health, lambda: {}, interval=0.02)
            orig = diag._write_snapshot

            def counting_write(data):
                writes[0] += 1
                return orig(data)

            diag._write_snapshot = counting_write
            diag.start()
            await asyncio.sleep(0.09)
            # Only the initial dirty snapshot should have been written while idle.
            self.assertEqual(writes[0], 1)
            self.assertGreaterEqual(diag.idle_writes_skipped, 1)
            diag.record("api_update", 0.01)
            await asyncio.sleep(0.05)
            self.assertGreaterEqual(writes[0], 2)
            await diag.close()


class MultiplexRegistrationTests(unittest.TestCase):
    def test_second_profile_register_shares_hooks_and_registers_scoped_platform(self):
        from moonawn_feishu import plugin as plugin_mod

        class _ManagedFactory:
            _moonawn_managed = True

        class _Registry:
            def __init__(self):
                self.entries = {}
            def get(self, name):
                return self.entries.get(name)

        class _FakeTurnMixin:
            pass

        reg = _Registry()
        fake_reg_mod = types.ModuleType("gateway.platform_registry")
        fake_reg_mod.platform_registry = reg
        fake_turn_mod = types.ModuleType("gateway.run_turn")
        fake_turn_mod.GatewayTurnMixin = _FakeTurnMixin

        prev_gw = sys.modules.get("gateway")
        prev_reg = sys.modules.get("gateway.platform_registry")
        prev_turn = sys.modules.get("gateway.run_turn")
        sys.modules["gateway"] = prev_gw or types.ModuleType("gateway")
        sys.modules["gateway.platform_registry"] = fake_reg_mod
        sys.modules["gateway.run_turn"] = fake_turn_mod

        torn_down = [0]
        registered_factories = []

        def _fake_register_feishu(rctx):
            rctx.register_platform(name="feishu", adapter_factory=object)

        _FakeTurnMixin._moonawn_multiplex_state = {
            "refs": 1,
            "adapter_cls": _ManagedFactory,
            "register_feishu": _fake_register_feishu,
            "undo": lambda: torn_down.__setitem__(0, torn_down[0] + 1),
        }
        unloads = []

        class _Ctx:
            def on_unload(self, fn):
                unloads.append(fn)
            def register_platform(self, **kwargs):
                registered_factories.append(kwargs["adapter_factory"])
                reg.entries[kwargs["name"]] = types.SimpleNamespace(adapter_factory=kwargs["adapter_factory"])

        try:
            # Second profile (e.g. work) has no scoped "feishu" entry yet:
            # it must reuse _ManagedFactory, register into its own scope, and NOT double-wrap hooks.
            plugin_mod.register(_Ctx())
            self.assertEqual(_FakeTurnMixin._moonawn_multiplex_state["refs"], 2)
            self.assertEqual(registered_factories, [_ManagedFactory])
            self.assertEqual(len(unloads), 1)
            # First unload only decrements refcount; hooks stay active for the remaining profile.
            unloads[0]()
            self.assertEqual(_FakeTurnMixin._moonawn_multiplex_state["refs"], 1)
            self.assertEqual(torn_down[0], 0)
            # Final unload tears down shared hooks cleanly.
            unloads[0]()
            self.assertEqual(_FakeTurnMixin._moonawn_multiplex_state["refs"], 0)
            self.assertEqual(torn_down[0], 1)
        finally:
            if prev_reg is None:
                sys.modules.pop("gateway.platform_registry", None)
            else:
                sys.modules["gateway.platform_registry"] = prev_reg
            if prev_turn is None:
                sys.modules.pop("gateway.run_turn", None)
            else:
                sys.modules["gateway.run_turn"] = prev_turn
            if prev_gw is None:
                sys.modules.pop("gateway", None)


    def test_record_delivery_obligation_accepts_v106_routing_metadata(self):
        from moonawn_feishu.plugin import adapter_class

        forwarded = []

        class _Base:
            async def _record_delivery_obligation(
                self, event, session_key, text_content, delivery_adapter, is_ephemeral_response,
                routing_metadata=None,
            ):
                forwarded.append(routing_metadata)
                return "ob_1"

        sub_cls = adapter_class(_Base)
        inst = sub_cls.__new__(sub_cls)
        inst._moonawn = None
        ev = types.SimpleNamespace(message_id="om_1", source=types.SimpleNamespace(chat_id="oc_1"))
        res = asyncio.run(inst._record_delivery_obligation(
            ev, "sk_1", "hi", inst, False, routing_metadata={"thread_id": "omt_1"},
        ))
        self.assertEqual(res, "ob_1")
        self.assertEqual(forwarded, [{"thread_id": "omt_1"}])


class StreamResilienceRegressionTests(unittest.TestCase):
    def test_closed_store_during_midturn_disconnect_never_crashes_telemetry_or_history(self):
        from moonawn_feishu.telemetry import DurationHistory, TurnTelemetry
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "delivery.db")
            history = DurationHistory(store, "ns")
            self.assertFalse(store.closed)
            store.close()
            self.assertTrue(store.closed)
            # Idempotent second close and safe reads/writes after teardown
            store.close()
            self.assertEqual(history.samples("openai/gpt", []), [])
            self.assertFalse(history.record("r1", "openai/gpt", [], 12.0))
            tel = TurnTelemetry(history, "turn-1")
            snap = tel.snapshot()
            self.assertEqual(snap["eta"]["state"], "cold")

    def test_synthetic_non_feishu_reply_to_is_sanitized_on_native_send_only(self):
        from moonawn_feishu.plugin import _is_synthetic_reply_id, adapter_class

        synthetic_hex = "a1b2c3d4" * 4
        valid_id = "om" + "_123"
        self.assertTrue(_is_synthetic_reply_id(synthetic_hex))
        self.assertFalse(_is_synthetic_reply_id(valid_id))
        self.assertFalse(_is_synthetic_reply_id("anchor-1"))

        seen = []

        class _Base:
            async def send(self, chat_id, content, reply_to=None, metadata=None):
                seen.append((chat_id, reply_to, metadata))
                return "sent"

        sub_cls = adapter_class(_Base)
        inst = sub_cls.__new__(sub_cls)
        inst._moonawn = None

        # Non-thread send with synthetic 32-hex reply_to drops reply_to
        asyncio.run(inst.send("oc_1", "hello", reply_to=synthetic_hex, metadata={}))
        # Legitimate Feishu message ID is preserved
        asyncio.run(inst.send("oc_1", "hello", reply_to=valid_id, metadata={}))
        # Thread send keeps anchor untouched so it never escapes its topic
        asyncio.run(inst.send("oc_1", "hello", reply_to=synthetic_hex, metadata={"thread_id": "omt_1"}))

        self.assertEqual(seen[0][1], None)
        self.assertEqual(seen[1][1], valid_id)
        self.assertEqual(seen[2][1], synthetic_hex)

    def test_child_agent_role_badge_and_group_recipient_distinction(self):
        from moonawn_feishu.identity_profile import resolve_profile_identity, resolve_recipient_identity
        from moonawn_feishu.render import body_text, render

        # Child profile automatically receives Subagent role badge in en locale
        child_id = resolve_profile_identity("work", env={"MOONAWN_FEISHU_LOCALE": "en"})
        self.assertEqual(child_id["identity_label"], "work")
        self.assertEqual(child_id["default_style"], "dust")
        self.assertEqual(child_id["role_badge"], "Subagent")
        self.assertEqual(child_id["role_color"], "blue")

        # Group chat owner vs member vs DM suppression vs raw platform ID rejection
        owner_src = types.SimpleNamespace(chat_type="group", user_id="admin-1", user_id_alt="", user_name="安月")
        member_src = types.SimpleNamespace(chat_type="group", user_id="user-2", user_id_alt="", user_name="Alice")
        dm_src = types.SimpleNamespace(chat_type="dm", user_id="admin-1", user_id_alt="", user_name="安月")
        raw_id_src = types.SimpleNamespace(chat_type="group", user_id="user-3", user_id_alt="", user_name="ou" + "_secret999")

        owner_rec = resolve_recipient_identity(owner_src, admin_ids={"admin-1"}, show_recipient="group")
        member_rec = resolve_recipient_identity(member_src, admin_ids={"admin-1"}, show_recipient="group")
        dm_rec = resolve_recipient_identity(dm_src, admin_ids={"admin-1"}, show_recipient="group")
        raw_rec = resolve_recipient_identity(raw_id_src, admin_ids={"admin-1"}, show_recipient="group")

        self.assertEqual(owner_rec, {"recipient_name": "安月", "recipient_role": "owner", "chat_type": "group"})
        self.assertEqual(member_rec, {"recipient_name": "Alice", "recipient_role": "member", "chat_type": "group"})
        self.assertEqual(dm_rec, {})
        # Raw platform IDs are stripped (never leaked), while group member role is still attributed
        self.assertEqual(raw_rec, {"recipient_name": "", "recipient_role": "member", "chat_type": "group"})
        oid = "ou" + "_partner999"
        self.assertEqual(resolve_recipient_identity(raw_id_src, open_id=oid), {**raw_rec, "recipient_open_id": oid})

        # Render child card in group chat replying to owner: header has Subagent tag,
        # recipient element is separate from answer, and body_text stays 100% pure.
        phase = Phase(Identity(Route("a", "a", "work", "c"), "t-child-owner"))
        phase.header = {
            "style": "starflow",
            "edition": "dust",
            "header_mode": "studio",
            "locale": "en",
            "identity_label": "Work",
            "role_badge": "Subagent",
            "role_color": "blue",
            "png": "img_still",
            **owner_rec,
        }
        phase.body = "Done with report."
        phase.terminal = "final"
        phase.metrics = {"elapsed_s": 4.2, "iteration": 1}
        card = render(phase)
        self.assertEqual(body_text(card), "Done with report.")
        els = card["body"]["elements"]
        status_json = json.dumps(els[0], ensure_ascii=False)
        self.assertIn("Work", status_json)
        self.assertIn("Subagent", status_json)
        recipient_el = next((e for e in els if e.get("element_id") == "recipient"), None)
        self.assertIsNotNone(recipient_el)
        self.assertIn("安月", recipient_el["content"])
        self.assertIn("Owner", recipient_el["content"])

        # Delegating state on main profile highlights target child profile
        del_phase = Phase(Identity(Route("a", "a", "default", "c"), "t-delegate"))
        del_phase.header = {
            "style": "starflow",
            "edition": "veil",
            "header_mode": "studio",
            "locale": "en",
            "identity_label": "月芒",
            "gif": "img_gif",
            **member_rec,
        }
        del_phase.tools = {
            "call-del": {
                "label": "delegate_task",
                "state": "running",
                "data": {"preview": "↳ Delegate work"},
            }
        }
        del_card = render(del_phase)
        del_header_json = json.dumps(del_card["body"]["elements"][0], ensure_ascii=False)
        self.assertIn("Delegating", del_header_json)
        self.assertIn("→ work", del_header_json)
        rec_member_el = next((e for e in del_card["body"]["elements"] if e.get("element_id") == "recipient"), None)
        self.assertIsNotNone(rec_member_el)
        self.assertIn("Alice", rec_member_el["content"])
        self.assertIn("Member", rec_member_el["content"])

        # Unnamed external group member still gets Group Member badge without leaking IDs
        anon_phase = Phase(Identity(Route("a", "a", "default", "c"), "t-anon"))
        anon_phase.header = {
            "style": "starflow", "edition": "veil", "header_mode": "studio", "locale": "en",
            "identity_label": "月芒", "png": "img_still", **raw_rec,
        }
        anon_phase.body = "ok"
        anon_phase.terminal = "final"
        anon_card = render(anon_phase)
        anon_rec_el = next((e for e in anon_card["body"]["elements"] if e.get("element_id") == "recipient"), None)
        self.assertIsNotNone(anon_rec_el)
        self.assertIn("Group Member", anon_rec_el["content"])
        self.assertNotIn("secret999", anon_rec_el["content"])

    def test_25kb_long_chinese_reply_stays_in_card_and_group_hides_plugin_update_notices(self):
        from moonawn_feishu.plugin import _group_internal_ops_notice
        from moonawn_feishu.render import CARD_BYTES, body_text, render

        # 8,000-char Chinese reply (~24 KB body + chrome ~26 KB) stays on one card under 28.5 KB budget
        long_text = ("这是一个用于验证长文单卡展示的中文段落。\n\n") * 400
        phase = Phase(Identity(Route("a", "a", "default", "c"), "t-long"))
        phase.header = {
            "style": "starflow", "edition": "veil", "header_mode": "studio", "locale": "en",
            "identity_label": "月芒", "png": "img_still",
        }
        phase.body = long_text
        phase.terminal = "final"
        phase.metrics = {"elapsed_s": 219.1, "iteration": 2, "usage": {"input": 50000, "output": 3200}}
        card = render(phase)
        self.assertEqual(body_text(card), long_text)
        self.assertLessEqual(len(json.dumps(card, ensure_ascii=False).encode("utf-8")), CARD_BYTES)

        # Internal plugin auto-update notice suppressed in group chats, preserved in DMs
        group_src = types.SimpleNamespace(chat_type="group")
        dm_src = types.SimpleNamespace(chat_type="dm")
        update_notice = types.SimpleNamespace(
            key="plugin-auto-apply.1",
            text="✓ Plugins updated automatically: advanced-delegation. Turn this off with `hermes plugins auto-update off`.",
        )
        normal_notice = types.SimpleNamespace(key="user.1", text="Task reminder")
        self.assertTrue(_group_internal_ops_notice(group_src, update_notice))
        self.assertFalse(_group_internal_ops_notice(dm_src, update_notice))
        self.assertFalse(_group_internal_ops_notice(group_src, normal_notice))

    def test_store_compact_archives_settled_unverifiable_kept_only_and_runtime_facts_split_pending(self):
        from moonawn_feishu.diagnostics import runtime_facts
        from moonawn_feishu.model import digest

        with tempfile.TemporaryDirectory() as folder:
            store = Store(Path(folder) / "delivery.db")
            self.addCleanup(store.close)
            route = Route("t", "b", "p", "c")

            def _make(turn, *, delivery, seal, diag, updated_at, body="长文正文" * 200):
                p = Phase(Identity(route, turn))
                p.terminal = "final"
                p.delivery = delivery
                p.seal = seal
                p.diagnostic = diag
                p.body = body
                p.content_hash = digest(body)
                p.card_id = f"card_{turn}"
                p.message_id = f"msg_{turn}"
                p.header = {"recipient_open_id": "ou_testuser1", "header_mode": "studio"}
                p.updated_at = updated_at
                store.save(p)
                store.save_operation(f"{p.identity.key}:card:entity", {"state": "done", "request_hash": f"h_{turn}", "data": {"card_id": p.card_id}})
                return p

            old_ts, fresh_ts, cutoff = 100.0, 2000.0, 1000.0
            # Eligible: old settled unverifiable_card_kept (closed)
            p_old_kept = _make("old_kept", delivery="attention", seal="closed", diag="unverifiable_card_kept:unknown_projection", updated_at=old_ts)
            # Not eligible: fresh settled unverifiable_card_kept
            p_fresh_kept = _make("fresh_kept", delivery="attention", seal="closed", diag="unverifiable_card_kept:unknown_projection", updated_at=fresh_ts)
            # Adversarial: old unverifiable_card_kept STILL OPEN (unsealed) -> MUST NOT archive
            p_open_kept = _make("open_kept", delivery="attention", seal="open", diag="unverifiable_card_kept:unknown_projection", updated_at=old_ts)
            # Adversarial: old genuine failure attention (operation_rejected, closed) -> MUST NOT archive
            p_rejected = _make("rejected", delivery="attention", seal="closed", diag="operation_rejected", updated_at=old_ts)
            # Confirmed but unsealed -> pending_seal, MUST NOT archive
            p_seal_pending = _make("seal_pend", delivery="confirmed", seal="open", diag="", updated_at=old_ts)

            # Check runtime_facts BEFORE compact
            class _FakeAdapter:
                pass
            _FakeAdapter.__name__ = "MoonawnFeishuAdapter"
            adapter = _FakeAdapter()
            adapter._moonawn = types.SimpleNamespace(
                engine=types.SimpleNamespace(phases={p.identity.key: p for p in store.all()})
            )
            fake_reg = types.SimpleNamespace(platform_registry=types.SimpleNamespace(get=lambda _: types.SimpleNamespace(adapter_factory=_FakeAdapter)))
            with unittest.mock.patch.dict(sys.modules, {"gateway": types.SimpleNamespace(platform_registry=fake_reg), "gateway.platform_registry": fake_reg}):
                facts_before = runtime_facts(adapter)
            self.assertEqual(facts_before["kept_unverified"], 2)   # old_kept + fresh_kept
            self.assertEqual(facts_before["pending_delivery"], 2)  # open_kept + rejected
            self.assertEqual(facts_before["pending_seal"], 1)      # seal_pend

            # Compact before cutoff: ONLY p_old_kept must be archived
            compacted = store.compact(before=cutoff)
            self.assertEqual(compacted, 1)
            by_turn = {p.identity.turn: p for p in store.all()}
            self.assertTrue(by_turn["old_kept"].archived)
            self.assertEqual(by_turn["old_kept"].body, "")
            self.assertEqual(by_turn["old_kept"].content_hash, p_old_kept.content_hash)
            self.assertNotIn("recipient_open_id", by_turn["old_kept"].header)
            self.assertEqual(store.operation(f"{p_old_kept.identity.key}:card:entity"), {"state": "archived", "request_hash": "h_old_kept"})

            # Adversarial invariants: none of the protected phases were compacted
            for turn in ("fresh_kept", "open_kept", "rejected", "seal_pend"):
                self.assertFalse(by_turn[turn].archived, f"{turn} must not be archived")
                self.assertTrue(by_turn[turn].body, f"{turn} body must remain intact")

            # After compact, archived old_kept no longer inflates kept_unverified
            adapter._moonawn.engine.phases = {p.identity.key: p for p in store.all()}
            with unittest.mock.patch.dict(sys.modules, {"gateway": types.SimpleNamespace(platform_registry=fake_reg), "gateway.platform_registry": fake_reg}):
                facts_after = runtime_facts(adapter)
            self.assertEqual(facts_after["kept_unverified"], 1)    # only fresh_kept
            self.assertEqual(facts_after["pending_delivery"], 2)   # open_kept + rejected
            self.assertEqual(facts_after["pending_seal"], 1)       # seal_pend

    def test_en_detailed_agentloop_keeps_earlier_failures_ttft_and_cleans_boilerplate_outcomes(self):
        from moonawn_feishu.render import activity_rows, render

        phase = Phase(Identity(Route("a", "a", "default", "c"), "t-en-loop"))
        phase.header = {
            "style": "starflow", "edition": "veil", "header_mode": "studio", "locale": "en",
            "identity_label": "月芒", "png": "img_still",
        }
        # 10 loops: loop 2 fails, loops 3..9 succeed (last loop has 2 merged calls, only 1 timed, boilerplate outcome)
        for i in range(1, 10):
            if i == 2:
                phase.apply(Event(phase.identity, f"t{i}", i, "tool", "terminal", f"c{i}", "failed",
                                  {"iteration": i, "elapsed": 1.2, "preview": "check_port", "outcome": "permission denied"}))
            elif i == 9:
                phase.apply(Event(phase.identity, "t9a", 90, "tool", "read_file", "c9a", "done",
                                  {"iteration": 9, "elapsed": 0.4, "preview": "config.yaml", "outcome": "completed"}))
                phase.apply(Event(phase.identity, "t9b", 91, "tool", "read_file", "c9b", "done",
                                  {"iteration": 9, "preview": "config.yaml", "outcome": "success"}))
            else:
                phase.apply(Event(phase.identity, f"t{i}", i, "tool", "read_file", f"c{i}", "done",
                                  {"iteration": i, "elapsed": 0.2, "preview": f"f{i}.py", "outcome": "done"}))
        phase.body = "Final answer."
        phase.terminal = "final"
        phase.metrics = {
            "model": "gpt-6.3-astra",
            "session_tag": "ABCDEF",
            "iteration": 10,
            "elapsed_s": 24.5,
            "first_body_s": 18.2,
            "api_calls": 10,
            "tools_started": 10,
            "tools_done": 10,
            "request_context": {"input": 42000, "limit": 272000},
            "usage": {"input": 100000, "output": 1200, "cache_read": 95000},
            "timeline": [{"iteration": i, "model_elapsed": 1.1, "ended": True} for i in range(6, 11)],
        }
        rows = activity_rows(phase, phase.metrics)
        blob = json.dumps(rows, ensure_ascii=False)
        self.assertIn("TTFT 18.2s", blob)
        self.assertIn("42.0K/272.0K", blob)
        self.assertIn("Showing last 5 of 10 loops", blob)
        earlier = next((r for r in rows if r.get("element_id") == "loop_important"), None)
        self.assertIsNotNone(earlier)
        self.assertTrue(earlier["expanded"])
        earlier_blob = json.dumps(earlier, ensure_ascii=False)
        self.assertIn("#02", earlier_blob)
        self.assertIn("permission denied", earlier_blob)
        self.assertIn("1 failed", earlier_blob)
        # Boilerplate outcomes stripped and partial timing explicitly annotated
        loop9 = next((r for r in rows if r.get("element_id") == "loop_9"), None)
        self.assertIsNotNone(loop9)
        loop9_blob = json.dumps(loop9, ensure_ascii=False)
        self.assertIn("×2", loop9_blob)
        self.assertIn("1/2 timed", loop9_blob)
        self.assertNotIn("completed", loop9_blob)
        self.assertNotIn("success", loop9_blob)
        self.assertIn("Recorded 10 tool calls", blob)

        # Adversarial: missing first_body_s must NOT fabricate TTFT
        phase_no_ttft = Phase(Identity(Route("a", "a", "default", "c"), "t-en-no-ttft"))
        phase_no_ttft.header = dict(phase.header)
        phase_no_ttft.metrics = {"model": "gpt-6.3-astra", "iteration": 1}
        self.assertNotIn("TTFT", json.dumps(render(phase_no_ttft), ensure_ascii=False))

    def test_rolling_live_stage_notes_bounded_sanitized_and_naturally_replaced_on_answer_and_final(self):
        from moonawn_feishu.plugin import Dispatch, ManagedConsumer, _dispatch
        from moonawn_feishu.render import body_text, render
        from moonawn_feishu.runtime import Runtime, Scope

        async def _run():
            with tempfile.TemporaryDirectory() as folder:
                store = Store(Path(folder) / "delivery.db")
                try:
                    fake = FakeLark()
                    runtime = Runtime(Engine(store, fake), interval=0.001)

                    class _FakeAdapter:
                        @staticmethod
                        def extract_media(text):
                            return [], text

                        def __init__(self):
                            self._moonawn = runtime
                            self._moonawn_controls = None
                            self._moonawn_diagnostics = None
                            self._moonawn_scope = lambda src, sess, inb, anc: Scope(
                                Route("t", "b", "default", src.chat_id, "", ""),
                                sess,
                                inb,
                                header={
                                    "style": "starflow", "edition": "veil", "header_mode": "studio",
                                    "locale": "en", "identity_label": "月芒", "png": "still", "gif": "wait",
                                },
                            )

                    adapter = _FakeAdapter()
                    src = types.SimpleNamespace(chat_id="chat-stage", user_id="u1", chat_type="dm")
                    scope = adapter._moonawn_scope(src, "sess-1", "inb-1", "")
                    tok = _dispatch.set(Dispatch(adapter, scope, src))
                    try:
                        consumer = ManagedConsumer(adapter, "chat-stage")
                        # Emit 5 commentary notes including duplicate, secret, <think>, silent sentinel, and >160-char note
                        consumer.on_commentary("阶段1：已排查网关超时日志，定位到 3 条失败记录")
                        consumer._drain_mailbox()
                        consumer.on_commentary("NO_REPLY")
                        consumer.on_commentary("<think>internal secret</think>\n阶段2：检查配置 token=top-secret-xyz 发现阈值偏低")
                        consumer._drain_mailbox()
                        consumer.on_commentary("阶段2：检查配置 token=top-secret-xyz 发现阈值偏低")  # duplicate
                        consumer.on_commentary("阶段3：正在交叉核对最近 24 小时错误分布")
                        consumer._drain_mailbox()
                        consumer.on_commentary("阶段4：已汇总全部证据，" + "详细数据" * 60)  # pushes stage 1 out, capped at 160 chars
                        consumer._drain_mailbox()
                        consumer.update_metrics()

                        phase = consumer.session.phase
                        live_card = render(phase)
                        note_el = next((e for e in live_card["body"]["elements"] if e.get("element_id") == "live_note"), None)
                        self.assertIsNotNone(note_el)
                        content = note_el["content"]
                        # Rolling window keeps ONLY the latest 3 stages (2, 3, 4); stage 1 dropped
                        self.assertNotIn("阶段1", content)
                        self.assertIn("01  阶段2", content)
                        self.assertIn("02  阶段3", content)
                        self.assertIn("**●** 阶段4", content)
                        self.assertNotIn("top-secret-xyz", content)
                        self.assertNotIn("internal secret", content)
                        self.assertNotIn("NO_REPLY", content)
                        self.assertLessEqual(len(content), 600)
                        self.assertEqual(body_text(live_card), "")

                        # Waiting for confirmation hides live_note cleanly
                        phase.clarify_prompt = "Proceed?"
                        waiting_card = render(phase)
                        self.assertIsNone(next((e for e in waiting_card["body"]["elements"] if e.get("element_id") == "live_note"), None))
                        phase.clarify_prompt = ""

                        # Once real answer deltas arrive, live_note is naturally replaced and progress history clears
                        consumer.on_delta("最终排查结论已经生成。")
                        consumer._drain_mailbox()
                        consumer.update_metrics()
                        streaming_card = render(phase)
                        self.assertIsNone(next((e for e in streaming_card["body"]["elements"] if e.get("element_id") == "live_note"), None))
                        self.assertEqual(body_text(streaming_card), "最终排查结论已经生成。")
                        self.assertNotIn("progress_log", phase.metrics)

                        # Even if late commentary arrives before finalize, final settled card & Agentloop have ZERO stage notes
                        consumer.on_commentary("尾声提示")
                        consumer._drain_mailbox()
                        consumer.update_metrics()
                        fake_run = types.SimpleNamespace(_strip_response_attachments_for_direct_send=lambda text, _adapter: text)
                        fake_gw = types.SimpleNamespace(run=fake_run)
                        with unittest.mock.patch.dict(sys.modules, {"gateway": fake_gw, "gateway.run": fake_run}):
                            await consumer.finalize_from_host("完整终稿，干净无残留。")
                        final_card = render(phase)
                        final_blob = json.dumps(final_card, ensure_ascii=False)
                        self.assertIsNone(next((e for e in final_card["body"]["elements"] if e.get("element_id") == "live_note"), None))
                        self.assertEqual(body_text(final_card), "完整终稿，干净无残留。")
                        self.assertNotIn("尾声提示", final_blob)
                        self.assertNotIn("阶段2", final_blob)
                        self.assertNotIn("progress_log", phase.metrics)
                    finally:
                        _dispatch.reset(tok)
                finally:
                    store.close()

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
