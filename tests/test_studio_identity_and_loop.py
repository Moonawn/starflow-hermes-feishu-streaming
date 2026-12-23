"""Tests for Studio headers, profile/role identity, group @ attribution,
Thinking early reveal, English Agentloop details, and rolling live stage notes.
"""
from __future__ import annotations

import asyncio
from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from moonawn_feishu.engine import Engine
from moonawn_feishu.fake_lark import FakeLark
from moonawn_feishu.identity_profile import resolve_profile_identity, resolve_profile_name, resolve_recipient_identity
from moonawn_feishu.model import Event, Identity, Phase, Route
from moonawn_feishu.plugin import Dispatch, ManagedConsumer, _dispatch, adapter_class
from moonawn_feishu.render import body_text, feishu_card_content_equivalent, render
from moonawn_feishu.runtime import Runtime
from moonawn_feishu.store import Store
from moonawn_feishu.telemetry import TurnTelemetry
from moonawn_feishu.tool_display import native_action, native_preview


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

class StudioDisplayAndStageNotesTests(unittest.TestCase):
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
