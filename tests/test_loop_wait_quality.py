import json
from pathlib import Path
import tempfile
import unittest

from moonawn_feishu.engine import Engine
from moonawn_feishu.fake_lark import FakeLark
from moonawn_feishu.model import Event, Identity, Phase, Route
from moonawn_feishu.render import activity_rows, render, tool_rows
from moonawn_feishu.runtime import Mailbox
from moonawn_feishu.store import Store


class LoopWaitQualityTests(unittest.TestCase):
    def phase(self):
        return Phase(Identity(Route("tenant", "bot", "profile", "chat"), "turn"))

    def test_old_failures_stay_visible_ahead_of_slow_successes(self):
        phase = self.phase()
        for iteration in range(1, 13):
            state = "failed" if iteration == 5 else "done"
            phase.apply(Event(phase.identity, str(iteration), iteration, "tool",
                              "terminal", str(iteration), state,
                              {"iteration": iteration, "elapsed": 12,
                               "outcome": "权限不足" if state == "failed" else ""}))
        phase.metrics = {"iteration": 12, "timeline": [{"iteration": i} for i in range(8, 13)]}
        rows = activity_rows(Phase.decode(phase.encode()), phase.metrics)
        older = next(row for row in rows if row.get("element_id") == "loop_important")
        content = json.dumps(older, ensure_ascii=False)
        self.assertIn("权限不足", content)
        self.assertIn("第 05 轮", content)
        self.assertIn("1 失败", content)

    def test_publicly_equal_successes_group_without_crossing_a_failure(self):
        first = {"label": "read_file", "preview": "公示资料", "action": "Reading",
                 "outcome": "已完成", "state": "done", "elapsed": 1}
        second = {**first, "action": "Running", "outcome": "success"}
        failure = {**first, "state": "failed", "outcome": "权限不足"}
        rows = tool_rows([first, second, failure, first], False)
        self.assertEqual(len(rows), 3)
        self.assertIn("×2", rows[0]["content"])
        self.assertIn("累计 2.0s", rows[0]["content"])
        self.assertIn("权限不足", rows[1]["content"])
        self.assertNotIn("×", rows[2]["content"])

    def test_mailbox_burst_keeps_failure_and_a_reported_running_call_resolution(self):
        mailbox = Mailbox(max_tools=5)
        mailbox.tool("already-visible", "terminal", "running")
        mailbox.drain()
        mailbox.tool("already-visible", "terminal", "done", {"elapsed": 14})
        mailbox.tool("failed", "terminal", "failed", {"outcome": "权限不足"})
        mailbox.tool("ongoing", "terminal", "running")
        for i in range(100):
            mailbox.tool(str(i), "terminal", "done")
        _, tools, _ = mailbox.drain()
        facts = dict(tools)
        self.assertEqual(len(facts), 5)
        self.assertEqual(facts["failed"][1:], ("failed", {"outcome": "权限不足"}))
        self.assertEqual(facts["already-visible"][1:], ("done", {"elapsed": 14}))
        self.assertEqual(facts["ongoing"][1], "running")
        self.assertEqual(list(facts)[-2:], ["98", "99"])

    def test_late_start_does_not_reopen_failed_call(self):
        phase = self.phase()
        mailbox = Mailbox()
        mailbox.tool("call", "terminal", "failed", {"outcome": "权限不足"})
        mailbox.tool("call", "terminal", "running")
        _, tools, _ = mailbox.drain()
        for call, (label, state, data) in tools:
            phase.apply(Event(phase.identity, "first", 1, "tool", label, call, state, data))
        phase.apply(Event(phase.identity, "late", 2, "tool", "terminal", "call", "running"))
        self.assertEqual(phase.tools["call"]["state"], "failed")
        self.assertEqual(phase.tools["call"]["outcome"], "权限不足")
        self.assertEqual(phase.tool_count, 1)

    def test_waiting_selection_is_consistent_and_generation_resumes(self):
        phase = self.phase()
        phase.clarify_prompt = "选哪份资料？"
        phase.metrics = {"iteration": 1, "waiting": True, "eta": {"state": "waiting"},
                         "timeline": [{"iteration": 1, "model_active": True}]}
        card = json.dumps(render(phase, galaxy_key="moving", masthead_key="still"), ensure_ascii=False)
        for value in ("待选择", "等待选择 · 暂停估时", "still"):
            self.assertIn(value, card)
        for value in ("生成中", "等待确认", "moving", "答复完成"):
            self.assertNotIn(value, card)
        phase.clarify_prompt = ""
        phase.metrics.update(waiting=False, eta={"state": "cold"})
        resumed = json.dumps(render(phase, galaxy_key="moving", masthead_key="still"), ensure_ascii=False)
        self.assertIn("生成中", resumed)
        self.assertIn("moving", resumed)

    def test_fallback_preview_describes_segmented_reply_without_final_success(self):
        phase = self.phase()
        phase.body = "完整答复已改为下方文本呈现。"
        phase.mode, phase.terminal = "text", "final"
        phase.metrics = {"iteration": 1}
        card = json.dumps(render(phase, galaxy_key="moving", masthead_key="still"), ensure_ascii=False)
        self.assertIn("分段答复", card)
        self.assertIn("still", card)
        self.assertNotIn("答复完成", card)
        self.assertNotIn("✓", card)
        self.assertNotIn("moving", card)


class SegmentedPreviewTests(unittest.IsolatedAsyncioTestCase):
    async def test_first_segment_rejected_preserves_original_preview(self):
        with tempfile.TemporaryDirectory() as folder:
            store = Store(Path(folder) / "test.db")
            self.addCleanup(store.close)
            transport = FakeLark()
            engine = Engine(store, transport, galaxy_key="moving", masthead_key="still")
            identity = Identity(Route("tenant", "bot", "profile", "chat"), "turn")
            engine.accept(Event(identity, "begin", 0, "begin"))
            phase = engine.accept(Event(identity, "draft", 1, "snapshot", "开始整理资料。"))
            engine.accept(Event(identity, "facts", 2, "metrics", data={"iteration": 1}))
            await engine.sync(identity.key)
            original = json.dumps(transport.cards[phase.card_id]["card"], ensure_ascii=False)
            engine.accept(Event(identity, "final", 3, "final", "完整内容" * 10000))
            transport.fail_next("send_text", "reject")
            await engine.sync(identity.key)
            card = transport.cards[phase.card_id]["card"]
            content = json.dumps(card, ensure_ascii=False)
            self.assertEqual(content, original)
            self.assertIn("开始整理资料。", content)
            self.assertEqual((phase.mode, phase.preview_retired, phase.delivery), ("text", False, "attention"))
            self.assertFalse(transport.messages)
            self.assertEqual(transport.counts["update"], 0)
