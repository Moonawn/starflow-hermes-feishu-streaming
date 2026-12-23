"""Tests for multi-card split continuation, readback preservation, and restart recovery."""
from __future__ import annotations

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

from moonawn_feishu.engine import Engine
from moonawn_feishu.fake_lark import FakeLark
from moonawn_feishu.feishu_transport import FeishuTransport, HTTPResult
from moonawn_feishu.model import Conflict, Event, Identity, Phase, Route
from moonawn_feishu.plugin import Dispatch, ManagedConsumer, _dispatch, adapter_class
from moonawn_feishu.render import (CARD_BYTES, CardBudgetExceeded, ReadbackVerdict, body_text,
                                   card_chunks, feishu_markdown_projection, render,
                                   verify_feishu_card_readback)
from moonawn_feishu.runtime import Runtime
from moonawn_feishu.store import Store
from moonawn_feishu.transport import RateLimited, Ref, Unavailable, UnknownOutcome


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

if __name__ == "__main__":
    unittest.main()
