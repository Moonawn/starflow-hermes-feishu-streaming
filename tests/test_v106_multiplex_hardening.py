"""Tests for Hermes 1.0+ Multiplex registration, WAL/store compaction hygiene,
and mid-turn disconnect resilience.
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from moonawn_feishu.diagnostics import Diagnostics
from moonawn_feishu.model import Identity, Phase, Route
from moonawn_feishu.plugin import adapter_class
from moonawn_feishu.store import Store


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

if __name__ == "__main__":
    unittest.main()
