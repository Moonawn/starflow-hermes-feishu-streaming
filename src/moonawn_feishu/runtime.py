"""Host-independent lifecycle, bounded token mailbox and recovery service."""
from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from dataclasses import dataclass, field, replace
import threading
import time

from .engine import Coalescer, Engine
from .model import Conflict, Event, Identity, Route, digest


logger = logging.getLogger(__name__)


class CapacityExceeded(RuntimeError):
    pass


@dataclass(frozen=True)
class Scope:
    route: Route
    session_key: str
    inbound_message_id: str
    header: dict | None = field(default=None, compare=False)

    def __post_init__(self):
        if not self.session_key or not self.inbound_message_id:
            raise ValueError("raw inbound ID and session key are required")

    @property
    def turn(self):
        return digest(self.session_key + "\0" + self.inbound_message_id)


class Mailbox:
    """Cumulative deltas are coalesced, never discarded from a bounded queue.

    Finish/control signals have reserved slots. Overflow stops previews only;
    the authoritative final still enters through the host's completion path.
    """
    def __init__(self, max_chars=500_000, max_tools=128):
        self.lock = threading.Lock()
        self.text = ""
        self.dirty = False
        self.done = False
        self.final_candidate = None
        self.overflow = False
        self.tools = OrderedDict()
        self._reported_running = OrderedDict()
        self.max_chars, self.max_tools = max_chars, max_tools
        self.deltas = self.coalesced = 0
        self.progress = None
        self._progress_events = []
        self._lead_deadline = None

    @staticmethod
    def _public_note(text):
        from .render import public_snapshot
        from .tool_display import safe_detail
        # Remove private blocks *before* flattening lines or truncating a note.
        visible = public_snapshot(text).strip()
        if not visible or any(marker.startswith(visible) for marker in ("NO_REPLY", "[SILENT]", "(empty)")):
            return ""
        return safe_detail(visible, 180)

    def _record_progress(self, note):
        self.progress = note
        if note:
            if not self._progress_events or self._progress_events[-1] != note:
                self._progress_events = (self._progress_events + [note])[-3:]
        else:
            self._progress_events.clear()

    def delta(self, text, *, interim=False):
        with self.lock:
            if self.done:
                return
            if text is None:
                # Hermes 1.0+ explicitly ends a streamed public preamble via
                # on_segment_break. Keep a bounded note even if already polled.
                # A generic delta(None) is only a reset.
                note = self._public_note(self.text) if interim and self.text and not self.overflow else ""
                self._record_progress(note)
                self.text = ""
                self._lead_deadline = None
                return
            self.deltas += 1
            self.coalesced += int(self.dirty)
            if self.overflow or len(self.text) + len(text) > self.max_chars:
                self.overflow = True
                return
            self.text += text
            self.dirty = True
            if text:
                # An explicit clear preserves producer order within a batch.
                # Later commentary may replace it before the atomic drain.
                self._record_progress("")

    def commentary(self, text):
        with self.lock:
            if not self.done and (note := self._public_note(text)):
                # Public assistant commentary is progress, not answer text.
                # Keep bounded rolling stage notes; do not collect private reasoning.
                self._record_progress(note)

    def tool(self, tool_id, label, state, data=None):
        with self.lock:
            # finish() closes text observation, not the authoritative turn.
            # Tool completion can arrive before queued final delivery drains
            # this bounded mailbox; the Phase rejects events after commit.
            _, previous_state, previous = self.tools.get(tool_id, (None, None, {}))
            if state == "running" and previous_state in {"done", "failed"}:
                return  # a delayed start cannot undo a recorded completion
            self.tools[tool_id] = (label, state, {**previous, **(data or {})})
            if len(self.tools) > self.max_tools:
                # Keep failures and callbacks that settle a running entry
                # already passed downstream before dropping ordinary details.
                lowest = 4
                for key, (_, candidate, _) in self.tools.items():
                    priority = (3 if candidate == "failed" else 1 if candidate == "running"
                                else 2 if key in self._reported_running else 0)
                    if priority < lowest:
                        drop, lowest = key, priority
                    if lowest == 0:
                        break
                del self.tools[drop]

    def finish(self, final_text=None):
        with self.lock:
            if not self.done:
                self.done, self.final_candidate = True, final_text

    def drain(self, *, include_progress=False, include_progress_log=False, group_lead=False):
        with self.lock:
            # A burst can start with just "**" or "**周六". Give only the
            # first emphasis span a short chance to close. The normal 25ms
            # consumer poll releases it even without another token. Tools,
            # finalization and plain text never wait behind the lead.
            hold = False
            if group_lead and self.dirty and not self.done and 0 < len(self.text) <= 122:
                if (self.text == "*" or self.text.startswith("**") and "**" not in self.text[2:]) and "\n" not in self.text:
                    now = time.monotonic()
                    if self._lead_deadline is None:
                        self._lead_deadline = now + .10
                    hold = now < self._lead_deadline
            snapshot = self.text if self.dirty and not hold else None
            tools = list(self.tools.items())
            for tool_id, (_, state, _) in tools:
                if state == "running":
                    self._reported_running[tool_id] = None
                    self._reported_running.move_to_end(tool_id)
                    if len(self._reported_running) > self.max_tools:
                        self._reported_running.popitem(last=False)
                else:
                    self._reported_running.pop(tool_id, None)
            self.dirty = hold
            self.tools.clear()
            if include_progress:
                progress, self.progress = self.progress, None
                if include_progress_log:
                    events = list(self._progress_events)
                    self._progress_events.clear()
                    return snapshot, tools, self.done, progress, events
                return snapshot, tools, self.done, progress
            return snapshot, tools, self.done


class ReplySession:
    def __init__(self, runtime, identity):
        self.runtime, self.identity = runtime, identity
        self.queue = Coalescer(lambda: runtime.engine.sync(identity.key), interval=runtime.interval)

    @property
    def phase(self):
        return self.runtime.engine.phases[self.identity.key]

    def emit(self, kind, text="", **kwargs):
        current = self.phase
        seq = current.seq + 1
        first_public = kind == "snapshot" and current.native_flow and current.typing and not current.body.strip()
        first_tool = (current.scene_flow and kind == "tool" and kwargs.get("tool_state") == "running"
                      and not current.create_attempted and not current.tool_count and not current.body)
        phase = self.runtime.engine.accept(Event(self.identity, f"{kind}:{seq}", seq, kind, text, **kwargs))
        self.queue.schedule(terminal=bool(phase.terminal),
                            immediate=first_tool or (first_public and bool(phase.body.strip())))
        return phase

    async def commit(self, text, *, failed=False):
        if self.phase.terminal:
            if digest(text) != self.phase.content_hash:
                raise Conflict("frozen reply differs; an explicit continuation is required")
            await self.runtime.engine.sync(self.identity.key)
        else:
            self.emit("error" if failed else "final", text)
            await self.queue.drain()
        return self.runtime.engine.terminal_confirmed(self.identity, text)

    async def cancel(self):
        if not self.phase.terminal:
            self.emit("cancel")
            if not self.phase.body and not self.phase.create_attempted:
                self.phase.delivery = "withdrawn"
                self.phase.diagnostic = "cancelled_before_visible_content"
                self.runtime.engine.store.save(self.phase)
        await self.queue.drain()


class Runtime:
    def __init__(self, engine: Engine, *, interval=.25, max_active=256, recovery_interval=1.0):
        self.engine, self.interval, self.max_active = engine, interval, max_active
        self.recovery_interval = recovery_interval
        self.sessions = {}
        self._worker = None
        self._stop = asyncio.Event()
        self._attempts, self._next_attempt = {}, {}
        self.recovered = 0
        self._last_compact = self.engine.clock()
        self._begin_lock = threading.RLock()

    def begin(self, scope: Scope, *, continuation=False):
        with self._begin_lock:
            return self._begin(scope, continuation=continuation)

    def _begin(self, scope: Scope, *, continuation=False):
        candidates = [p for p in self.engine.phases.values() if p.identity.turn == scope.turn
                      and (p.identity.route.tenant, p.identity.route.bot, p.identity.route.profile, p.identity.route.chat)
                      == (scope.route.tenant, scope.route.bot, scope.route.profile, scope.route.chat)]
        if candidates and any(p.identity.route != scope.route for p in candidates):
            raise Conflict("canonical route changed within the same inbound turn")
        if candidates:
            latest = max(candidates, key=lambda p: p.identity.phase)
            identity = latest.identity
            if continuation:
                if latest.terminal != "final":
                    raise Conflict("continuation requires a completed main reply")
                identity = replace(identity, phase=identity.phase + 1)
        else:
            if continuation:
                raise Conflict("continuation has no original turn")
            identity = Identity(scope.route, scope.turn)
        if identity.key not in self.engine.phases:
            active = sum(not p.terminal for p in self.engine.phases.values())
            if active >= self.max_active:
                raise CapacityExceeded("stream capacity reached; keep native delivery")
            header = latest.header if continuation else scope.header
            self.engine.accept(Event(identity, "begin:0", 0, "begin", data={"header": header} if header else {}))
        session = self.sessions.get(identity.key)
        if session is None:
            session = self.sessions[identity.key] = ReplySession(self, identity)
        return session

    def start(self):
        if self._worker is None:
            for phase in self.engine.phases.values():
                if not phase.terminal:
                    if phase.metrics:
                        phase.metrics["eta"] = {"state": "finished"}
                    phase.apply(Event(phase.identity, "restart-stop", phase.seq + 1, "cancel"))
                    phase.diagnostic = "previous_process_interrupted"
                    if not phase.create_attempted:
                        phase.delivery = "withdrawn"
                    self.engine.store.save(phase)
            self._stop.clear()
            self._worker = asyncio.create_task(self._recover_loop())

    async def recover_once(self):
        topics = {}
        for phase in list(self.engine.phases.values()):
            if (not phase.terminal or phase.archived or phase.delivery == "withdrawn"
                    or phase.delivery == "attention" and not phase.needs_attention_close
                    or phase.delivery == "confirmed" and phase.seal == "closed"):
                continue
            # Anchors identify individual messages; recovery lanes follow the
            # destination topic so two long replies cannot interleave their parts.
            topic = replace(phase.identity.route, anchor="")
            topics.setdefault(topic, []).append(phase)

        pending = iter(topics.values())

        async def worker():
            for phases in pending:
                for phase in phases:
                    due = max(phase.retry_after, self._next_attempt.get(phase.identity.key, 0))
                    if self.engine.clock() >= due:
                        try:
                            await self._recover_phase(phase)
                        except Exception as exc:
                            # A malformed phase must not stop recovery for other
                            # topics. Exceptions can contain message bodies.
                            logger.warning("Isolated recovery failure type=%s", type(exc).__name__)
                            self._next_attempt[phase.identity.key] = self.engine.clock() + 30
                    # A backoff is still an outstanding delivery. Keep later
                    # replies in this lane behind it, including between sweeps.
                    if phase.delivery in {"pending", "unknown"}:
                        break

        await asyncio.gather(*(worker() for _ in range(min(4, len(topics)))))

    async def _recover_phase(self, phase):
        key = phase.identity.key
        # All phases still use the same per-phase writer lock.
        try:
            await self.engine.sync(key)
        except Conflict:
            if phase.delivery != "attention":
                phase.delivery, phase.diagnostic = "attention", "identity_conflict"
            self.engine.store.save(phase)
        if phase.delivery in {"attention", "withdrawn"}:
            self._attempts.pop(key, None)
            self._next_attempt.pop(key, None)
            return
        if (self.engine.clock() < phase.retry_after
                or phase.diagnostic == "waiting_for_previous_delivery" and phase.delivery == "pending"):
            return
        attempts = self._attempts.get(key, 0) + 1
        self._attempts[key] = attempts
        self._next_attempt[key] = self.engine.clock() + min(30, 2 ** min(attempts, 5))
        if phase.delivery == "confirmed" and phase.seal == "closed":
            self.recovered += 1
            self._attempts.pop(key, None)
            self._next_attempt.pop(key, None)
        elif attempts >= 12 and phase.delivery != "confirmed":
            phase.delivery, phase.diagnostic = "attention", "recovery_requires_receipt"
            self.engine.store.save(phase)

    async def _recover_loop(self):
        while not self._stop.is_set():
            await self.recover_once()
            now = self.engine.clock()
            if now - self._last_compact >= 86400:
                self._last_compact = now
                try:
                    self.compact()
                except Exception as exc:
                    logger.warning("Periodic store compaction failed type=%s", type(exc).__name__)
            try:
                await asyncio.wait_for(self._stop.wait(), self.recovery_interval)
            except asyncio.TimeoutError:
                pass

    async def close(self):
        self._stop.set()
        if self._worker:
            await self._worker
            self._worker = None
        for session in self.sessions.values():
            await session.queue.drain()

    def compact(self, retention_days=7):
        count = self.engine.store.compact(before=self.engine.clock() - retention_days * 86400)
        # Refresh archived content in memory, retain exact hash tombstones.
        for phase in self.engine.store.all():
            if phase.archived:
                self.engine.phases[phase.identity.key] = phase
                self.sessions.pop(phase.identity.key, None)
                self.engine._locks.pop(phase.identity.key, None)
        return count
