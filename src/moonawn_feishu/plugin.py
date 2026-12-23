"""Opt-in Hermes platform plugin. Imports/registration alone never send messages.

The compatibility hooks only act on this plugin's adapter/consumer instances.
Native inbound admission, media, approvals and busy-input policy remain host-owned.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import wraps
import inspect
import logging
from pathlib import Path
import re
import sqlite3
import sys
import time

from .engine import Engine
from .feishu_transport import FeishuTransport, LarkSDKWire
from .identity_profile import resolve_profile_identity, resolve_profile_name, resolve_recipient_identity
from .model import Conflict, Route, digest
from .runtime import CapacityExceeded, Mailbox, Runtime, Scope
from .store import Store
from .telemetry import DurationHistory, TurnTelemetry
from .tool_display import native_preview, native_outcome, native_action, clean_tool_data
from .diagnostics import measure
from .trace import trace_scope
from .reactions import ProcessingReactions

_dispatch = ContextVar("moonawn_feishu_dispatch", default=None)
_clarify_call = ContextVar("moonawn_feishu_clarify_call", default=None)
_clarify_send = ContextVar("moonawn_feishu_clarify_send", default=None)
_progress_notice = ContextVar("moonawn_feishu_progress_notice", default=None)
logger = logging.getLogger(__name__)


def _owns_delivery(reply):
    phase = getattr(reply, "phase", None)
    return bool(phase and (phase.card_id or phase.message_id or phase.create_attempted
                           or phase.parts or phase.terminal or phase.delivery != "pending"))


@dataclass
class Dispatch:
    adapter: object
    scope: Scope
    session: object = None
    consumers: int = 0
    consumer: object = None
    native_only: bool = False
    source: object = None


_SYNTHETIC_HEX_ID = re.compile(r"^[0-9a-f]{32}$")


def _is_synthetic_reply_id(value) -> bool:
    """Detect synthetic 32-hex IDs (e.g. tui_gateway injects) that Feishu rejects with 99992354."""
    return isinstance(value, str) and bool(_SYNTHETIC_HEX_ID.fullmatch(value))


def apply_feishu_send_time(event):
    """Use the original Feishu send instant even when admission crosses midnight."""
    envelope = getattr(getattr(event, "raw_message", None), "event", None)
    message = getattr(envelope, "message", None)
    mid = getattr(event, "message_id", None)
    if not mid or getattr(message, "message_id", None) != mid:
        return
    stamp = str(getattr(message, "create_time", ""))
    if len(stamp) == 13 and stamp.isascii() and stamp.isdecimal():
        event.timestamp = datetime.fromtimestamp(int(stamp) / 1000, timezone.utc)


def check_signature(function, required):
    params = inspect.signature(function).parameters
    missing = set(required) - set(params)
    if missing:
        raise RuntimeError("unsupported Hermes contract: " + function.__name__ + ": " + ", ".join(sorted(missing)))


def install_progress_hook(turn_class):
    """Identify only the native long-running producer, never classify message text."""
    original = turn_class._run_agent_notify_long_running
    check_signature(original, {'disp', 'turn_ctx', '_executor_task_holder'})

    @wraps(original)
    async def notify(self, disp, turn_ctx, _executor_task_holder):
        dispatch = _dispatch.get()
        adapter = self._delivery_adapter_for(turn_ctx.source)
        if (not dispatch or dispatch.adapter is not adapter or dispatch.native_only
                or dispatch.scope.session_key != turn_ctx.session_key
                or dispatch.scope.route.chat != str(turn_ctx.source.chat_id)):
            return await original(self, disp, turn_ctx, _executor_task_holder)
        notice = {'dispatch': dispatch, 'scope': dispatch.scope, 'context': turn_ctx, 'ids': set()}
        token = _progress_notice.set(notice)
        try:
            return await original(self, disp, turn_ctx, _executor_task_holder)
        finally:
            _progress_notice.reset(token)
            # A heartbeat that fell back to native sending closes in the
            # background when this producer exits; never delete any message.
            adapter._moonawn_finish_progress(notice)

    turn_class._run_agent_notify_long_running = notify
    def undo():
        if turn_class._run_agent_notify_long_running is notify:
            turn_class._run_agent_notify_long_running = original
    return undo


def clean_final(adapter, text):
    # Same attachment extraction as the queued native delivery path. File bytes
    # and approval buttons are still delivered by the native adapter.
    from gateway.run import _strip_response_attachments_for_direct_send
    return _strip_response_attachments_for_direct_send(text, adapter)


def _redundant_install_notice(adapter, notice):
    """Only the stock catalog hint when this very adapter owns Feishu.

    An isolation, permission or load failure can add a second sentence. Never
    swallow those, or filter ordinary messages by keywords. The host retains
    its startup log and owns all notice files and acknowledgement state.
    """
    if not (getattr(adapter, "_moonawn_official_dependency", False)
            and getattr(adapter, "_moonawn", None) is not None
            and getattr(notice, "level", None) == "warn" and getattr(notice, "kind", None) == "sticky"
            and re.fullmatch(r"startup-warning\.[0-9a-f]{8}", str(getattr(notice, "key", "")))):
        return False
    message = str(getattr(notice, "text", ""))
    if not re.fullmatch(
            r"⚠ Feishu / Lark moved out of core and its 'feishu' plugin is not installed, so it is off\. "
            r"security\.allow_lazy_installs is off, so Hermes did not fetch it: run "
            r"\x60hermes(?: -p [\w.-]+)? plugins install feishu\x60\.", message):
        return False
    try:
        from gateway.platform_registry import platform_registry
        return getattr(platform_registry.get("feishu"), "adapter_factory", None) is type(adapter)
    except Exception:
        return False


def _group_internal_ops_notice(source, notice) -> bool:
    """Suppress internal Hermes plugin/CLI admin notices inside group chats."""
    chat_type = str(getattr(source, "chat_type", "") or "").strip().lower()
    if chat_type not in {"group", "channel", "thread"}:
        return False
    key = str(getattr(notice, "key", "") or "")
    text = str(getattr(notice, "text", "") or "")
    if key.startswith(("startup-warning.", "plugin-auto-apply", "plugins-auto-update")):
        return True
    if ("Plugins updated automatically:" in text
            or "hermes plugins auto-update" in text
            or "hermes plugins update " in text):
        return True
    return False


class ManagedConsumer:
    def __init__(self, adapter, chat_id, config=None, metadata=None, on_new_message=None,
                 on_before_finalize=None, initial_reply_to_id=None, run_still_current=None):
        dispatch = _dispatch.get()
        if dispatch is None or dispatch.adapter is not adapter or dispatch.scope.route.chat != chat_id:
            raise Conflict("stream consumer has no explicit inbound scope")
        self.adapter, self.chat_id, self.cfg, self.metadata = adapter, chat_id, config, metadata
        continuation = bool(dispatch.consumers and dispatch.session and dispatch.session.phase.terminal == "final")
        self.session = adapter._moonawn.begin(dispatch.scope, continuation=continuation)
        self._interim_notes = self.session.phase.scene_flow
        dispatch.session = self.session
        dispatch.consumers += 1
        dispatch.consumer = self
        self.scope = dispatch.scope
        self.source = dispatch.source
        self._question_ticket = None
        self.mailbox = Mailbox()
        self.stream_deltas_enabled = True
        self._turn_split_delivery = False
        self._run_still_current = run_still_current or (lambda: True)
        self._before = on_before_finalize
        self._new_message = on_new_message
        self._notified = False
        self._before_notified = False
        self._loop = None
        self._tool_index = 0
        route = self.scope.route
        owner = str(getattr(dispatch.source, "user_id", ""))
        namespace = "\0".join((route.tenant, route.profile, route.chat, owner))
        self.telemetry = TurnTelemetry(DurationHistory(adapter._moonawn.engine.store, namespace), self.scope.turn)
        self._metric_at = 0.0
        self._metrics_clock = time.monotonic
        self._metric_activity_at = self._metrics_clock()
        self._metric_state = self._metric_usage = None
        self._progress = ""
        self._progress_history = []
        self._callback_restore = []
        self._tool_started = {}
        self.host_failed = False
        diagnostics = getattr(adapter, '_moonawn_diagnostics', None)
        self.trace = None
        if diagnostics:
            diagnostics.consumers += 1
            self.trace = diagnostics.traces.begin(self.scope.inbound_message_id)
            diagnostics.traces.associate(self.session.identity.key, self.trace)
            self.trace.mark('consumer_start')
        controls = getattr(adapter, "_moonawn_controls", None)
        if controls and dispatch.source:
            self.session.phase.typing = controls.typing(dispatch.source)
            self.session.phase.activity_motion = controls.motion(dispatch.source)

    def observe_agent(self, agent):
        # A turn owns exactly one native agent. Delegated/repeated wiring must
        # not insert another observer into this turn's card or restore stack.
        if self.telemetry.agent is not None:
            return
        self.telemetry.attach(agent)
        native_notice = getattr(agent, "notice_callback", None)
        if callable(native_notice):
            @wraps(native_notice)
            def notify(notice):
                if getattr(self.adapter, "_moonawn_official_dependency", False) and _redundant_install_notice(self.adapter, notice):
                    logging.getLogger(__name__).info("Feishu catalog notice routed to startup log: active adapter owns Feishu")
                    return
                if _group_internal_ops_notice(self.source, notice):
                    logging.getLogger(__name__).info("Suppressed internal Hermes admin notice in group chat")
                    return
                return native_notice(notice)
            agent.notice_callback = notify
            self._callback_restore.append((agent, "notice_callback", native_notice, notify))
        native_clarify = getattr(agent, "clarify_callback", None)
        if callable(native_clarify):
            @wraps(native_clarify)
            def clarify(*args, **kwargs):
                # Hermes owns the wait, reply interpretation, expiry and /stop.
                # Only its own prompt send may write this consumer's card.
                ticket = object()
                token = _clarify_call.set((self, ticket))
                try:
                    return native_clarify(*args, **kwargs)
                finally:
                    _clarify_call.reset(token)
                    if self._loop and not self._loop.is_closed():
                        self._loop.call_soon_threadsafe(self.clear_question, ticket)
            agent.clarify_callback = clarify
            self._callback_restore.append((agent, "clarify_callback", native_clarify, clarify))
        def chain(name, observer):
            original = getattr(agent, name, None)
            def callback(*args, **kwargs):
                # Observe in finally: native approvals/hooks retain their return
                # value and exceptions; telemetry never changes tool arguments.
                try:
                    return original(*args, **kwargs) if original else None
                finally:
                    observer(*args, **kwargs)
            setattr(agent, name, callback)
            self._callback_restore.append((agent, name, original, callback))
        def step(*args, **kwargs):
            if self.trace:
                self.trace.mark('first_model_event')
            self.telemetry.step(*args, **kwargs)
        chain("step_callback", step)
        def started(call_id, tool_name, args):
            if self.trace:
                self.trace.mark('first_tool')
            self.telemetry.tool(call_id, name=tool_name)
            with self.telemetry.lock:
                if len(self._tool_started) < 4096:
                    self._tool_started.setdefault(call_id, (time.monotonic(), self.telemetry.iteration))
                iteration = self._tool_started.get(call_id, (None, self.telemetry.iteration))[1]
            self.on_tool_event(call_id, tool_name, data={"preview": native_preview(tool_name, args),
                                                       "action": native_action(tool_name), "iteration": iteration})
        def completed(call_id, tool_name, args, result):
            self.telemetry.tool(call_id, done=True, name=tool_name)
            failed, outcome = native_outcome(tool_name, result)
            with self.telemetry.lock:
                start = self._tool_started.pop(call_id, None)
            data = {"preview": native_preview(tool_name, args), "outcome": outcome, "action": native_action(tool_name)}
            if start:
                data.update(elapsed=max(0, time.monotonic() - start[0]), iteration=start[1])
            self.on_tool_event(call_id, tool_name, finished=True, ok=not failed, data=data)
        chain("tool_start_callback", started)
        chain("tool_complete_callback", completed)

    def restore_callbacks(self):
        for agent, name, original, wrapper in self._callback_restore:
            if getattr(agent, name, None) is wrapper:
                setattr(agent, name, original)
        self._callback_restore.clear()

    def _runtime_closed(self) -> bool:
        if getattr(self.adapter, "_moonawn", None) is None:
            return True
        store = getattr(getattr(getattr(self.session, "runtime", None), "engine", None), "store", None)
        return bool(getattr(store, "closed", False))

    def update_metrics(self, *, terminal=False, success=False):
        if self.session.phase.terminal or self._runtime_closed():
            return
        phase = self.session.phase
        now = self._metrics_clock()
        if not (phase.body or phase.tools or self._progress or phase.create_attempted
                or phase.clarify_prompt or self.telemetry.waiting or terminal and success):
            delay = phase.header.get("thinking_card_delay_s")
            if terminal or not (type(delay) in (int, float) and delay > 0
                                and self.telemetry.iteration >= 1 and now - self.telemetry.started >= delay):
                return  # a silent run must not publish a statistics-only reply
        state, usage = self.telemetry.refresh_state()
        if state != self._metric_state:
            self._metric_at = 0  # loop/tool/wait changes never wait for the quiet timer
            self._metric_activity_at = now
        elif usage != self._metric_usage:
            self._metric_at = min(self._metric_at, now + 2)
            self._metric_activity_at = now
        self._metric_state, self._metric_usage = state, usage
        if terminal or now >= self._metric_at:
            quiet = now - self._metric_activity_at
            interval = 10 if quiet >= 30 else 5 if quiet >= 10 else 2
            try:
                value = self.telemetry.finish(success=success) if terminal else self.telemetry.snapshot()
            except sqlite3.ProgrammingError:
                logger.warning("Moonawn telemetry skipped: delivery store closed during adapter teardown")
                return
            waiting = phase.clarify_prompt or phase.status == "waiting" or value.get("waiting")
            self._metric_at = now + (10 if waiting else interval)
            if self._progress and not terminal:
                value["progress"] = self._progress
                if self._progress_history:
                    value["progress_log"] = list(self._progress_history)
            try:
                self.session.emit("metrics", data=value)
            except sqlite3.ProgrammingError:
                logger.warning("Moonawn metrics emit skipped: delivery store closed during adapter teardown")

    @property
    def message_id(self):
        return self.session.phase.message_id or None

    @property
    def already_sent(self):
        return bool(self.message_id)

    @property
    def final_content_delivered(self):
        p = self.session.phase
        return p.terminal == "final" and p.delivery == "confirmed"

    final_response_sent = property(lambda self: self.final_content_delivered)
    accepts_tool_progress = property(lambda self: True)

    def has_delivered_text(self, text):
        return self.session.runtime.engine.confirmed(self.session.identity, clean_final(self.adapter, text))

    has_durably_delivered_text = has_delivered_text
    delivered_final_matches = has_delivered_text

    def on_delta(self, text):
        self.mailbox.delta(text)

    def on_segment_break(self):
        self.mailbox.delta(None, interim=self._interim_notes)

    def on_commentary(self, text):
        self.mailbox.commentary(text)

    def on_tool_progress(self, line):
        # Progress strings can contain command paths/arguments; never expose
        # those to an external group. Typed tool facts may use on_tool_event.
        if self.telemetry.agent is not None:
            return  # authoritative call IDs come from native callbacks
        self._tool_index += 1
        self.mailbox.tool(f"progress:{self._tool_index}", "执行工具", "running")

    def on_tool_event(self, tool_id, label, *, finished=False, ok=True, data=None):
        if self.session.phase.terminal:
            return
        from .render import safe_tool_label
        self.mailbox.tool(str(tool_id), safe_tool_label(label), "done" if finished and ok else "failed" if finished else "running", clean_tool_data(data or {}))

    def finish(self, final_text=None):
        # This is a stream boundary. Freeze only after the host's final filters
        # and response transformations have reached adapter.send.
        self.mailbox.finish(final_text)

    def clear_question(self, ticket):
        if self._question_ticket is not ticket:
            return
        self._question_ticket = None
        if not self.session.phase.terminal:
            self.telemetry.waiting = False
            self.session.emit("clarify", "")
            self._metric_at = 0
            self.update_metrics()

    async def show_question(self, ticket, content):
        from gateway.platforms.base import SendResult
        from .render import CardBudgetExceeded
        from dataclasses import replace
        phase = self.session.phase
        if phase.terminal or phase.mode != "card" or not self._run_still_current():
            return SendResult(success=False, error="Inactive clarify card")
        try:
            self.session.runtime.engine._render(replace(phase, clarify_prompt=content))
        except CardBudgetExceeded:
            return SendResult(success=False, error="Question exceeds card capacity")
        self._question_ticket = ticket
        self.telemetry.waiting = True
        self.session.emit("clarify", content)
        self._metric_at = 0
        self.update_metrics()
        await self.session.queue.drain()
        if phase.message_id and phase.clarify_ack == digest(content) and not phase.terminal:
            return SendResult(success=True, message_id=phase.message_id)
        self.clear_question(ticket)
        return SendResult(success=False, error="Clarify prompt delivery unconfirmed",
                          raw_response={"ambiguous": phase.delivery == "unknown"})

    def request_reopen_seed(self):
        return None

    def flush_pending_sync(self, timeout=5.0):
        if self._loop is None or not self._loop.is_running():
            return False
        try:
            if asyncio.get_running_loop() is self._loop:
                return False  # cannot block the writer's own loop
        except RuntimeError:
            pass
        future = asyncio.run_coroutine_threadsafe(self._flush(), self._loop)
        try:
            future.result(timeout=timeout)
            return True
        except Exception:
            return False

    def _drain_mailbox(self):
        text, tools, done, progress, events = self.mailbox.drain(
            include_progress=True, include_progress_log=True, group_lead=self._interim_notes,
        )
        if progress is not None:
            changed = progress != self._progress
            if progress:
                for note in (events or [progress]):
                    if note and (not self._progress_history or self._progress_history[-1] != note):
                        self._progress_history = (self._progress_history + [note])[-3:]
                        changed = True
                self._progress = progress
            else:
                if self._progress or self._progress_history:
                    changed = True
                self._progress = ""
                self._progress_history.clear()
            if changed:
                self._metric_at = 0
                self._metric_activity_at = self._metrics_clock()
        if text and not self.session.phase.terminal:
            if not any(marker.startswith(text.strip()) for marker in ("NO_REPLY", "[SILENT]")):
                self._metric_activity_at = self._metrics_clock()
                self._metric_at = min(self._metric_at, self._metric_activity_at + 2)
                # The engine strips private reasoning from cumulative snapshots.
                # Only a public answer starts the visible-output clock.
                phase = self.session.emit("snapshot", text)
                if phase.body.strip():
                    self.telemetry.note_content()
                    if self.trace:
                        self.trace.mark('first_content')
        for tool_id, (label, state, data) in tools:
            self._metric_at = 0
            self._metric_activity_at = self._metrics_clock()
            self.session.emit("tool", label, tool_id=tool_id, tool_state=state, data=data)
        return done

    async def _flush(self):
        self._drain_mailbox()
        await self.session.queue.drain()

    def close_for_approval_prompt(self, placeholder=None, reason="Approval", reopen=False):
        # Native approval/card callbacks keep their ownership; no fake buttons.
        self.telemetry.waiting = True
        future = concurrent.futures.Future()
        future.set_result(True)
        return future

    async def finalize_from_host(self, text, *, failed=False):
        with trace_scope(self.trace):
            return await self._finalize_from_host(text, failed=failed)

    async def _finalize_from_host(self, text, *, failed=False):
        if self.trace:
            self.trace.mark('host_final')
        if self._runtime_closed():
            logger.warning("Moonawn finalize interrupted by delivery store closure")
            return False
        self._drain_mailbox()
        if not self._run_still_current():
            self.update_metrics(terminal=True)
            await self._cancel_observed()
            return False
        value = clean_final(self.adapter, text)
        if not value.strip() or value.strip() in {"NO_REPLY", "[SILENT]", "(empty)"}:
            self.update_metrics(terminal=True)
            await self.session.cancel()
            return False
        if self._before is not None and not self._before_notified:
            self._before_notified = True
            try:
                diagnostics = getattr(self.adapter, '_moonawn_diagnostics', None)
                with measure(diagnostics.record if diagnostics else None, 'before_finalize'):
                    result = self._before()
                    if inspect.isawaitable(result):
                        await result
            except Exception:
                pass  # typing cleanup is cosmetic, not a delivery obligation
        self.update_metrics(terminal=True, success=not failed)
        started = time.monotonic()
        if self.trace:
            self.trace.mark('commit_start')
        try:
            return await self.session.commit(value, failed=failed)
        finally:
            diagnostics = getattr(self.adapter, '_moonawn_diagnostics', None)
            if diagnostics:
                diagnostics.record('final_delivery', time.monotonic() - started)

    async def _cancel_observed(self):
        if self.trace:
            self.trace.mark('cancelled')
        started = time.monotonic()
        try:
            await self.session.cancel()
        finally:
            diagnostics = getattr(self.adapter, '_moonawn_diagnostics', None)
            if diagnostics:
                diagnostics.record('stop_observed', time.monotonic() - started)

    async def run(self):
        self._loop = asyncio.get_running_loop()
        try:
            while True:
                if self._runtime_closed():
                    logger.warning("Moonawn stream consumer stopping cleanly: adapter disconnected mid-turn")
                    return
                if not self._run_still_current():
                    self.update_metrics(terminal=True)
                    await self._cancel_observed()
                    return
                done = self._drain_mailbox()
                self.update_metrics()
                if self.message_id and self._new_message and not self._notified:
                    self._notified = True
                    try:
                        result = self._new_message()
                        if inspect.isawaitable(result):
                            await result
                    except Exception:
                        pass  # cosmetic host hook, same contract as native sink
                if done:
                    # Hermes gives this observer only five seconds to exit.
                    # Final delivery awaits the independent writer later.
                    return
                await asyncio.sleep(.025)
        except asyncio.CancelledError:
            if not self._runtime_closed() and (not self.mailbox.done or not self._run_still_current()):
                self.update_metrics(terminal=True)
                await self._cancel_observed()
            raise


def install_host_hooks(consumer_module, turn_class, notification_class):
    """Validate all boundaries before making the first reversible assignment."""
    original_consumer = consumer_module.GatewayStreamConsumer
    original_mark = turn_class._run_agent_mark_streamed_delivery
    original_queue = notification_class._deliver_queued_first_response
    if getattr(original_consumer, "_moonawn_router", False):
        raise RuntimeError("one Moonawn plugin owner per process; unload before reloading")
    check_signature(original_consumer.__init__, {"adapter", "chat_id", "metadata", "initial_reply_to_id", "run_still_current"})
    if set(inspect.signature(original_consumer.__init__).parameters) - set(inspect.signature(ManagedConsumer.__init__).parameters):
        raise RuntimeError("new Hermes consumer parameters require an explicit compatibility review")
    check_signature(original_mark, {"response", "turn_ctx"})
    original_inner = getattr(turn_class, "_run_agent_inner", None)
    if original_inner is None:
        raise RuntimeError("Hermes turn boundary is unavailable")
    check_signature(original_inner, {"source", "session_key", "inbound_message_id", "event_message_id"})
    check_signature(original_queue, {"response", "source", "adapter", "stream_consumer", "session_key", "inbound_message_id", "deliver_media"})
    queue_signature = inspect.signature(original_queue)
    inner_signature = inspect.signature(original_inner)

    class ConsumerRouter(original_consumer):
        _moonawn_router = True

        def __new__(cls, *args, **kwargs):
            adapter = kwargs.get("adapter", args[0] if args else None)
            dispatch = _dispatch.get()
            if getattr(adapter, "_moonawn", None) is not None and dispatch is not None and dispatch.adapter is adapter and not dispatch.native_only:
                try:
                    return ManagedConsumer(*args, **kwargs)
                except CapacityExceeded:
                    dispatch.native_only = True  # refused before claiming any delivery
            return super().__new__(cls)

    @wraps(original_inner)
    async def inner(*args, **kwargs):
        bound = inner_signature.bind(*args, **kwargs)
        bound.apply_defaults()
        values = bound.arguments
        host, source = next(iter(values.values())), values["source"]
        adapter = host._delivery_adapter_for(source)
        if getattr(adapter, "_moonawn", None) is None:
            return await original_inner(*args, **kwargs)
        outer = _dispatch.get()
        inbound, session_key = values["inbound_message_id"], values["session_key"]
        if not inbound or not session_key:
            # Proactive jobs have no inbound identity. Do not inherit the
            # surrounding conversation's delivery ownership accidentally.
            token = _dispatch.set(None)
            try:
                return await original_inner(*args, **kwargs)
            finally:
                _dispatch.reset(token)
        scope = adapter._moonawn_scope(source, session_key, inbound, values["event_message_id"])
        dispatch = outer if outer and outer.adapter is adapter and outer.scope == scope else Dispatch(adapter, scope)
        dispatch.source = source
        token = _dispatch.set(dispatch)
        try:
            diagnostics = getattr(adapter, '_moonawn_diagnostics', None)
            trace = diagnostics.traces.begin(inbound) if diagnostics else None
            with trace_scope(trace):
                return await original_inner(*args, **kwargs)
        finally:
            if dispatch.consumer:
                dispatch.consumer.restore_callbacks()
            _dispatch.reset(token)
            # Recursive queued turns return their last result to the outer
            # adapter completion send. Carry that exact result's ownership.
            if outer and outer.adapter is adapter and outer is not dispatch:
                outer.scope, outer.session = dispatch.scope, dispatch.session
                outer.consumer, outer.consumers = dispatch.consumer, dispatch.consumers
                outer.native_only = dispatch.native_only

    @wraps(original_mark)
    async def mark(self, response, turn_ctx):
        consumer = turn_ctx.stream_consumer_holder[0]
        if not isinstance(consumer, ManagedConsumer) or not isinstance(response, dict):
            return await original_mark(self, response, turn_ctx)
        # Hermes can append notices/footers after this boundary. Freeze the
        # exact final at adapter.send, after all host transformations instead.
        consumer.host_failed = bool(response.get("failed"))
        consumer.update_metrics(terminal=True, success=not consumer.host_failed)
        response.pop("already_sent", None)

    @wraps(original_queue)
    async def queued(*args, **kwargs):
        bound = queue_signature.bind(*args, **kwargs)
        bound.apply_defaults()
        values = bound.arguments
        adapter = values["adapter"]
        if getattr(adapter, "_moonawn", None) is None:
            return await original_queue(*args, **kwargs)
        inbound, session_key = values["inbound_message_id"], values["session_key"]
        if not inbound or not session_key:
            # Missing identity must not silently reuse a parent turn.
            raise Conflict("queued delivery requires its original inbound identity")
        scope = adapter._moonawn_scope(values["source"], session_key, inbound, values["event_message_id"])
        consumer = values["stream_consumer"]
        owned_consumer = isinstance(consumer, ManagedConsumer) and consumer.scope == scope
        reply = (consumer.session if owned_consumer
                 else adapter._moonawn.begin(scope))
        dispatch = Dispatch(adapter, scope, reply)
        token = _dispatch.set(dispatch)
        try:
            text = clean_final(adapter, values["response"])
            if text:
                # This first response is committed before recursive queue
                # handling reaches the normal mark/send boundary. Drain late
                # tool events and freeze its own counters before final becomes
                # immutable, otherwise the footer retains a live snapshot.
                if owned_consumer:
                    consumer._drain_mailbox()
                    consumer.update_metrics(terminal=True, success=values["deliver_media"])
                values["text_already_delivered"] = await reply.commit(text, failed=not values["deliver_media"])
            # Preserve all present/future parameters and the native media path.
            return await original_queue(*bound.args, **bound.kwargs)
        finally:
            _dispatch.reset(token)

    consumer_module.GatewayStreamConsumer = ConsumerRouter
    turn_class._run_agent_inner = inner
    turn_class._run_agent_mark_streamed_delivery = mark
    notification_class._deliver_queued_first_response = queued
    def undo():
        if consumer_module.GatewayStreamConsumer is ConsumerRouter:
            consumer_module.GatewayStreamConsumer = original_consumer
        if turn_class._run_agent_inner is inner:
            turn_class._run_agent_inner = original_inner
        if turn_class._run_agent_mark_streamed_delivery is mark:
            turn_class._run_agent_mark_streamed_delivery = original_mark
        if notification_class._deliver_queued_first_response is queued:
            notification_class._deliver_queued_first_response = original_queue
    return undo


def adapter_class(native):
    class MoonawnFeishuAdapter(native):
        _moonawn = None
        _moonawn_controls = None
        _moonawn_diagnostics = None
        _moonawn_reactions = None
        _moonawn_results = None

        def _moonawn_trace(self, event, *, raw=False):
            if raw:
                event = getattr(getattr(event, 'event', None), 'message', None)
            key = getattr(event, 'message_id', None)
            return self._moonawn_diagnostics.traces.begin(key) if self._moonawn_diagnostics else None

        def _on_message_event(self, data):
            trace = self._moonawn_trace(data, raw=True)
            if trace:
                trace.mark('received')
            with trace_scope(trace):
                return super()._on_message_event(data)

        async def _handle_message_event_data(self, data):
            trace = self._moonawn_trace(data, raw=True)
            if trace:
                trace.mark('loop_enter')
            with trace_scope(trace), self._moonawn_measure('inbound_decode'):
                return await super()._handle_message_event_data(data)

        def _moonawn_measure(self, stage):
            return measure(self._moonawn_diagnostics.record if self._moonawn_diagnostics else None, stage)

        async def _dispatch_inbound_event(self, event):
            apply_feishu_send_time(event)
            trace = self._moonawn_trace(event)
            if trace:
                trace.mark('normalized')
            with trace_scope(trace):
                return await super()._dispatch_inbound_event(event)

        async def get_chat_info(self, chat_id):
            with self._moonawn_measure('chat_lookup'):
                return await super().get_chat_info(chat_id)

        async def _resolve_sender_profile(self, sender_id, *, is_bot=False):
            with self._moonawn_measure('sender_lookup'):
                return await super()._resolve_sender_profile(sender_id, is_bot=is_bot)

        async def _fetch_message_text(self, message_id):
            with self._moonawn_measure('quote_lookup'):
                return await super()._fetch_message_text(message_id)

        async def on_processing_start(self, event):
            if self._moonawn is None:
                return await super().on_processing_start(event)
            if self._moonawn_reactions is None:
                self._moonawn_reactions = ProcessingReactions()
            parent = super().on_processing_start
            trace = self._moonawn_trace(event)
            async def start():
                with trace_scope(trace), self._moonawn_measure('processing_start'):
                    await parent(event)
            self._moonawn_reactions.start(event.message_id, start)

        def _track_card_result(self, dispatch):
            # Only retain an identity. Resolve delivery again at completion
            # because the recovery worker may have settled it since send().
            if self._moonawn_results is None:
                self._moonawn_results = {}
            results = self._moonawn_results
            key = (dispatch.scope.route.chat, dispatch.scope.inbound_message_id)
            results.pop(key, None)
            if dispatch.session and not getattr(dispatch.consumer, "host_failed", False):
                if len(results) >= 256:
                    results.pop(next(iter(results)))
                results[key] = dispatch.session.identity.key

        async def on_processing_complete(self, event, outcome):
            if self._moonawn is None:
                return await super().on_processing_complete(event, outcome)
            if self._moonawn_reactions is None:
                self._moonawn_reactions = ProcessingReactions()
            key = (str(getattr(getattr(event, "source", None), "chat_id", "")), str(event.message_id))
            owner = (self._moonawn_results or {}).pop(key, None)
            if owner and getattr(outcome, "name", None) == "FAILURE":
                phase = self._moonawn.engine.phases.get(owner)
                if (phase and phase.card_id and phase.message_id and phase.terminal == "final"
                        and (phase.delivery == "confirmed" or
                             (phase.delivery == "attention" and phase.diagnostic.startswith("unverifiable_card_kept:")))):
                    outcome = type(outcome).SUCCESS
            parent = super().on_processing_complete
            trace = self._moonawn_trace(event)
            async def complete():
                with trace_scope(trace), self._moonawn_measure('processing_complete'):
                    await parent(event, outcome)
            self._moonawn_reactions.complete(event.message_id, complete)

        async def handle_message(self, event):
            trace = self._moonawn_trace(event)
            if trace:
                trace.mark('native_dispatch')
            with trace_scope(trace):
                return await super().handle_message(event)

        async def _handle_message_with_guards(self, event):
            trace = self._moonawn_trace(event)
            if trace:
                trace.mark('guard_enter')
            with trace_scope(trace):
                return await self._moonawn_handle_guard(event)

        async def _moonawn_handle_guard(self, event):
            # The native per-chat guard can be held by a slow inline command
            # reply in another topic. /stop must reach native admission without
            # waiting for that unrelated I/O. All identity/ACL/session checks
            # still run in handle_message; no direct agent interruption here.
            if getattr(event, 'get_command', lambda: None)() != 'stop':
                return await super()._handle_message_with_guards(event)
            started = time.monotonic()
            logger.info('Streaming stage=stop_dispatch_started')
            try:
                return await self.handle_message(event)
            finally:
                diagnostics = self._moonawn_diagnostics
                elapsed = time.monotonic() - started
                if diagnostics:
                    diagnostics.record('stop_dispatch', elapsed)
                else:
                    logger.info('Streaming stage=stop_dispatch elapsed_ms=%d', elapsed * 1000)

        def _moonawn_scope(self, source, session_key, inbound_id, anchor, *, sender_open_id=None):
            from hermes_constants import get_hermes_home
            if Path(get_hermes_home()).resolve() != self._moonawn_home:
                raise Conflict("multiplexed profiles require separate delivery runtimes")
            thread_str = str(getattr(source, "thread_id", None) or "")
            anchor_str = str(anchor or "")
            if not thread_str and _is_synthetic_reply_id(anchor_str):
                logger.warning("Dropping synthetic non-Feishu reply anchor before route creation")
                anchor_str = ""
            route = Route(self._app_id, self._app_id, self._moonawn_profile, str(source.chat_id),
                          thread_str, anchor_str)
            controls = getattr(self, "_moonawn_controls", None)
            header = controls.display_snapshot(source) if controls else None
            identity = getattr(self, "_moonawn_identity", None) or {}
            recipient = resolve_recipient_identity(
                source,
                admin_ids=getattr(self, "_admins", None),
                show_recipient=identity.get("show_recipient", "group"),
                open_id=sender_open_id,
            )
            if (identity.get("identity_label") or identity.get("default_style")
                    or identity.get("locale") or identity.get("transient_banner")
                    or identity.get("header_mode") or identity.get("role_badge")
                    or identity.get("thinking_card_delay_s") or identity.get("oversize_mode") or recipient):
                merged = dict(header or {})
                if identity.get("identity_label") and not merged.get("identity_label"):
                    merged["identity_label"] = identity["identity_label"]
                if identity.get("profile_name") and not merged.get("profile_name"):
                    merged["profile_name"] = identity["profile_name"]
                if identity.get("role_badge") and not merged.get("role_badge"):
                    merged["role_badge"] = identity["role_badge"]
                if identity.get("role_color") and not merged.get("role_color"):
                    merged["role_color"] = identity["role_color"]
                if identity.get("locale") and not merged.get("locale"):
                    merged["locale"] = identity["locale"]
                if identity.get("transient_banner") and "transient_banner" not in merged:
                    merged["transient_banner"] = True
                if identity.get("header_mode") and not merged.get("header_mode"):
                    merged["header_mode"] = identity["header_mode"]
                if identity.get("thinking_card_delay_s"):
                    merged.setdefault("thinking_card_delay_s", identity["thinking_card_delay_s"])
                if identity.get("oversize_mode"):
                    merged.setdefault("oversize_mode", identity["oversize_mode"])
                if identity.get("default_style") and not merged.get("style"):
                    style = identity["default_style"]
                    from .headers import SCENES
                    if style in SCENES:
                        merged["style"] = "starflow"
                        merged["edition"] = style
                    else:
                        merged["style"] = style
                    for art_stage, art_key in (getattr(self, "_moonawn_identity_art", None) or {}).items():
                        if art_key and not merged.get(art_stage):
                            merged[art_stage] = art_key
                for rk, rv in recipient.items():
                    if rv and rk not in merged:
                        merged[rk] = rv
                header = merged
            return Scope(route, str(session_key), str(inbound_id), header)

        async def _send_uploaded_key(self, *, chat_id, reply_to, metadata, caption,
                                     key_msg_type, key_payload, media_tag):
            # Native media delivery does not pass reply_to. Creating a file
            # with receive_id_type=thread_id is rejected by Feishu (99992402).
            # Reuse only the exact admitted turn's known reply anchor, keeping
            # native upload, file-type selection and error handling intact.
            dispatch = _dispatch.get()
            thread = str((metadata or {}).get("thread_id") or "")
            if (thread and not reply_to and not (metadata or {}).get("reply_to_message_id")
                    and dispatch and dispatch.adapter is self):
                route = dispatch.scope.route
                if route.chat == chat_id and route.thread == thread and route.anchor:
                    reply_to = route.anchor
            return await super()._send_uploaded_key(
                chat_id=chat_id, reply_to=reply_to, metadata=metadata, caption=caption,
                key_msg_type=key_msg_type, key_payload=key_payload, media_tag=media_tag)

        async def connect(self, *, is_reconnect=False):
            result = await super().connect(is_reconnect=is_reconnect)
            if result and self._moonawn is None:
                from hermes_constants import get_hermes_home
                self._moonawn_home = Path(get_hermes_home()).resolve()
                self._moonawn_profile = digest(str(self._moonawn_home))[:24]
                self._moonawn_profile_name = resolve_profile_name(
                    self._moonawn_home, getattr(self, "_owner_profile", None))
                self._moonawn_identity = resolve_profile_identity(
                    self._moonawn_profile_name, home_path=self._moonawn_home)
                store = wire = None
                try:
                    store = Store(self._moonawn_home / "moonawn-feishu" / "delivery.db")
                    wire = LarkSDKWire(self._client, self._run_blocking)
                    transport = FeishuTransport(store, wire,
                                                tenant=self._app_id, bot=self._app_id, profile=self._moonawn_profile)
                    from .activity_asset import prepare_galaxy, prepare_masthead, prepare_ripple, prepare_theme
                    ripple_key, masthead_key, galaxy_key = await asyncio.gather(
                        prepare_ripple(store, transport.wire, transport.binding),
                        prepare_masthead(store, transport.wire, transport.binding),
                        prepare_galaxy(store, transport.wire, transport.binding),
                    )
                    self._moonawn_identity_art = {}
                    default_style = (self._moonawn_identity or {}).get("default_style")
                    if default_style and default_style != "galaxy":
                        try:
                            self._moonawn_identity_art = await prepare_theme(
                                store, transport.wire, transport.binding, default_style)
                        except Exception:
                            self._moonawn_identity_art = {}
                    self._moonawn = Runtime(Engine(store, transport, ripple_key=ripple_key, masthead_key=masthead_key, galaxy_key=galaxy_key))
                    from .controls import ControlService
                    self._moonawn_controls = ControlService(self, store, transport)
                    self._moonawn.compact()
                    self._moonawn.start()
                    from .diagnostics import Diagnostics, runtime_facts
                    self._moonawn_diagnostics = Diagnostics(
                        self._moonawn_home / 'moonawn-feishu' / 'health.json', lambda: runtime_facts(self))
                    store.observe = transport.wire.observe = self._moonawn.engine.observe = self._moonawn_diagnostics.record
                    self._moonawn.engine.trace_for = self._moonawn_diagnostics.traces.find
                    self._moonawn_diagnostics.start()
                except Exception:
                    self._moonawn = None
                    if wire is not None:
                        wire.close()
                    if store is not None:
                        store.close()
                    await super().disconnect()
                    raise
            return result

        async def disconnect(self):
            try:
                if self._moonawn is not None:
                    try:
                        if self._moonawn_controls:
                            await self._moonawn_controls.close()
                        await self._moonawn.close()
                        if self._moonawn_reactions:
                            await self._moonawn_reactions.close()
                            self._moonawn_reactions = None
                    finally:
                        wire = getattr(self._moonawn.engine.transport, "wire", None)
                        if callable(getattr(wire, "close", None)):
                            wire.close()
                        if self._moonawn_diagnostics:
                            await self._moonawn_diagnostics.close()
                            self._moonawn_diagnostics = None
                        self._moonawn.engine.store.close()
                        self._moonawn = None
                        self._moonawn_controls = None
            finally:
                await super().disconnect()

        def format_tool_event(self, event, *, mode="all", preview_max_len=40):
            dispatch = _dispatch.get()
            if dispatch and dispatch.adapter is self and dispatch.consumer:
                if dispatch.consumer.telemetry.agent is not None:
                    return None
                name = type(event).__name__
                if name in {"ToolCallChunk", "ToolCallFinished"}:
                    dispatch.consumer.on_tool_event(getattr(event, "index", 0), getattr(event, "tool_name", "执行工具"),
                                                    finished=name == "ToolCallFinished", ok=getattr(event, "ok", True))
                    return None
            return super().format_tool_event(event, mode=mode, preview_max_len=preview_max_len)

        async def _process_message_background(self, event, session_key):
            if self._moonawn is None or not getattr(event, "message_id", None):
                return await super()._process_message_background(event, session_key)
            from gateway.platforms.base import _reply_anchor_for_event
            envelope = getattr(getattr(event, "raw_message", None), "event", None)
            sender_id = getattr(getattr(envelope, "sender", None), "sender_id", None)
            scope = self._moonawn_scope(event.source, session_key, event.message_id, _reply_anchor_for_event(event),
                                        sender_open_id=getattr(sender_id, "open_id", None))
            # Slash commands and their approval notices remain native UI. Only
            # model turns need the independent streaming delivery lifecycle.
            command = getattr(event, "get_command", lambda: None)()
            token = _dispatch.set(Dispatch(self, scope, source=event.source, native_only=bool(command)))
            trace = self._moonawn_trace(event)
            if trace:
                trace.mark('background_start')
            try:
                with trace_scope(trace):
                    return await super()._process_message_background(event, session_key)
            finally:
                if trace:
                    trace.mark('background_end')
                _dispatch.reset(token)

        async def _handle_card_action_event(self, data):
            value = getattr(getattr(getattr(data, "event", None), "action", None), "value", None)
            if isinstance(value, dict) and value.get("moonawn_action"):
                if self._moonawn_controls:
                    await self._moonawn_controls.callback(data)
                return
            return await super()._handle_card_action_event(data)

        async def send_clarify(self, chat_id, question, choices, clarify_id, session_key, metadata=None):
            # Use the host's own localized text, numbering and capture registration.
            # A shared multi-user session keeps its native prompt/recipient policy.
            from gateway.session import is_shared_multi_user_session
            from tools.clarify_gateway import get_pending_for_session
            call = _clarify_call.get()
            consumer = call[0] if call else None
            thread = str((metadata or {}).get("thread_id") or "")
            bind = (consumer is not None and consumer.adapter is self and consumer.source is not None
                    and consumer.scope.session_key == session_key and consumer.scope.route.chat == str(chat_id)
                    and consumer.scope.route.thread == thread and consumer._run_still_current())
            if bind:
                config = getattr(self._moonawn_controls.host, "config", None)
                pending = get_pending_for_session(session_key, include_choice_prompts=True)
                bind = (getattr(pending, "clarify_id", None) == clarify_id and not is_shared_multi_user_session(
                    consumer.source, group_sessions_per_user=getattr(config, "group_sessions_per_user", True),
                    thread_sessions_per_user=getattr(config, "thread_sessions_per_user", False)))
            token = _clarify_send.set(call if bind else None)
            try:
                return await super().send_clarify(chat_id=chat_id, question=question, choices=choices,
                                                  clarify_id=clarify_id, session_key=session_key, metadata=metadata)
            finally:
                _clarify_send.reset(token)

        async def send(self, chat_id, content, reply_to=None, metadata=None):
            call = _clarify_send.get()
            if call and call[0].adapter is self and call[0].scope.route.chat == str(chat_id):
                return await call[0].show_question(call[1], content)
            dispatch = _dispatch.get()
            notice = _progress_notice.get()
            if (self._moonawn is not None and notice and dispatch is notice['dispatch']
                    and dispatch.adapter is self and not dispatch.native_only
                    and dispatch.scope == notice['scope'] and dispatch.scope.route.chat == str(chat_id)):
                consumer = dispatch.consumer
                holders = getattr(notice['context'], 'stream_consumer_holder', ())
                if (isinstance(consumer, ManagedConsumer) and holders and holders[0] is consumer
                        and consumer.scope == notice['scope']):
                    from gateway.platforms.base import SendResult
                    phase = consumer.session.phase
                    if (not phase.terminal and phase.mode == 'card' and phase.delivery == 'pending'
                            and not phase.message_id and not phase.create_attempted and consumer._run_still_current()):
                        # The host has elected to speak. Start this reply's existing writer,
                        # even if the model has yet to emit public text or a tool call.
                        consumer.session.queue.schedule()
                        await consumer.session.queue.drain()
                    if (phase.terminal or (phase.message_id and phase.mode == 'card'
                            and phase.delivery not in {'attention', 'withdrawn'})):
                        return SendResult(success=True)
                result = await super().send(chat_id, content, reply_to=reply_to, metadata=metadata)
                if getattr(result, 'success', False) and getattr(result, 'message_id', None):
                    if len(notice['ids']) < 8:
                        notice['ids'].add(str(result.message_id))
                return result
            if (dispatch and dispatch.adapter is self and dispatch.scope.route.chat == chat_id
                    and (metadata or {}).get("notify") and _owns_delivery(dispatch.session)
                    and (self._moonawn is None or dispatch.session.phase.delivery == "attention")):
                from gateway.platforms.base import SendResult
                self._track_card_result(dispatch)
                return SendResult(success=False, error="Existing delivery retained for review",
                                  raw_response={"moonawn_delivery_owner": dispatch.session.identity.key})
            if (self._moonawn is None or dispatch is None or dispatch.adapter is not self or dispatch.native_only
                    or dispatch.scope.route.chat != chat_id or not (metadata or {}).get("notify")):
                safe_reply_to = reply_to
                if not (metadata or {}).get("thread_id") and _is_synthetic_reply_id(safe_reply_to):
                    logger.warning("Dropping synthetic non-Feishu reply_to on native send to prevent 99992354")
                    safe_reply_to = None
                return await super().send(chat_id, content, reply_to=safe_reply_to, metadata=metadata)
            from gateway.platforms.base import SendResult
            try:
                reply = dispatch.session or self._moonawn.begin(dispatch.scope)
            except CapacityExceeded:
                dispatch.native_only = True
                safe_reply_to = None if (not (metadata or {}).get("thread_id") and _is_synthetic_reply_id(reply_to)) else reply_to
                return await super().send(chat_id, content, reply_to=safe_reply_to, metadata=metadata)
            dispatch.session = reply
            try:
                consumer = dispatch.consumer
                if consumer is not None:
                    confirmed = await consumer.finalize_from_host(content, failed=consumer.host_failed)
                else:
                    confirmed = await reply.commit(content)
            except Conflict:
                return SendResult(success=False, error="Reply identity/final mismatch; explicit continuation required",
                                  raw_response={"moonawn_delivery_owner": reply.identity.key})
            except sqlite3.ProgrammingError:
                if _owns_delivery(reply):
                    return SendResult(success=False, error="Existing delivery retained after store interruption",
                                      raw_response={"moonawn_delivery_owner": reply.identity.key})
                logger.warning("Moonawn delivery store closed before delivery; falling back to native send")
                safe_reply_to = None if (not (metadata or {}).get("thread_id") and _is_synthetic_reply_id(reply_to)) else reply_to
                return await super().send(chat_id, content, reply_to=safe_reply_to, metadata=metadata)
            if (not confirmed and not _owns_delivery(reply)
                    and getattr(getattr(getattr(reply, "runtime", None), "engine", None), "store", None)
                    and reply.runtime.engine.store.closed):
                safe_reply_to = None if (not (metadata or {}).get("thread_id") and _is_synthetic_reply_id(reply_to)) else reply_to
                return await super().send(chat_id, content, reply_to=safe_reply_to, metadata=metadata)
            self._track_card_result(dispatch)
            return SendResult(success=confirmed, message_id=reply.phase.message_id or None,
                              error=(None if confirmed else "Existing delivery retained for review"
                                     if reply.phase.delivery == "attention" else "Delivery reconciliation pending"),
                              raw_response={"moonawn_delivery_owner": reply.identity.key})

        def _moonawn_finish_progress(self, notice):
            if not notice['ids']:
                return
            if self._moonawn_reactions is None:
                self._moonawn_reactions = ProcessingReactions()
            chat = notice['scope'].route.chat
            ids = tuple(notice['ids'])
            async def finish():
                for message in ids:
                    await super(MoonawnFeishuAdapter, self).edit_message(
                        chat, message, '此进度提示已结束；后续状态与结果请查看本话题回复。')
            self._moonawn_reactions.complete('progress:' + notice['scope'].turn, finish)

        def _send_retry_is_final(self, result):
            raw = getattr(result, "raw_response", None)
            if isinstance(raw, dict) and raw.get("moonawn_delivery_owner"):
                return True  # the durable outbox owns retry and exact text fallback
            return super()._send_retry_is_final(result)

        async def _record_delivery_obligation(self, event, session_key, text_content,
                                               delivery_adapter, is_ephemeral_response, **kwargs):
            dispatch = _dispatch.get()
            inbound = getattr(event, "ledger_message_id", None)
            if inbound is None:
                inbound = getattr(event, "message_id", "")
            if (dispatch and dispatch.adapter is self and not dispatch.native_only
                    and delivery_adapter is self and self._moonawn is not None
                    and dispatch.scope.session_key == session_key
                    and dispatch.scope.inbound_message_id == str(inbound)
                    and dispatch.scope.route.chat == str(event.source.chat_id)):
                # Keep the native crash marker until send() persists the exact
                # final. A second native ledger would replay outside our scope
                # and duplicate a card whose ACK was merely delayed/lost.
                return None
            return await super()._record_delivery_obligation(
                event, session_key, text_content, delivery_adapter, is_ephemeral_response, **kwargs)

        async def edit_message(self, chat_id, message_id, content, *, finalize=False):
            if self._moonawn is not None:
                for reply in self._moonawn.sessions.values():
                    if reply.phase.message_id == message_id and reply.identity.route.chat == chat_id:
                        from gateway.platforms.base import SendResult
                        dispatch = _dispatch.get()
                        if dispatch is None or dispatch.adapter is not self or reply.identity.turn != dispatch.scope.turn:
                            return SendResult(success=False, error="Cross-turn card edit refused")
                        if reply.phase.terminal:
                            confirmed = self._moonawn.engine.terminal_confirmed(reply.identity, content)
                            return SendResult(success=confirmed, message_id=message_id,
                                              error=None if confirmed else "Frozen final cannot be replaced")
                        reply.emit("snapshot", content)
                        await reply.queue.drain()
                        return SendResult(success=True, message_id=message_id)
            return await super().edit_message(chat_id, message_id, content, finalize=finalize)
    return MoonawnFeishuAdapter


def _shared_multiplex_state(turn_mixin):
    state = getattr(turn_mixin, "_moonawn_multiplex_state", None)
    if not isinstance(state, dict):
        state = {"refs": 0, "adapter_cls": None, "register_feishu": None, "undo": None}
        setattr(turn_mixin, "_moonawn_multiplex_state", state)
    return state


def register(ctx):
    if any(
        not name.startswith("__editable__")
        and ("hermes_lark_streaming" in name or "hermes_feishu_streaming_card" in name)
        for name in sys.modules
    ):
        raise RuntimeError("another Feishu streaming plugin is loaded; only one delivery owner is supported")
    from gateway.platform_registry import platform_registry
    from gateway.run_turn import GatewayTurnMixin
    existing = platform_registry.get("feishu")
    shared = _shared_multiplex_state(GatewayTurnMixin)

    def _make_unload():
        def _unload():
            shared["refs"] = max(0, shared["refs"] - 1)
            if shared["refs"] == 0 and shared["undo"] is not None:
                undo_all = shared["undo"]
                shared["undo"] = None
                shared["adapter_cls"] = None
                shared["register_feishu"] = None
                undo_all()
        return _unload

    if shared["refs"] > 0 and shared["adapter_cls"] is not None:
        # Hermes 1.0.6 Multiplex may load this plugin once per profile inside
        # the same gateway process (even under separate profile module names).
        # Reuse the canonical MoonawnFeishuAdapter class and process-level hooks
        # so ContextVars stay unified, while still registering "feishu" into
        # this profile's scoped platform_registry when absent.
        if existing is not None and not getattr(getattr(existing, "adapter_factory", None), "_moonawn_managed", False):
            raise RuntimeError("Feishu platform already registered; only one delivery owner is supported")
        if existing is None and shared["register_feishu"] is not None:
            canonical_cls = shared["adapter_cls"]

            class _SharedRegistration:
                registered = False

                def __getattr__(self, key):
                    return getattr(ctx, key)

                def register_platform(self, **kwargs):
                    if self.registered:
                        raise RuntimeError("duplicate platform registration")
                    self.registered = True
                    kwargs["adapter_factory"] = canonical_cls
                    return ctx.register_platform(**kwargs)

            shared_reg = _SharedRegistration()
            shared["register_feishu"](shared_reg)
            if not shared_reg.registered:
                raise RuntimeError("Feishu adapter registration was skipped")
        shared["refs"] += 1
        ctx.on_unload(_make_unload())
        return
    if existing is not None and getattr(getattr(existing, "adapter_factory", None), "_moonawn_managed", False):
        shared["refs"] += 1
        ctx.on_unload(_make_unload())
        return
    official_dependency = False
    try:
        from plugins.platforms.feishu import adapter as feishu
        register_feishu = feishu.register
    except ModuleNotFoundError as exc:
        if exc.name != "plugins.platforms.feishu":
            raise
        # Hermes 1.0 ships the adapter separately. Load its official package
        # as a dependency, never a second independently enabled platform.
        if existing is not None:
            raise RuntimeError("Feishu platform already registered; only one delivery owner is supported")
        vendor_root = Path(__file__).resolve().parents[1]
        if (vendor_root / "starflow_official" / "__init__.py").is_file() and str(vendor_root) not in sys.path:
            sys.path.insert(0, str(vendor_root))
        from starflow_official import adapter as feishu, register as register_feishu
        official_dependency = True
    from gateway import stream_consumer
    from gateway.run_notifications import GatewayNotificationsMixin
    check_signature(feishu.FeishuAdapter._process_message_background, {"event", "session_key"})
    check_signature(feishu.FeishuAdapter._handle_message_with_guards, {"event"})
    check_signature(feishu.FeishuAdapter.handle_message, {"event"})
    for method, params in {
        '_on_message_event': {'data'}, '_handle_message_event_data': {'data'},
        '_dispatch_inbound_event': {'event'}, 'get_chat_info': {'chat_id'},
        '_resolve_sender_profile': {'sender_id', 'is_bot'}, '_fetch_message_text': {'message_id'},
        'on_processing_start': {'event'}, 'on_processing_complete': {'event', 'outcome'},
    }.items():
        check_signature(getattr(feishu.FeishuAdapter, method), params)
    check_signature(feishu.FeishuAdapter._record_delivery_obligation,
                    {"event", "session_key", "text_content", "delivery_adapter", "is_ephemeral_response"})
    check_signature(feishu.FeishuAdapter._send_retry_is_final, {"result"})
    check_signature(feishu.FeishuAdapter._send_uploaded_key,
                    {"chat_id", "reply_to", "metadata", "caption", "key_msg_type", "key_payload", "media_tag"})
    replacement = adapter_class(feishu.FeishuAdapter)
    replacement._moonawn_official_dependency = official_dependency
    replacement._moonawn_managed = True
    # Hermes 0.23.5 and the separate Feishu package share the native card ACL.
    # Bind it only to our subclass, leaving the official platform untouched.
    if not hasattr(feishu.FeishuAdapter, "_is_interactive_operator_authorized"):
        if official_dependency:
            from starflow_official.cards import is_operator_authorized
        else:
            from plugins.platforms.feishu.cards import is_operator_authorized
        check_signature(is_operator_authorized, {"adapter", "open_id", "user_id", "union_id", "chat_id"})
        replacement._moonawn_card_acl = is_operator_authorized
    else:
        check_signature(feishu.FeishuAdapter._is_interactive_operator_authorized, {"open_id"})
    undo = install_host_hooks(stream_consumer, GatewayTurnMixin, GatewayNotificationsMixin)
    undo_progress = None
    undo_features = None

    class Registration:
        registered = False

        def __getattr__(self, key):
            return getattr(ctx, key)

        def register_platform(self, **kwargs):
            if self.registered:
                raise RuntimeError("duplicate platform registration")
            self.registered = True
            kwargs["adapter_factory"] = replacement
            return ctx.register_platform(**kwargs)

    try:
        undo_progress = install_progress_hook(GatewayTurnMixin)
        from gateway.run_turn_runner import TurnRunner
        from gateway.slash_commands_session import GatewaySessionCommandsMixin
        from gateway.run_busy import GatewayBusySessionMixin
        from .controls import install_feature_hooks
        undo_features = install_feature_hooks(TurnRunner, GatewaySessionCommandsMixin, GatewayBusySessionMixin)
        registration = Registration()
        register_feishu(registration)
        if not registration.registered:
            raise RuntimeError("Feishu adapter registration was skipped")
        def _teardown():
            undo_features()
            undo_progress()
            undo()
        shared["refs"] = 1
        shared["adapter_cls"] = replacement
        shared["register_feishu"] = register_feishu
        shared["undo"] = _teardown
        ctx.on_unload(_make_unload())
    except Exception:
        if undo_features:
            undo_features()
        if undo_progress:
            undo_progress()
        undo()
        raise
