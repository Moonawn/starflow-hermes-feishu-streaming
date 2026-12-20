"""One delivery owner per reply phase; ACK uncertainty is a durable state."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import replace

from .model import Conflict, Event, Identity, Phase, Route, digest
from .render import (CardBudgetExceeded, body_text, card_chunks, chunks,
                     ReadbackVerdict, verify_feishu_card_readback, fingerprint, flow_frame_hash, opening_phrase,
                     public_snapshot, render, structure_fingerprint)
from .store import Store
from .diagnostics import measure, observe
from .trace import trace_scope, current_trace
from .transport import (Observation, RateLimited, Ref, Rejected, StreamSessionExpired,
                        Transport, Unavailable, UnknownOutcome)

STREAM_RENEW_AGE_SECONDS = 540.0
logger = logging.getLogger(__name__)


class Engine:
    def __init__(self, store: Store, transport: Transport, *, clock=time.time, ripple_key="", masthead_key="", galaxy_key=""):
        self.store, self.transport, self.clock = store, transport, clock
        self.phases = {p.identity.key: p for p in store.all()}
        self._locks = {}
        self._live_previews = set()  # creation ACKs observed by this process only
        self._flow_frames = {}  # last acknowledged native preview, never inferred on recovery
        self._panel_rejected = set()
        self.ripple_key = ripple_key
        self.masthead_key = masthead_key
        self.galaxy_key = galaxy_key
        self.observe = None
        self.trace_for = None

    def _render(self, phase, **part):
        with measure(self.observe, 'card_render'):
            return render(phase, ripple_key=self.ripple_key, masthead_key=self.masthead_key,
                          galaxy_key=self.galaxy_key, **part)

    def accept(self, event: Event) -> Phase:
        key = event.identity.key
        phase = self.phases.get(key)
        if phase is None:
            if event.kind != "begin":
                raise Conflict("begin with explicit identity before emitting content")
            phase = Phase(event.identity)
            if event.identity.phase:
                previous = self.phases.get(replace(event.identity, phase=event.identity.phase - 1).key)
                if previous is None or previous.terminal != "final":
                    raise Conflict("continuation requires a frozen previous final")
                phase.header_layout = previous.header_layout
            self.phases[key] = phase
        previous_body = phase.body
        if phase.apply(event):
            if event.kind == "snapshot":
                public_body = public_snapshot(phase.body)
                # A new segment can start with private reasoning. Keep the
                # last visible answer until the segment has public text.
                if public_body != phase.body and not public_body.strip():
                    public_body = previous_body
                phase.body = public_body
            if phase.terminal or event.kind == "begin":
                self.store.save(phase)
        return phase

    def confirmed(self, identity: Identity, exact_text: str) -> bool:
        p = self.phases.get(identity.key)
        return bool(p and p.delivery == "confirmed" and p.terminal == "final" and p.content_hash == digest(exact_text))

    def terminal_confirmed(self, identity: Identity, exact_text: str) -> bool:
        p = self.phases.get(identity.key)
        return bool(p and p.delivery == "confirmed" and p.terminal and p.content_hash == digest(exact_text))

    def _verify(self, p: Phase, observation: Observation, text: str,
                *, final_ack=False) -> ReadbackVerdict:
        if observation.route != p.identity.route:
            p.delivery = "attention"
            p.diagnostic = "readback_identity_mismatch"
            self.store.save(p)
            raise Conflict("read-back belongs to another route")
        if observation.body == text:
            return ReadbackVerdict.VERIFIED
        if observation.projection != "feishu_card":
            return ReadbackVerdict.MISMATCH
        studio = p.header.get("header_mode") == "studio"
        result = verify_feishu_card_readback(
            observation.body, text, allow_layout_whitespace=studio,
            allow_projection_uncertain=studio and final_ack and p.terminal == "final",
        )
        if result.verdict is ReadbackVerdict.VERIFIED:
            p.diagnostic = "markdown_projection_verified"
        else:
            logger.warning("CardKit readback: %s", result.summary)
            if p.mode == "card" and result.verdict in (
                    ReadbackVerdict.UNVERIFIABLE, ReadbackVerdict.PROJECTION_UNCERTAIN):
                p.kept_projection_hash = digest(p.final_ack_hash + observation.body)
            if result.verdict is ReadbackVerdict.UNVERIFIABLE:
                p.diagnostic = f"unverifiable_card_kept:{result.branch}"
            elif result.verdict is ReadbackVerdict.PROJECTION_UNCERTAIN:
                p.diagnostic = f"projection_uncertain_kept:{result.branch}"
        return result.verdict

    async def sync(self, key: str) -> Phase:
        # Recovery and coalescing workers can outlive their originating task.
        # Resolve by delivery identity rather than inheriting a previous run.
        trace = self.trace_for(key) if self.trace_for else None
        with trace_scope(trace):
            return await self._sync_scoped(key)

    async def _sync_scoped(self, key: str) -> Phase:
        lock = self._locks.setdefault(key, asyncio.Lock())
        waiting = time.perf_counter()
        async with lock:
            observe(self.observe, 'writer_lock', time.perf_counter() - waiting)
            p = self.phases[key]
            if getattr(self.store, "closed", False):
                return p
            if (p.archived or p.delivery == "withdrawn" or self.clock() < p.retry_after
                    or p.delivery == "attention" and not p.needs_attention_close):
                return p
            before_state = p.encode()
            # A recovery/coalescing worker may have queued before the final
            # writer committed. Recheck under the same lock: settled immutable
            # content needs neither another GET nor another final-style write.
            # Unknown body or closure still takes the full reconciliation path.
            if p.terminal and p.delivery == 'confirmed' and p.seal == 'closed':
                if p.mode in {"text", "cards"}:
                    return p
                try:
                    if p.last_render_hash == fingerprint(self._render(p)):
                        return p
                except CardBudgetExceeded:
                    return p
                # A rejected final-style write can have a confirmed body and
                # closed stream. Preserve its bounded retry budget as before.
            if p.identity.phase and not p.needs_attention_close:
                prev = self.phases.get(replace(p.identity, phase=p.identity.phase - 1).key)
                if prev is None or prev.delivery in {"attention", "withdrawn"}:
                    p.delivery, p.diagnostic = "attention", "previous_delivery_unavailable"
                    self.store.save(p)
                    return p
                if prev.delivery != "confirmed":
                    p.diagnostic = "waiting_for_previous_delivery"
                    return p
            try:
                await self._sync(p)
            except RateLimited as exc:
                p.retry_after = self.clock() + exc.retry_after
                p.diagnostic = "rate_limited"
            except Unavailable:
                p.delivery = "withdrawn"
                p.diagnostic = "message_unavailable_no_replacement"
            except Conflict:
                if p.delivery != "attention":
                    p.delivery, p.diagnostic = "attention", "identity_conflict"
                raise
            except UnknownOutcome:
                self._live_previews.discard(key)
                if p.delivery != "confirmed":
                    p.delivery = "unknown"
                p.diagnostic = "transport_result_unknown"
            except Rejected:
                p.delivery, p.diagnostic = "attention", "operation_rejected"
            except asyncio.CancelledError:
                if p.delivery != "attention":
                    p.diagnostic = "interrupted_reconcile_before_retry"
                self.store.save(p)
                raise
            finally:
                if p.terminal or p.delivery != "pending" or p.mode != "card":
                    self._flow_frames.pop(key, None)
                    self._panel_rejected.discard(key)
                if p.encode() != before_state:
                    self.store.save(p)
                trace = current_trace()
                if trace:
                    if p.delivery == 'confirmed':
                        trace.mark('confirmed')
                    if p.seal == 'closed':
                        trace.mark('sealed')
            return p

    async def _sync(self, p: Phase):
        if p.delivery == "attention":
            return await self._attention_close(p)
        if p.mode == "card" and p.delivery == "confirmed" and p.seal != "closed":
            # A settled body must never re-enter the delivery / fallback path.
            await self._close(p)
            return
        if p.mode == "cards":
            if p.terminal:
                await self._cards(p)
            return
        if p.mode == "text":
            if p.terminal:
                await self._text(p)
            return
        route = p.identity.route
        ref = Ref(p.card_id, p.message_id)
        # Reconcile a known card BEFORE considering retry/fallback. Content
        # verification and streaming closure are deliberately independent.
        # An acknowledged live preview has a known destination. Send its first
        # final frame promptly; verify the result before acknowledging delivery.
        # Restarts and uncertain writes must reconcile before sending again.
        terminal_frame = bool(p.terminal)
        write_first = terminal_frame and p.identity.key in self._live_previews and (
            p.card_id and p.seal == "open" and p.delivery == "pending" and not p.update_attempts)
        if terminal_frame:
            self._live_previews.discard(p.identity.key)
        if terminal_frame and p.card_id and not write_first:
            observed = await self.transport.read(route, ref)
            # Recovery may use a previous final ACK only for the same frozen
            # render. A preview ACK or an attempted write is insufficient.
            try:
                expected_card = self._render(p)
                expected_hash = fingerprint(expected_card)
            except CardBudgetExceeded:
                expected_card = expected_hash = None
            final_ack = bool(expected_hash and p.final_ack_hash == expected_hash)
            verdict = self._verify(p, observed, p.body, final_ack=final_ack)
            if verdict is ReadbackVerdict.UNVERIFIABLE:
                return await self._keep_unverified(p, observed, expected_card)
            if verdict is not ReadbackVerdict.MISMATCH:
                p.delivery = "confirmed"
                if current_trace():
                    current_trace().mark('confirmed')
                p.seal = "closed" if observed.closed else "open"
                if expected_card is None or observed.render_hash == expected_hash or final_ack:
                    await self._close(p, card=expected_card)
                    return
            else:
                # An ACK or a cached render hash is not proof of the observed
                # body; a known stale card must receive the exact final again.
                p.last_render_hash = p.final_ack_hash = ""
        try:
            card = self._render(p)
        except CardBudgetExceeded:
            if not p.terminal:
                p.diagnostic = "large_preview_deferred_until_final"
                return
            # No pending ambiguous write may be bypassed. A known-card read
            # is required before replacing a preview with a text delivery.
            if p.create_attempted and not p.card_id:
                recover = getattr(self.transport, "recover_create", None)
                recovered = await recover(route, f"{p.identity.key}:card") if recover else None
                if recovered:
                    p.card_id, p.message_id = recovered.card_id, recovered.message_id
                    p.last_render_hash = recovered.render_hash
                    self.store.save(p)
                    return await self._sync(p)
                p.delivery = "unknown"
                p.diagnostic = "creation_receipt_required"
                return
            if p.header.get("oversize_mode") == "split_cards":
                p.mode = "cards"
                self.store.save(p)
                await self._cards(p)
                return
            if write_first:
                return await self._sync(p)  # check the existing card before falling back
            p.mode = "text"
            self.store.save(p)
            await self._text(p)
            return
        live = (p.native_flow and not terminal_frame and p.typing and p.seal == "open"
                and p.delivery == "pending" and hasattr(self.transport, "update_body"))
        previous, panel_at = self._flow_frames.get(p.identity.key, (None, 0)) if live else (None, 0)
        panel_only = False
        opening = None
        deferred_panel = None
        if live:
            elements = card["body"]["elements"]
            text = body_text(card)
            if (previous and flow_frame_hash(card) == flow_frame_hash(previous)
                    and elements[-1].get("element_id") == "metrics"):
                before = body_text(previous)
                if before == text and p.identity.key not in self._panel_rejected:
                    panel_only = hasattr(self.transport, "update_metrics")
                elif text != before and text.startswith(before):
                    # Changing elapsed time must not turn an append into a card
                    # replacement. Catch up on idle, or every 5s on a long stream.
                    deferred_panel = elements[-1]
                    elements[-1] = previous["body"]["elements"][-1]
            elif (text and (not p.card_id or (previous and not body_text(previous)))
                  and not p.clarify_prompt and not p.metrics.get("waiting")
                  and not any(e.get("element_id") == "long_preview_notice" for e in elements)):
                # A blank markdown component is a valid anchor for formatted
                # openings. Never cut a heading, link, fence or grapheme in half.
                opening = opening_phrase(text, formatted=p.scene_flow) if len(text) >= 32 else text
                next(e for e in elements if e.get("element_id") == "answer")["content"] = opening
        render_hash = fingerprint(card)
        structure_hash = structure_fingerprint(card)
        text_snapshot = p.body
        prompt_hash = digest(p.clarify_prompt) if p.clarify_prompt else ""
        if not p.card_id:
            if p.create_attempted:
                recover = getattr(self.transport, "recover_create", None)
                ref = await recover(route, f"{p.identity.key}:card") if recover else None
                if not ref:
                    p.delivery = "unknown"
                    p.diagnostic = "creation_receipt_required"
                    return
            else:
                p.create_attempted = True
                self.store.save(p)  # write-ahead before any external operation
                try:
                    ref = await self.transport.create(route, card, f"{p.identity.key}:card")
                except RateLimited:
                    p.create_attempted = False  # definitive non-commit
                    raise
                except Rejected:
                    p.mode = "text"
                    self.store.save(p)
                    if p.terminal:
                        await self._text(p)
                    return
            p.card_id, p.message_id = ref.card_id, ref.message_id
            p.card_created_at = self.clock()
            if not terminal_frame:
                self._live_previews.add(p.identity.key)
            trace = current_trace()
            if trace:
                trace.mark('first_card_ack')
            # An entity POST can precede a rate-limited message POST. Its
            # immutable payload, not the current desired render, owns the ACK.
            p.last_render_hash = ref.render_hash
            if ref.render_hash == render_hash:
                p.clarify_ack = prompt_hash
                p.last_structure_hash = structure_hash
                if terminal_frame:
                    p.final_ack_hash = render_hash
            self.store.save(p)
        if render_hash != p.last_render_hash or (terminal_frame and p.final_ack_hash != render_hash):
            if p.terminal and p.update_attempts >= 3:
                if p.delivery == "confirmed":
                    p.diagnostic = "body_confirmed_final_style_budget_exhausted"
                    await self._close(p)
                else:
                    # Only a hard mismatch exhausts the final-write budget.
                    # Verify the replacement before retiring the original card.
                    p.mode = "text"
                    p.diagnostic = "final_projection_mismatch_text_fallback"
                    self.store.save(p)
                    await self._text(p)
                return
            if (not terminal_frame and p.seal == "open" and p.typing and p.card_created_at > 0
                    and hasattr(self.transport, "reopen_streaming")
                    and self.clock() - max(p.card_created_at, p.stream_reopened_at) >= STREAM_RENEW_AGE_SECONDS):
                p.sequence += 1
                self.store.save(p)
                seq = await self.transport.reopen_streaming(route, ref, card, p.sequence)
                if isinstance(seq, int) and seq > p.sequence:
                    p.sequence = seq
                p.stream_reopened_at = self.clock()
                p.diagnostic = "stream_session_renewed"
                p.clarify_ack = prompt_hash
                p.last_render_hash = render_hash
                p.last_structure_hash = structure_hash
                return
            p.sequence += 1
            if p.terminal:
                p.update_attempts += 1
            self.store.save(p)
            try:
                if panel_only:
                    if not await self._patch_panel(p, ref, previous["body"]["elements"][-1], elements[-1]):
                        # Only an explicit non-commit permits the ordinary whole-card path.
                        if p.terminal:
                            return
                        p.sequence += 1
                        self.store.save(p)
                        seq = await self.transport.update(route, ref, card, p.sequence)
                        if isinstance(seq, int) and seq > p.sequence:
                            p.sequence = seq
                elif (not p.terminal and p.typing and p.last_structure_hash == structure_hash
                        and hasattr(self.transport, "update_body") and (not live or
                        (previous and body_text(card).startswith(body_text(previous))))):
                    seq = await self.transport.update_body(route, ref, body_text(card), p.sequence)
                    if isinstance(seq, int) and seq > p.sequence:
                        p.sequence = seq
                else:
                    seq = await self.transport.update(route, ref, card, p.sequence)
                    if isinstance(seq, int) and seq > p.sequence:
                        p.sequence = seq
            except StreamSessionExpired:
                if hasattr(self.transport, "reopen_streaming"):
                    p.sequence += 1
                    self.store.save(p)
                    seq = await self.transport.reopen_streaming(route, ref, card, p.sequence)
                    if isinstance(seq, int) and seq > p.sequence:
                        p.sequence = seq
                    p.stream_reopened_at = self.clock()
                    p.diagnostic = "stream_session_reopened_after_200850"
                else:
                    raise
            except RateLimited:
                if terminal_frame:
                    p.update_attempts -= 1
                raise
            except Rejected:
                if write_first:
                    # A rejected style change does not prove missing text.
                    observed = await self.transport.read(route, ref)
                    if self._verify(p, observed, p.body) is ReadbackVerdict.VERIFIED:
                        p.delivery = "confirmed"
                        if observed.closed:
                            p.seal = "closed"
                # Explicit rejection after a mismatching read-back permits a
                # single durable fallback owner. No generic exception fallback.
                if p.delivery == "confirmed":
                    p.diagnostic = "body_confirmed_final_style_pending"
                    await self._close(p)
                elif terminal_frame:
                    p.mode = "text"
                    self.store.save(p)
                    await self._text(p)
                return
            p.clarify_ack = prompt_hash
            p.last_render_hash = render_hash
            p.last_structure_hash = structure_hash
            if terminal_frame:
                p.final_ack_hash = render_hash
                self.store.save(p)
        if live:
            if deferred_panel is None:
                panel_at = self.clock()
            elif (not p.terminal and self.clock() - panel_at >= 5 and hasattr(self.transport, "update_metrics")
                  and p.identity.key not in self._panel_rejected and elements[-1] != deferred_panel):
                p.sequence += 1
                self.store.save(p)
                if await self._patch_panel(p, ref, elements[-1], deferred_panel):
                    elements[-1] = deferred_panel
                    p.last_render_hash = fingerprint(card)
                    p.last_structure_hash = structure_fingerprint(card)
                    panel_at = self.clock()
            self._flow_frames[p.identity.key] = (card, panel_at)
            if opening is not None:
                await self._flush_opening(p, ref, card)
        # A preview write can finish after the host supplied a final. Its ACK
        # belongs to the preview, even if the two bodies happen to match.
        if terminal_frame:
            if current_trace():
                current_trace().mark('final_card_ack')
            observation = await self.transport.read(route, ref)
            verdict = self._verify(p, observation, p.body, final_ack=p.final_ack_hash == render_hash)
            if verdict is ReadbackVerdict.UNVERIFIABLE:
                return await self._keep_unverified(p, observation, card)
            if verdict is not ReadbackVerdict.MISMATCH:
                p.delivery = "confirmed"
                if current_trace():
                    current_trace().mark('confirmed')
                p.seal = "closed" if observation.closed else "open"
                self.store.save(p)
                await self._close(p, card=card)
            else:
                p.delivery, p.diagnostic = "unknown", "final_readback_mismatch"
        elif text_snapshot != p.body:
            # Events arriving during I/O remain in the current Phase; next
            # coalesced flush reads them instead of restoring the old snapshot.
            p.diagnostic = "newer_snapshot_waiting"

    async def _patch_panel(self, p, ref, old, new):
        # Do not reset the reader's expanded/collapsed state on a heartbeat.
        changes = {k: new[k] for k in ("header", "elements") if new[k] != old[k]}
        if not changes:
            return True
        try:
            seq = await self.transport.update_metrics(p.identity.route, ref, changes, p.sequence)
            if isinstance(seq, int) and seq > p.sequence:
                p.sequence = seq
        except (RateLimited, StreamSessionExpired):
            raise
        except Rejected:
            self._panel_rejected.add(p.identity.key)
            return False
        return True

    async def _flush_opening(self, p, ref, card):
        """One native cumulative write under the same phase lock, with no playback timer."""
        if (p.terminal not in ("", "final") or p.clarify_prompt or p.metrics.get("waiting")
                or p.seal != "open" or p.mode != "card"):
            return
        try:
            latest = self._render(p)
        except CardBudgetExceeded:
            return
        text = body_text(latest)
        # Only the prefix actually displayed is immutable. The host may
        # revise unseen text between its first snapshot and the opening ACK.
        if (not text.startswith(body_text(card)) or text == body_text(card)
                or any(e.get("element_id") == "long_preview_notice" for e in latest["body"]["elements"])):
            return
        p.sequence += 1
        self.store.save(p)
        try:
            seq = await self.transport.update_body(p.identity.route, ref, text, p.sequence)
            if isinstance(seq, int) and seq > p.sequence:
                p.sequence = seq
        except RateLimited:
            raise
        except Rejected:
            self._flow_frames.pop(p.identity.key, None)
            return
        # The ACK is for a preview only, including when the final raced it.
        next(e for e in card["body"]["elements"] if e.get("element_id") == "answer")["content"] = text
        p.last_render_hash = fingerprint(card)

    async def _keep_unverified(self, p, observation, card):
        p.delivery = "attention"
        p.seal = "closed" if observation.closed else "open"
        self.store.save(p)
        await self._attention_close(p, card=card)

    async def _attention_close(self, p, *, card=None):
        # Never render a retirement notice or an oversized body on this path.
        if not p.needs_attention_close:
            return
        reason = p.diagnostic
        p.attention_close_attempts += 1
        self.store.save(p)
        try:
            if p.mode == "cards" or p.preview_retired:
                await self._close_retained_parts(p)
            else:
                await self._close(p, card=card, preserve=p.mode == "text")
        except RateLimited as exc:
            p.retry_after = self.clock() + exc.retry_after
        except Unavailable:
            p.seal = "unknown"
            p.attention_close_attempts = 3
        finally:
            p.diagnostic = reason
            if p.seal != "closed":
                p.retry_after = max(p.retry_after, self.clock() + 2 ** p.attention_close_attempts)
            self.store.save(p)

    async def _close(self, p: Phase, *, card=None, preserve=False):
        if p.seal == "closed" or not p.card_id:
            return
        if card is None and not preserve:
            try:
                card = self._render(p)
            except CardBudgetExceeded:
                # A recovered oversized body can only be sealed via settings.
                pass
        prior_seal = p.seal
        p.sequence += 1
        p.seal = "unknown"
        self.store.save(p)
        try:
            ref = Ref(p.card_id, p.message_id, kept_projection_hash=p.kept_projection_hash)
            seq = await self.transport.close(p.identity.route, ref, p.sequence, card=card)
            if isinstance(seq, int) and seq > p.sequence:
                p.sequence = seq
            p.seal = "closed"
        except RateLimited:
            p.seal = prior_seal
            raise
        except (UnknownOutcome, Rejected):
            # Closure trouble must not revoke already verified final content
            # or trigger a second copy of that content.
            p.diagnostic = "body_confirmed_close_pending"

    def _part_card(self, p, text, index, total):
        # Only an existing stream needs a final open frame. New messages
        # request static cards and still have their closure checked on read.
        seal = "open" if index == 0 and p.card_id else "closed"
        frame = replace(p, body=text, mode="card", seal=seal)
        return self._render(frame, part_index=index + 1, part_total=total)

    def _plan_cards(self, p):
        # JSON escaping and the final KPI panel also consume the byte budget.
        # Freeze the numbering only after every frame fits, before any I/O.
        for limit in (18_000, 9_000, 3_600):
            texts = card_chunks(p.body, limit)
            try:
                cards = [self._part_card(p, text, i, len(texts)) for i, text in enumerate(texts)]
            except CardBudgetExceeded:
                continue
            p.parts = [dict(text=text, attempted=False, card_id="", message_id="",
                            sequence=0, verified=False, sealed=False) for text in texts]
            if p.card_id and p.parts:
                p.parts[0].update(card_id=p.card_id, message_id=p.message_id, sequence=p.sequence)
            self.store.save(p)
            return cards
        raise CardBudgetExceeded("continuation card exceeds project budget")

    async def _write_part(self, p, i, part, card):
        route = p.identity.route
        key = f"{p.identity.key}:card:{i}:{p.content_hash}"
        if part["attempted"]:
            if part["card_id"]:
                return Ref(part["card_id"], part["message_id"])
            recover = getattr(self.transport, "recover_create", None)
            ref = await recover(route, key) if recover else None
            if not ref:
                raise UnknownOutcome("continuation receipt required")
        else:
            # A bound, unwritten first part is the original streamed preview.
            if part["card_id"]:
                part["sequence"] = max(part["sequence"], p.sequence if i == 0 else 0) + 1
                if i == 0:
                    p.sequence = part["sequence"]
            part["attempted"] = True
            self.store.save(p)
            try:
                if part["card_id"]:
                    ref = Ref(part["card_id"], part["message_id"])
                    seq = await self.transport.update(route, ref, card, part["sequence"])
                    if isinstance(seq, int) and seq > part["sequence"]:
                        part["sequence"] = seq
                        if i == 0:
                            p.sequence = seq
                    part["ack_hash"] = fingerprint(card)
                    self.store.save(p)
                    return ref
                ref = await self.transport.create(route, card, key)
            except RateLimited:
                part["attempted"] = False
                raise
        part.update(card_id=ref.card_id, message_id=ref.message_id, ack_hash=ref.render_hash)
        if i == 0:
            p.card_id, p.message_id, p.create_attempted = ref.card_id, ref.message_id, True
        if ref.render_hash != fingerprint(card):
            # Bind the original card first. Repair it in place, never POST a
            # second message for an entity carrying another snapshot.
            part["attempted"] = False
            self.store.save(p)
            return await self._write_part(p, i, part, card)
        self.store.save(p)
        return ref

    async def _seal_part(self, p, i, part, card):
        ref = Ref(part["card_id"], part["message_id"], kept_projection_hash=part.get("projection_hash", ""))
        seq = max(part["sequence"], p.sequence if i == 0 else 0) + 1
        part["sequence"] = seq
        if i == 0:
            p.sequence = seq
        self.store.save(p)
        try:
            actual = await self.transport.close(p.identity.route, ref, seq, card=card)
        except RateLimited as exc:
            p.retry_after = self.clock() + exc.retry_after
        except (Rejected, UnknownOutcome):
            pass
        else:
            if isinstance(actual, int) and actual > seq:
                part["sequence"] = actual
                if i == 0:
                    p.sequence = actual
            part["sealed"] = True
        self.store.save(p)

    async def _close_retained_parts(self, p):
        # A mixed card/text reply keeps its original part numbering. Never
        # substitute the complete answer or a retirement notice on these cards.
        retained = [(i, part) for i, part in enumerate(p.parts) if part.get("card_id")]
        for i, part in retained:
            if not part["sealed"]:
                card = self._part_card(p, part["text"], i, part.get("total", len(p.parts)))
                await self._seal_part(p, i, part, card)
        p.seal = "closed" if all(part["sealed"] for _, part in retained) else "unknown"

    async def _cards(self, p: Phase):
        cards = None
        if not p.parts:
            try:
                cards = self._plan_cards(p)
            except CardBudgetExceeded:
                return await self._remaining_text(p, 0)
        if not p.parts:
            p.delivery, p.diagnostic = "attention", "no_final_text"
            return
        route = p.identity.route
        for i, part in enumerate(p.parts):
            if part["verified"] and part["sealed"]:
                continue
            try:
                card = cards[i] if cards else self._part_card(p, part["text"], i, len(p.parts))
            except CardBudgetExceeded:
                if part["attempted"]:
                    raise UnknownOutcome("cannot reconstruct bound part")
                return await self._remaining_text(p, i)
            if part["verified"]:
                # A close ACK may have been lost. Only inspect closure, never
                # re-validate or resend settled content.
                ref = Ref(part["card_id"], part["message_id"])
                try:
                    closure = await self.transport.read(route, ref)
                except RateLimited as exc:
                    p.retry_after = self.clock() + exc.retry_after
                    continue
                except (Rejected, UnknownOutcome):
                    continue
                if closure.route != route:
                    raise Conflict("closure read-back belongs to another route")
                part["sealed"] = closure.closed
            else:
                try:
                    ref = await self._write_part(p, i, part, card)
                except RateLimited:
                    raise
                except Rejected:
                    return await self._remaining_text(p, i)
                observed = await self.transport.read(route, ref)
                verdict = self._verify(p, observed, part["text"],
                                       final_ack=part.get("ack_hash") == fingerprint(card))
                if verdict is ReadbackVerdict.MISMATCH:
                    if i == 0 and p.update_attempts < 3:
                        p.update_attempts += 1
                        part["ack_hash"] = ""
                        part["attempted"] = False
                    p.delivery, p.diagnostic = "unknown", "part_readback_mismatch"
                    return
                if verdict in (ReadbackVerdict.UNVERIFIABLE, ReadbackVerdict.PROJECTION_UNCERTAIN):
                    part["projection_hash"] = digest(part["ack_hash"] + observed.body)
                    part["diagnostic"] = p.diagnostic
                if verdict is ReadbackVerdict.UNVERIFIABLE:
                    p.delivery = "attention"
                    part["sealed"] = observed.closed
                    p.seal = "unknown"
                    self.store.save(p)
                    return await self._attention_close(p)
                part["verified"], part["sealed"] = True, observed.closed
            if not part["sealed"]:
                await self._seal_part(p, i, part, card)
            self.store.save(p)
        if not all(part["sealed"] for part in p.parts):
            p.delivery, p.seal, p.diagnostic = "unknown", "unknown", "part_seal_pending"
            return
        p.delivery, p.seal = "confirmed", "closed"
        p.diagnostic = next((part["diagnostic"] for part in p.parts if part.get("diagnostic")),
                            "multi_card_continuation_confirmed")
        self.store.save(p)

    async def _remaining_text(self, p, index):
        """Keep the settled card prefix and send only the rejected suffix."""
        if index:
            p.preview_retired = True
            for part in p.parts[:index]:
                part["total"] = len(p.parts)
            p.seal = "closed" if all(part["sealed"] for part in p.parts[:index]) else "unknown"
            remainder = "".join(part["text"] for part in p.parts[index:])
            p.parts[index:] = [dict(text=text, attempted=False, message_id="", verified=False)
                               for text in chunks(remainder)]
        else:
            p.parts = []
        p.mode = "text"
        self.store.save(p)
        await self._text(p)

    async def _text(self, p: Phase):
        # A text handoff is committed only after every replacement part
        # has an identity-checked, exact readback. Keep the preview until then.
        if not p.parts:
            p.parts = [{"text": text, "attempted": False, "message_id": "", "verified": False}
                       for text in chunks(p.body)]
            self.store.save(p)
        if not p.parts:
            p.delivery = "attention"
            p.diagnostic = "no_final_text"
            return
        for i, part in enumerate(p.parts):
            if part["verified"]:
                continue
            if not part["message_id"]:
                if part["attempted"]:
                    recover = getattr(self.transport, "recover_text", None)
                    if recover:
                        part["message_id"] = await recover(p.identity.route, f"{p.identity.key}:text:{i}:{p.content_hash}") or ""
                    if part["message_id"]:
                        self.store.save(p)
                    else:
                        p.delivery, p.diagnostic = "unknown", "text_receipt_required"
                        return
                if not part["message_id"]:
                    part["attempted"] = True
                    self.store.save(p)
                    try:
                        part["message_id"] = await self.transport.send_text(
                            p.identity.route, part["text"], f"{p.identity.key}:text:{i}:{p.content_hash}")
                    except RateLimited:
                        part["attempted"] = False
                        raise
                    except Rejected:
                        p.delivery, p.diagnostic = "attention", "text_rejected"
                        await self._attention_close(p)
                        return
                    self.store.save(p)
            observation = await self.transport.read_text(p.identity.route, part["message_id"])
            if self._verify(p, observation, part["text"]) is not ReadbackVerdict.VERIFIED:
                p.delivery, p.diagnostic = "attention", "text_readback_mismatch"
                await self._attention_close(p)
                return
            part["verified"] = True
            self.store.save(p)
        # Every text part is settled. A cosmetic retirement failure must
        # never put the body back into the send queue.
        p.delivery = "confirmed"
        if p.preview_retired and any(part.get("card_id") for part in p.parts):
            return await self._close_retained_parts(p)
        if not p.card_id or (p.seal == "closed" and p.preview_retired):
            p.seal = "closed"
            return
        en = p.header.get("locale") == "en"
        if en:
            notice = "Full reply sent as text." if p.terminal == "final" else "Partial reply sent as text."
        else:
            notice = "完整答复改用分段文本发送。" if p.terminal == "final" else "已生成的部分改用文本发送。"
        card = self._render(replace(p, body=notice))
        if not p.preview_retired:
            p.sequence += 1
            self.store.save(p)
            try:
                seq = await self.transport.update(p.identity.route, Ref(p.card_id, p.message_id), card, p.sequence)
            except RateLimited:
                raise
            except Rejected:
                p.diagnostic = "text_confirmed_preview_retirement_rejected"
                await self._close(p, card=card)
                return
            if isinstance(seq, int) and seq > p.sequence:
                p.sequence = seq
            p.preview_retired = True
            self.store.save(p)
        await self._close(p, card=card)

    async def adopt_card_receipt(self, key: str, ref: Ref):
        """Explicit reconciliation, never guessed from another chat's cache."""
        p = self.phases[key]
        observation = await self.transport.read(p.identity.route, ref)
        if self._verify(p, observation, p.body) is not ReadbackVerdict.VERIFIED:
            raise Conflict("candidate receipt does not match exact current content")
        p.card_id, p.message_id = ref.card_id, ref.message_id
        p.last_render_hash, p.final_ack_hash, p.kept_projection_hash = ref.render_hash, "", ""
        p.seal = "closed" if observation.closed else "open"
        p.delivery = "confirmed" if p.terminal else "pending"
        self.store.save(p)


class Coalescer:
    """One in-flight write + one latest state, terminal wakes the throttle."""
    def __init__(self, write, interval: float = 0.25):
        self.write, self.interval = write, interval
        self.task = None
        self.pending = False
        self.terminal = False
        self.closed = False
        self.wake = asyncio.Event()
        self.scheduled = self.writes = self.coalesced = 0

    def schedule(self, *, terminal: bool = False, immediate: bool = False):
        if self.closed:
            return
        self.scheduled += 1
        if self.pending or (self.task and not self.task.done()):
            self.coalesced += 1
        self.pending = True
        self.terminal |= terminal
        if terminal or immediate:
            self.wake.set()
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self._run())

    async def _run(self):
        while self.pending:
            if not self.terminal and not self.wake.is_set():
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout=self.interval)
                except asyncio.TimeoutError:
                    pass
            self.pending = False
            self.wake.clear()
            await self.write()
            self.writes += 1
            if self.terminal and not self.pending:
                self.closed = True

    async def drain(self):
        if self.task:
            # A host cleanup timeout must not cancel an in-flight SDK write.
            # Its ACK belongs to this durable writer, not to the waiting task.
            await asyncio.shield(self.task)
