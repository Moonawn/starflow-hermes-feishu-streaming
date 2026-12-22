"""Native session controls. Cards carry opaque, expiring, owner-bound actions."""
from __future__ import annotations

import asyncio
from dataclasses import replace
from functools import wraps
import secrets
import json
import re
import time

from .headers import SCENES, STYLE_ALIASES, STYLE_LABELS, column, header_choice
from .model import Conflict, FOOTER_COMPACT, FOOTER_DEFAULT, Route, digest
from .render import safe_tool_label, disclosure, literal, md
from .transport import Ref, Rejected, Unavailable, UnknownOutcome, RateLimited


FOOTER_LABELS = {FOOTER_DEFAULT: "完整", FOOTER_COMPACT: "精简"}


def button(label, nonce, *, disabled=False, primary=False, disabled_tip="当前会话执行中，请等待结束或另开话题"):
    return {"tag": "button", "text": {"tag": "plain_text", "content": label[:100]},
            "type": "primary" if primary else "default", "size": "small", "width": "fill",
            "disabled": disabled, "disabled_tips": {"tag": "plain_text", "content": disabled_tip},
            "behaviors": [{"type": "callback", "value": {"moonawn_action": nonce}}]}


def button_row(*buttons):
    return {"tag": "column_set", "flex_mode": "none", "horizontal_spacing": "6px",
            "columns": [column([item], 1) for item in buttons]}


def panel_card(rows, current, actions, *, busy=False, typing=True, motion=True, notice="",
               header_style="galaxy", footer=FOOTER_DEFAULT):
    """Render the native session picker and keep display preferences behind one disclosure."""
    current_row = next((row for row in rows if str(row.get("id")) == current), {})
    title = literal(safe_tool_label(current_row.get("title") or "未命名会话"))
    current_line = f"<font color='grey'>当前</font>  **{title}**"
    if busy:
        current_line += "  <text_tag color='blue'>执行中</text_tag>"
    elements = [{"tag": "markdown", "element_id": "session_current", "text_size": "normal_v2",
                 "content": current_line}]
    if notice:
        elements.append({**md(literal(notice)), "element_id": "session_notice"})
    options = [{"text": {"tag": "plain_text", "content": safe_tool_label(row.get("title") or f"未命名会话 {i+1}")},
                "value": actions[f"switch:{i}"]} for i, row in enumerate(rows) if str(row["id"]) != current]
    if options:
        elements.append({"tag": "select_static", "element_id": "session_history", "width": "fill",
                         "placeholder": {"tag": "plain_text",
                                         "content": "执行结束后可切换" if busy else f"切换会话 · {len(options)} 个可选"},
                         "disabled": busy, "options": options,
                         "behaviors": [{"type": "callback", "value": {"moonawn_action": "pick_session"}}]})
    elements.append(button_row(button("另开话题", actions["topic"], primary=True),
                               button("新建会话", actions["new"], disabled=busy),
                               button("刷新", actions["refresh"])))
    toggles = [button("打字机 · " + ("开" if typing else "关"), actions["typing"])]
    if "motion" in actions:
        toggles.append(button("状态动效 · " + ("开" if motion else "关"), actions["motion"]))
    settings = [button_row(*toggles)]
    if "footer:" + FOOTER_DEFAULT in actions:
        settings.append(button_row(*(button("状态栏 · " + label, actions["footer:" + density], primary=density == footer)
                                     for density, label in FOOTER_LABELS.items())))
        settings.append(md("精简状态栏显示轮次、耗时和 Token。展开可查看模型、缓存和均速。"))
    if "style:galaxy" in actions:
        choices = [button(label, actions["style:" + slug], primary=slug == header_style)
                   for slug, label in STYLE_LABELS.items() if slug != "galaxy"]
        settings.extend(button_row(*choices[i:i+2]) for i in range(0, len(choices), 2))
        settings.append(button("恢复原版星系", actions["style:galaxy"]))
    settings.append(md("切换只影响本话题。显示偏好从下次答复生效。仅发起人可操作，面板 15 分钟有效。"))
    settings.append(disclosure('统计口径', [md(
        'Think 表示模型请求等待、思考与生成的可观测区间，不是纯思考计时，也不展示推理原文。\n'
        'Token 总量 = 本轮输入 + 输出；输入包含缓存，输出包含推理，子项不重复相加。\n'
        '缓存命中 = 本轮缓存读取 ÷ 本轮输入；缓存计数的 0 表示 Hermes 记录的零值。\n'
        '最近请求输入与累计用量分开；上限来自原生配置，不代表实时上下文占用。\n'
        '耗时计至执行结束，不含入站排队与投递确认；均速包含工具等待，不等于模型解码速率。\n'
        '预计时间只在运行中有足够历史样本时显示。')], element_id='metrics_help'))
    label = "星流 · 星轨" if header_style == "starflow" else STYLE_LABELS.get(header_style, "原版星系")
    elements.append(disclosure("显示设置 · " + label,
                               settings, element_id="display_settings"))
    return {"schema": "2.0", "config": {"update_multi": True, "streaming_mode": False,
            "enable_forward": False, "summary": {"content": "Hermes 会话工作台"}},
            "body": {"padding": "10px 12px 8px 12px", "vertical_spacing": "4px", "elements": elements}}


class ControlService:
    def __init__(self, adapter, store, transport, *, clock=time.time):
        self.adapter, self.store, self.transport, self.clock = adapter, store, transport, clock
        self.lock = asyncio.Lock()
        self.style_lock = asyncio.Lock()
        self.closed = False
        self._showing = set()

    async def close(self):
        self.closed = True
        async with self.lock:
            pass
        if self._showing:
            await asyncio.gather(*list(self._showing))

    @property
    def host(self):
        return getattr(self.adapter, "gateway_runner", None) or getattr(getattr(self.adapter, "_message_handler", None), "__self__", None)

    def pref_key(self, source, kind="typing"):
        if kind not in {"typing", "motion"}:
            raise ValueError("unknown display preference")
        return kind + ":" + digest("\0".join((self.adapter._moonawn_profile, str(source.chat_id), str(source.user_id))))

    def typing(self, source):
        return (self.store.operation(self.pref_key(source)) or {}).get("enabled", True)

    def motion(self, source):
        return (self.store.operation(self.pref_key(source, "motion")) or {}).get("enabled", True)

    def topic_pref_key(self, source, kind):
        scope = (self.adapter._moonawn_profile, str(source.chat_id), str(source.user_id),
                 str(getattr(source, "thread_id", "") or ""))
        return kind + ":" + digest(json.dumps(scope))

    def header(self, source):
        return self.store.operation(self.topic_pref_key(source, "header")) or {}

    def footer(self, source):
        density = (self.store.operation(self.topic_pref_key(source, "footer")) or {}).get("density")
        return FOOTER_COMPACT if density == FOOTER_COMPACT else FOOTER_DEFAULT

    def display_snapshot(self, source):
        header = self.header(source)
        if self.footer(source) == FOOTER_COMPACT:
            return {**header, "footer": FOOTER_COMPACT}
        return header

    async def set_header(self, source, choice, title=None):
        from .activity_asset import prepare_theme
        choice = STYLE_ALIASES.get(choice, choice)
        slug = next((s for s, label in STYLE_LABELS.items() if choice in (s, label)), None)
        if slug is None:
            return "可选卡头：" + "、".join(STYLE_LABELS.values())
        if title is not None and (len(title) > 24 or not title.isprintable() or slug == "galaxy"):
            return "自选风格支持 1 至 24 字的单行标题。"
        async with self.style_lock:
            if slug == "galaxy":
                header = {}
            else:
                images = await prepare_theme(self.store, self.transport.wire, self.transport.binding, slug)
                if not images.get("png") or not images.get("gif"):
                    return "飞书暂未确认两份卡头素材，当前设置已保留。请稍后重试。"
                old = self.header(source)
                header = {"style": slug, **images,
                          "title": old.get("title", "") if title is None else "" if title == "-" else title}
                if slug in SCENES:
                    header.update(style="starflow", edition=slug)
            self.store.save_operation(self.topic_pref_key(source, "header"), header)
        return "已选「" + STYLE_LABELS[slug] + "」，从本话题下一条答复生效。"

    async def normalized(self, source):
        return await asyncio.to_thread(self.host._normalize_source_for_session_key, source)

    def busy(self, source):
        key = self.host._session_key_for_source(source)
        active = getattr(self.adapter, "_active_sessions", {})
        tasks = getattr(self.adapter, "_session_tasks", {})
        return key in active and tasks.get(key) is not asyncio.current_task()

    def route(self, source, anchor):
        key = self.host._session_key_for_source(source)
        return self.adapter._moonawn_scope(source, key, anchor, anchor).route

    async def listing(self, source):
        if hasattr(self.host, "persistence"):
            # The v1 host owns scoping, ranking, and row-level visibility.
            # Never widen a failed or empty native query via the legacy DB.
            if self.host.persistence is None:
                raise Unavailable("native session history unavailable")
            current = await self.host.async_session_store.get_or_create_session(source)
            rows, cross_origin, _ = await self.host._resume_listing_rows(
                source, self.host._session_key_for_source(source), allow_all=False,
                include_unnamed=True, search_query=None)
            if cross_origin:
                raise Conflict("unexpected cross-origin listing")
            return str(current.session_id), rows[:10]
        if not getattr(self.host, "_session_db", None):
            raise Unavailable("native session history unavailable")
        from hermes_cli.session_listing import query_session_listing
        current = await self.host.async_session_store.get_or_create_session(source)
        rows = await asyncio.to_thread(
            query_session_listing, getattr(self.host._session_db, "_db", self.host._session_db),
            source=source.platform.value, session_key=self.host._session_key_for_source(source),
            current_session_id=current.session_id, include_current_session=True,
            include_all_sources=False, include_unnamed=True, search_query=None, limit=10, exclude_sources=["tool"])
        rows = [r for r in rows if await self.host._resume_row_visible(source, r, allow_all=False)]
        return str(current.session_id), rows[:10]

    async def persisted_owner(self, source, target):
        """Prove an inactive Feishu origin from its full native persisted row.

        Hermes 0.22.1's legacy user_id-only fallback rejects every inactive
        alt-keyed Feishu user, even when origin_json and session_key exist.
        Missing, legacy or inconsistent proof must still fail closed.
        """
        from gateway.session import SessionSource
        try:
            if getattr(source.platform, "value", None) != "feishu":
                return False
            row = await self.host._session_db.get_session(target) or {}
            raw = json.loads(row.get("origin_json") or "null")
            if not isinstance(raw, dict):
                return False
            origin = SessionSource.from_dict(raw)
            key = self.host._session_key_for_source(source)
            return bool(row.get("id") == target and row.get("source") == "feishu"
                and row.get("session_key") == key == self.host._session_key_for_source(origin)
                and row.get("user_id") == source.user_id == origin.user_id
                and source.user_id and source.user_id_alt and source.user_id_alt == origin.user_id_alt
                and row.get("chat_id") == source.chat_id == origin.chat_id
                and (row.get("thread_id") or "") == (source.thread_id or "") == (origin.thread_id or "")
                and self.host._same_origin_chat(source, origin))
        except (AttributeError, TypeError, ValueError, KeyError):
            return False

    async def show(self, source, anchor, *, notice=""):
        if self.closed:
            raise Unavailable("controls are shutting down")
        done = asyncio.get_running_loop().create_future()
        self._showing.add(done)
        try:
            return await self._show(source, anchor, notice=notice)
        finally:
            done.set_result(None)
            self._showing.discard(done)

    async def _show(self, source, anchor, *, notice="", replace_page=None):
        source = await self.normalized(source)
        if not source.user_id or not anchor:
            raise Conflict("session panel requires explicit actor and anchor")
        current, rows = await self.listing(source)
        panel = secrets.token_urlsafe(18)
        state = {"source": source.to_dict(), "expected": current, "anchor": anchor,
                 "profile": self.adapter._moonawn_profile, "message_id": "", "expires_at": self.clock() + 900}
        records = {"panel:" + panel: state}
        actions = {}
        values = [(name, "") for name in ("new", "topic", "refresh", "typing", "motion")]
        values += [("footer:" + density, density) for density in FOOTER_LABELS]
        values += [("style:" + slug, slug) for slug in STYLE_LABELS]
        values += [(f"switch:{i}", str(row["id"])) for i, row in enumerate(rows) if str(row["id"]) != current]
        for name, target in values:
            nonce = secrets.token_urlsafe(24)
            actions[name] = nonce
            records["control:" + nonce] = {"panel": panel, "action": name.split(":")[0],
                "target": target, "state": "ready", "expires_at": state["expires_at"]}
        card = panel_card(rows, current, actions, busy=self.busy(source), typing=self.typing(source),
                          motion=self.motion(source), notice=notice, header_style=header_choice(self.header(source)),
                          footer=self.footer(source))
        route = self.route(source, anchor)
        if replace_page is not None:
            previous_id, previous = replace_page
            ref = Ref(previous["card_id"], previous["message_id"])
            sequence = previous.get("sequence", 0) + 1
            # Publish the new nonces before PUT. If its ACK is lost they still
            # work on the updated card; old callbacks cannot act on a newer view.
            state.update(card_id=ref.card_id, message_id=ref.message_id, sequence=sequence)
            records["panel:" + previous_id] = dict(previous, superseded=True)
            self.store.save_operations(records)
            try:
                await self.transport.update(route, ref, card, sequence)
            except (Rejected, Unavailable, RateLimited):
                self.store.save_operations({"panel:" + previous_id: dict(previous, sequence=sequence),
                                            "panel:" + panel: dict(state, superseded=True)})
                raise
            return ref
        self.store.save_operations(records)
        ref = await self.transport.create(route, card, "panel-send:" + panel)
        state.update(message_id=ref.message_id, card_id=ref.card_id, sequence=0)
        self.store.save_operation("panel:" + panel, state)
        return ref

    def _authorized_owner(self, operator, source):
        open_id = getattr(operator, "open_id", None)
        if not isinstance(open_id, str) or not open_id.strip():
            return False
        check = getattr(self.adapter, "_moonawn_card_acl", None)
        if check is None:
            legacy = getattr(self.adapter, "_is_interactive_operator_authorized", None)
            return open_id == source["user_id"] and callable(legacy) and legacy(open_id) is True
        # The official sender profile prefers the tenant id and falls back to
        # the open id. An admin who did not open this panel still cannot use it.
        user_id = getattr(operator, "user_id", "") or ""
        union_id = getattr(operator, "union_id", "") or ""
        if not source.get("user_id") or source["user_id"] not in (open_id, user_id):
            return False
        if source.get("user_id_alt") and union_id and source["user_id_alt"] != union_id:
            return False
        return check(open_id, user_id=user_id, union_id=union_id, chat_id=source["chat_id"]) is True

    def validate(self, data):
        event, header = getattr(data, "event", None), getattr(data, "header", None)
        action = getattr(event, "action", None)
        value = getattr(action, "value", {})
        nonce = value.get("moonawn_action") if isinstance(value, dict) else None
        picking = nonce == "pick_session"
        if picking:
            if getattr(action, "tag", None) != "select_static":
                raise Conflict("invalid picker")
            nonce = getattr(action, "option", None)
        if not isinstance(nonce, str) or len(nonce) > 100:
            raise Conflict("invalid control")
        op = self.store.operation("control:" + nonce)
        panel = self.store.operation("panel:" + op["panel"]) if op else None
        context, operator = getattr(event, "context", None), getattr(event, "operator", None)
        if (not panel or (picking and op["action"] != "switch") or panel["profile"] != self.adapter._moonawn_profile
                or not getattr(header, "event_id", None) or getattr(header, "app_id", None) != self.adapter._app_id
                or not panel["message_id"] or getattr(context, "open_message_id", None) != panel["message_id"]
                or getattr(context, "open_chat_id", None) != panel["source"]["chat_id"]
                or not self._authorized_owner(operator, panel["source"])):
            raise Conflict("control identity mismatch")
        return nonce, op, panel

    async def notice(self, panel, text, key):
        from gateway.session import SessionSource
        source = SessionSource.from_dict(panel["source"])
        await self.transport._send(self.route(source, panel["message_id"]), "text", {"text": text}, "control-notice:" + key)

    async def callback(self, data):
        # The native SDK handler already ACKs promptly and schedules this coroutine.
        async with self.lock:
            if self.closed:
                return
            try:
                nonce, op, panel = self.validate(data)
            except Conflict:
                return  # never reflect somebody else's private panel to a caller
            if panel.get("superseded"):
                return
            if panel["expires_at"] <= self.clock():
                await self.notice(panel, "会话面板已过期，请重新打开会话面板。", nonce + ":expired")
                return
            if op["state"] != "ready":
                await self.notice(panel, "该操作已提交，请刷新会话列表查看当前状态。", nonce + ":duplicate")
                return
            op["state"] = "dispatching"
            self.store.save_operation("control:" + nonce, op)
            from gateway.session import SessionSource
            from gateway.platforms.base import MessageEvent
            source = await self.normalized(SessionSource.from_dict(panel["source"]))
            try:
                if op["action"] in {"new", "switch"}:
                    await self.guard(source, panel, op)
                    command = "/new" if op["action"] == "new" else "/resume " + op["target"]
                    event = MessageEvent(text=command, source=source, user_id=source.user_id,
                        message_id="moonawn:" + str(data.header.event_id), reply_anchor_override=panel["message_id"],
                        metadata={"moonawn_control": nonce}, internal=False, allow_gateway_control=True)
                    # Native admission/authorization and the command's own ownership
                    # checks remain authoritative. A second guard runs at execution.
                    await self.adapter._handle_message_with_guards(event)
                elif op["action"] == "topic":
                    root, thread, anchor = await self.transport.create_topic(self.route(source, panel["message_id"]), "独立会话", "topic:" + nonce)
                    target = replace(source, thread_id=thread, message_id=anchor)
                    await self.show(target, anchor, notice="独立话题已建立。在此话题继续发消息，原会话仍可执行。")
                elif op["action"] in {"typing", "motion", "style", "footer", "refresh"}:
                    notice = ""
                    if op["action"] == "style":
                        notice = await self.set_header(source, op["target"])
                    elif op["action"] == "footer":
                        density = op["target"]
                        if density not in FOOTER_LABELS:
                            raise Conflict("unsupported footer density")
                        self.store.save_operation(self.topic_pref_key(source, "footer"), {"density": density})
                        notice = "状态栏已设为「" + FOOTER_LABELS[density] + "」，从本话题下一条答复生效。"
                    elif op["action"] in {"typing", "motion"}:
                        typing = op["action"] == "typing"
                        enabled = not (self.typing(source) if typing else self.motion(source))
                        self.store.save_operation(self.pref_key(source, op["action"]), {"enabled": enabled})
                        notice = ("打字机" if typing else "状态动效") + ("已开启" if enabled else "已关闭")
                    if panel.get("card_id"):
                        await self._show(source, panel["anchor"], notice=notice, replace_page=(op["panel"], panel))
                    else:
                        await self.show(source, panel["message_id"], notice=notice)
                else:
                    raise Conflict("unsupported control")
                latest = self.store.operation("control:" + nonce)
                op = latest if latest and latest["state"] in {"executing", "executed"} else dict(op, state="submitted")
            except Conflict:
                op["state"] = "refused"
                await self.notice(panel, "当前会话已变化或仍在执行。请刷新列表；需要并行时选择另开独立话题。", nonce)
            except (Unavailable, Rejected):
                op["state"] = "refused"
                await self.notice(panel, "当前群聊、权限或接口不支持此操作。原会话保持原状，请刷新会话面板查看。", nonce)
            except (UnknownOutcome, RateLimited):
                op["state"] = "unknown"
                await self.notice(panel, "操作回执暂未确认，请先检查话题和会话列表，避免重复创建。", nonce)
            finally:
                self.store.save_operation("control:" + nonce, op)

    async def guard(self, source, panel, op):
        if panel["expires_at"] <= self.clock() or self.busy(source):
            raise Conflict("expired or busy")
        entry = await self.host.async_session_store.get_or_create_session(source)
        if str(entry.session_id) != panel["expected"] or self.busy(source):
            raise Conflict("stale session binding")
        if op["action"] == "switch" and not await self.host._resume_target_allowed(source, op["target"], allow_override=False):
            raise Conflict("session is not visible to this origin")
        if self.busy(source):
            raise Conflict("session became busy during permission lookup")
        if op["action"] == "switch" and not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", op["target"]):
            raise Conflict("invalid native session identifier")


def install_feature_hooks(turn_runner, session_class, busy_class=None):
    from .plugin import _dispatch, check_signature
    wire = turn_runner._wire_turn_agent_callbacks
    unified = not hasattr(session_class, "_handle_sessions_command")
    panel_handler = "_handle_resume_command" if unified else "_handle_sessions_command"
    if unified:
        check_signature(session_class._resume_listing_rows,
                        {"source", "session_key", "allow_all", "include_unnamed", "search_query"})
    originals = {name: getattr(session_class, name) for name in
                 dict.fromkeys((panel_handler, "_handle_reset_command", "_handle_resume_command"))}
    original_allowed = session_class._resume_target_allowed
    check_signature(original_allowed, {"source", "target_id", "allow_override"})
    check_signature(session_class._same_origin_chat, {"current", "origin"})
    check_signature(wire, {"agent", "turn_route", "reasoning_config", "stream_delta_cb", "interim_assistant_cb", "want_interim_messages"})
    for original in originals.values():
        check_signature(original, {"event"})
    original_busy = busy_class._dispatch_busy_slash_command if busy_class else None
    if original_busy:
        check_signature(original_busy, {"event", "cmd_def", "quick_key", "source"})

    panel_command = "/resume" if unified else "/sessions"

    def wants_panel(event):
        if not unified:
            return True
        raw = (getattr(event, "text", "") or "").strip().split(maxsplit=1)
        return bool(raw and raw[0].lower() == "/resume")

    async def busy_panel(self, event, cmd_def, quick_key, source):
        adapter = self._delivery_adapter_for(source)
        controls = getattr(adapter, "_moonawn_controls", None)
        if (controls and cmd_def.name == ("resume" if unified else "sessions")
                and wants_panel(event) and (unified or event.get_command() == "sessions")
                and not event.get_command_args().strip() and event.allow_gateway_control
                and quick_key == self._session_key_for_source(source)):
            # Admission and slash ACL already ran upstream. Recheck the ACL at
            # this scoped read-only entry; never dispatch /new or /resume here.
            denied = (await self._slash_access_reply(source, "resume", "") if unified
                      else self._check_slash_access(source, "sessions"))
            if denied is not None:
                return denied
            async with self._async_profile_scope_for_source(source):
                return await getattr(self, panel_handler)(event)
        return await original_busy(self, event, cmd_def, quick_key, source)

    @wraps(wire)
    def observed(self, agent, *args, **kwargs):
        result = wire(self, agent, *args, **kwargs)
        dispatch = _dispatch.get()
        native_context = getattr(self, "_ctx", None)
        if (dispatch and dispatch.consumer and not dispatch.native_only
                and getattr(native_context, "session_key", None) == dispatch.scope.session_key):
            dispatch.consumer.observe_agent(agent)
        return result

    def wrap_command(name, original):
        @wraps(original)
        async def command(self, event):
            adapter = self._delivery_adapter_for(event.source)
            controls = getattr(adapter, "_moonawn_controls", None)
            if not controls:
                return await original(self, event)
            nonce = (event.metadata or {}).get("moonawn_control")
            if nonce:
                op = controls.store.operation("control:" + nonce)
                panel = controls.store.operation("panel:" + op["panel"]) if op else None
                expected_action = "new" if name == "_handle_reset_command" else "switch"
                if (not panel or op["state"] not in {"dispatching", "submitted"} or op["action"] != expected_action
                        or panel["profile"] != adapter._moonawn_profile
                        or event.source.to_dict() != panel["source"]):
                    return f"会话操作已失效，请重新打开 {panel_command}。"
                # A delayed background command must not switch a newer session.
                try:
                    await controls.guard(event.source, panel, op)
                except Conflict:
                    return "当前会话正在执行或已变化，请刷新列表或另开话题。"
                op["state"] = "executing"
                controls.store.save_operation("control:" + nonce, op)
                result = await original(self, event)
                op["state"] = "executed"
                controls.store.save_operation("control:" + nonce, op)
                current = await self.async_session_store.get_or_create_session(event.source)
                changed = (str(current.session_id) != panel["expected"] if op["action"] == "new"
                           else str(current.session_id) == op["target"])
                if not changed:
                    return "会话未切换，请刷新列表后重试。"
                try:
                    await controls.show(event.source, event.reply_anchor_override or event.message_id,
                                        notice="已新建会话。" if op["action"] == "new" else "已切换会话，后续消息会沿用该上下文。")
                    return None
                except (Conflict, Unavailable, Rejected, UnknownOutcome, RateLimited):
                    return f"会话已切换，面板暂未刷新。可发送 {panel_command} 重新打开。"
            is_panel = name == panel_handler and wants_panel(event) and getattr(event, "allow_gateway_control", False)
            if is_panel:
                args = event.get_command_args().strip().split(maxsplit=2)
                if unified and (not args or args[0] == "style"):
                    denied = await self._slash_access_reply(event.source, "resume", event.get_command_args())
                    if denied is not None:
                        return denied
                if args[:1] == ["style"]:
                    if len(args) < 2:
                        return f"使用 {panel_command} style 风格名 [卡头标题]。可选风格有" + "、".join(STYLE_LABELS.values())
                    return await controls.set_header(event.source, args[1], args[2] if len(args) == 3 else None)
            if is_panel and not event.get_command_args().strip():
                try:
                    await controls.show(event.source, event.reply_anchor_override or event.message_id)
                    return None
                except (Conflict, Unavailable, Rejected):
                    return await original(self, event)
                except (UnknownOutcome, RateLimited):
                    return "会话面板回执暂未确认，可使用 /resume full 查看原生文字列表。"
            return await original(self, event)
        return command

    wrappers = {name: wrap_command(name, fn) for name, fn in originals.items()}
    @wraps(original_allowed)
    async def allowed(self, source, target_id, allow_override=False):
        if await original_allowed(self, source, target_id, allow_override=allow_override):
            return True
        if unified:
            return False
        adapter = self._delivery_adapter_for(source)
        controls = getattr(adapter, "_moonawn_controls", None)
        return await controls.persisted_owner(source, target_id) if controls else False

    turn_runner._wire_turn_agent_callbacks = observed
    session_class._resume_target_allowed = allowed
    if busy_class:
        busy_class._dispatch_busy_slash_command = wraps(original_busy)(busy_panel)
    for name, fn in wrappers.items():
        setattr(session_class, name, fn)
    def undo():
        if turn_runner._wire_turn_agent_callbacks is observed:
            turn_runner._wire_turn_agent_callbacks = wire
        if session_class._resume_target_allowed is allowed:
            session_class._resume_target_allowed = original_allowed
        if busy_class and busy_class._dispatch_busy_slash_command is busy_panel:
            busy_class._dispatch_busy_slash_command = original_busy
        for name, fn in wrappers.items():
            if getattr(session_class, name) is fn:
                setattr(session_class, name, originals[name])
    return undo
