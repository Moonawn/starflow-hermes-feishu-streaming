"""Feishu OpenAPI transport with a durable outbox and identity-bound SDK wire.

No credential lookup, token cache, HTTP server or automatic login lives here.
The host supplies its already configured lark-oapi client/executor.
"""
from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, replace
from email.utils import parsedate_to_datetime
import json
import logging
import time
from typing import Protocol
from urllib.parse import quote
import uuid

from .model import Conflict, Route, digest
from .render import body_text, fingerprint, feishu_card_content_equivalent
from .store import Store
from .diagnostics import measure
from .transport import (Observation, RateLimited, Ref, Rejected, SequenceConflict,
                        StreamSessionExpired, Unavailable, UnknownOutcome)

logger = logging.getLogger(__name__)


class _SettingsNotFound(Unavailable):
    """Only a missing settings endpoint permits switching to a full-card seal."""


@dataclass(frozen=True)
class HTTPResult:
    status: int
    data: dict
    headers: dict | None = None


class Wire(Protocol):
    async def request(self, method: str, path: str, body: dict | None = None) -> HTTPResult: ...


class LarkSDKWire:
    """Use the native adapter's SDK identity and managed blocking executor."""
    def __init__(self, client, run_blocking):
        self.client, self.run_blocking = client, run_blocking
        self.observe = None
        self._session = None
        try:
            conf = client._config
            if not all(isinstance(v, str) and v for v in (conf.domain, conf.app_id, conf.app_secret)):
                return
            from lark_oapi.core import AppType
            import requests
            from requests.adapters import HTTPAdapter

            if getattr(conf, "app_type", AppType.SELF) != AppType.SELF:
                return  # leave other authentication modes to the SDK
            session = requests.Session()
            session.mount(conf.domain, HTTPAdapter(pool_connections=4, pool_maxsize=8))
            self._session = session
        except (AttributeError, ImportError):
            pass  # native client without the optional pooling contract

    def close(self):
        if self._session is not None:
            self._session.close()
            self._session = None

    async def _call(self, function, request):
        from .diagnostics import measure, observe
        queued = time.perf_counter()

        def invoke():
            observe(self.observe, 'sdk_queue', time.perf_counter() - queued)
            with measure(self.observe, 'sdk_request'):
                return function(request)

        with measure(self.observe, 'sdk_roundtrip'):
            return await self.run_blocking(invoke)

    def _execute(self, request):
        session = self._session
        if session is not None:
            try:
                from lark_oapi.core import JSON, RequestOption
                from lark_oapi.core.http.transport import _build_header, _build_url
                from lark_oapi.core.token.manager import TokenManager

                conf = self.client._config
                option = RequestOption()
                option.tenant_access_token = TokenManager.get_self_tenant_token(conf)
                url = _build_url(conf.domain, request.uri, request.paths)
                headers = _build_header(request, option, conf)
                data = JSON.marshal(request.body).encode("utf-8") if request.body is not None else None
                method, params, timeout = request.http_method.name, request.queries, conf.timeout
            except (AttributeError, ImportError):
                pass  # SDK internals changed
            else:
                # Never retry via the SDK once a write may have reached Feishu.
                return session.request(method, url, headers=headers, params=params, data=data, timeout=timeout)
        return self.client.request(request).raw

    async def request(self, method, path, body=None):
        import lark_oapi as lark
        builder = (lark.BaseRequest.builder().http_method(getattr(lark.HttpMethod, method))
                   .uri(path).token_types({lark.AccessTokenType.TENANT}))
        if body is not None:
            builder = builder.body(body)
        raw = await self._call(self._execute, builder.build())
        try:
            data = json.loads(raw.content)
        except (TypeError, ValueError):
            if raw.status_code not in (404, 405) or not path.endswith("/settings"):
                raise
            data = {}
        return HTTPResult(raw.status_code, data, dict(raw.headers or {}))

    async def upload_image(self, data):
        from io import BytesIO
        from lark_oapi.api.im.v1 import CreateImageRequest, CreateImageRequestBody
        request = CreateImageRequest.builder().request_body(
            CreateImageRequestBody.builder().image_type("message").image(BytesIO(data)).build()).build()
        response = await self._call(self.client.im.v1.image.create, request)
        if not response.success() or not response.data or not response.data.image_key:
            raise ValueError("activity image upload failed")
        return response.data.image_key


class FeishuTransport:
    """A transport belongs to exactly one application/profile namespace.

    Complete readback is mandatory. Flattened summaries and card references are
    never converted to observations of the desired local body.
    """
    def __init__(self, store: Store, wire: Wire, *, tenant: str, bot: str, profile: str,
                 clock=time.time, timeout: float = 20, send_interval: float = .25):
        if not all((tenant, bot, profile)):
            raise ValueError("explicit application/profile binding required")
        self.store, self.wire, self.binding = store, wire, (tenant, bot, profile)
        self.clock, self.timeout, self.send_interval = clock, timeout, send_interval
        self._send_lock = asyncio.Lock()
        self._next_send = 0.0
        self._card_rate_hits: dict[str, int] = {}
        self._card_rate_backoff = (1.0, 3.0, 6.0)

    def _route(self, route: Route):
        if (route.tenant, route.bot, route.profile) != self.binding:
            raise Conflict("transport identity mismatch")
        if route.thread and not route.anchor:
            raise Conflict("thread delivery requires an explicit reply anchor")

    async def _request(self, method, path, body=None):
        stage = ('api_readback' if method == 'GET' else
                 'api_seal' if path.endswith('/settings') else
                 'api_create' if method == 'POST' and path.endswith('/cards') else
                 'api_send' if method == 'POST' else 'api_update')
        with measure(getattr(self.wire, 'observe', None), stage):
            return await self._request_impl(method, path, body)

    async def _request_impl(self, method, path, body=None):
        started = time.monotonic()
        try:
            response = await asyncio.wait_for(self.wire.request(method, path, body), self.timeout)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Never include SDK exceptions: they can contain URLs, content or credentials.
            raise UnknownOutcome("transport interrupted; reconcile receipt") from None
        missing_settings = (method == "PATCH" and path.endswith("/settings")
                            and response.status in (404, 405))
        if not isinstance(response.data, dict) or type(response.data.get("code")) is not int:
            if missing_settings:
                raise _SettingsNotFound("settings endpoint unavailable")
            raise UnknownOutcome("unrecognized API envelope")
        code = response.data["code"]
        # Numeric diagnostics only: never log content, URLs, IDs or credentials.
        logger.info("Feishu %s status=%s code=%s elapsed_ms=%d", method, response.status,
                    code, int((time.monotonic() - started) * 1000))
        if code == 200937:
            # Card-level frequency limit ("card updated too frequently"):
            # back off progressively per card (1s/3s/6s) instead of tripping
            # app-wide 429 cooldowns.
            cid = path.split("/cards/")[1].split("/")[0] if "/cards/" in path else path
            hits = self._card_rate_hits.get(cid, 0)
            delay = self._card_rate_backoff[min(hits, len(self._card_rate_backoff) - 1)]
            self._card_rate_hits[cid] = min(hits + 1, len(self._card_rate_backoff))
            raise RateLimited(delay, scope="card")
        if code == 300317:
            raise SequenceConflict("CardKit sequence conflict (300317)")
        if code == 200850:
            raise StreamSessionExpired("CardKit streaming session expired (200850)")
        if response.status == 429 or code in {230020, 200810, 99991400}:
            value = next((v for k, v in (response.headers or {}).items() if k.lower() == "retry-after"), "1")
            try:
                delay = float(value)
            except (TypeError, ValueError):
                try:
                    delay = parsedate_to_datetime(value).timestamp() - self.clock()
                except (ValueError, TypeError, OverflowError):
                    delay = 1.0
            raise RateLimited(delay)
        if response.status >= 500 or code == 230049:
            raise UnknownOutcome("server result unresolved")
        if code == 99992354 and path.startswith("/open-apis/im/v1/messages/") and (
                method == "GET" or method == "POST" and path.endswith("/reply")):
            raise Unavailable("original message no longer available")
        if response.status in {401, 403} or code in {
            200740, 200750, 300311, 230002, 230011, 230013, 230017, 230018,
            230019, 230022, 230027, 230028, 230035, 230038, 230050, 230110,
        }:
            raise Unavailable("message, destination or permission unavailable")
        if missing_settings:
            raise _SettingsNotFound("settings endpoint unavailable")
        if response.status == 404:
            raise Unavailable("message or destination unavailable")
        if code != 0 or not 200 <= response.status < 300:
            raise Rejected(f"API rejected operation ({code})")
        if response.status != 200 and path.startswith("/open-apis/cardkit/"):
            raise UnknownOutcome("card operation lacks a final acknowledgement")
        data = response.data.get("data", {})
        if not isinstance(data, dict):
            raise UnknownOutcome("invalid response data")
        return data

    async def _operation(self, route, key, method, path, body, *, recoverable=False):
        self._route(route)
        request = {"route": asdict(route), "method": method, "path": path, "body": body}
        request_hash = digest(json.dumps(request, sort_keys=True, ensure_ascii=False))
        old = self.store.operation(key)
        if old:
            if old["state"] == "archived":
                raise UnknownOutcome("archived operation cannot be replayed")
            if old["request_hash"] != request_hash:
                raise Conflict("operation key reused with a different request")
            if old["state"] == "done":
                return old["data"]
            if old["state"] == "blocked":
                raise Unavailable("previous operation was refused")
            if old["state"] == "rejected":
                raise Rejected("previous operation was rejected")
            if old["state"] == "receipt_required":
                raise UnknownOutcome("ambiguous prior send requires its receipt")
            if old["state"] == "attempting" and (
                not recoverable or self.clock() - old["created_at"] >= 3300
            ):
                raise UnknownOutcome("receipt required; automatic replay not permitted")
        replaying_unknown = bool(old and old["state"] == "attempting")
        op = old or {"created_at": self.clock(), "request_hash": request_hash, "request": request}
        op["state"] = "attempting"
        self.store.save_operation(key, op)
        try:
            data = await self._request(method, path, body)
        except RateLimited:
            op["state"] = "retryable"
            self.store.save_operation(key, op)
            raise
        except Unavailable:
            op["state"] = "blocked"
            self.store.save_operation(key, op)
            raise
        except Rejected as exc:
            # A CardKit reply can commit before losing its ACK; replay then
            # returns 230099/200780 (already bound) before IM UUID dedup. That
            # rejection says nothing about whether the first send committed.
            op["state"] = "receipt_required" if replaying_unknown else "rejected"
            op["error"] = str(exc)  # generated numeric API code only
            self.store.save_operation(key, op)
            if replaying_unknown:
                raise UnknownOutcome("replay rejected; original receipt still required") from None
            raise
        op.update(state="done", data=data)
        if method in {"PUT", "PATCH"}:
            # Keep the hash/sequence receipt, not every historical token snapshot.
            op["request"] = {"route": request["route"], "method": method, "path": path}
        self.store.save_operation(key, op)
        return data

    @staticmethod
    def _uuid(key):
        return str(uuid.uuid5(uuid.NAMESPACE_URL, "moonawn-feishu:" + key))

    async def _send(self, route, msg_type, content, key):
        self._route(route)
        payload = {"msg_type": msg_type, "content": json.dumps(content, ensure_ascii=False), "uuid": self._uuid(key)}
        if route.anchor:
            path = f"/open-apis/im/v1/messages/{quote(route.anchor, safe='')}/reply"
            payload["reply_in_thread"] = bool(route.thread)
        else:
            path = "/open-apis/im/v1/messages?receive_id_type=chat_id"
            payload["receive_id"] = route.chat
        # Conservative application-wide new-message budget. Card updates have
        # a separate per-card coalescer; no sleep on the agent token thread.
        async with self._send_lock:
            await asyncio.sleep(max(0, self._next_send - time.monotonic()))
            self._next_send = time.monotonic() + self.send_interval
            data = await self._operation(route, key, "POST", path, payload, recoverable=True)
        if not isinstance(data.get("message_id"), str) or not data["message_id"]:
            raise UnknownOutcome("send ACK omitted message ID")
        if data.get("chat_id") and data["chat_id"] != route.chat:
            raise Conflict("send receipt belongs to another chat")
        if data.get("thread_id") and data["thread_id"] != route.thread:
            raise Conflict("send receipt belongs to another topic")
        return data["message_id"]

    async def create(self, route, card, request_key):
        # Persist entity receipt BEFORE sending it. An entity is not a message.
        old = self.store.operation(request_key + ":entity")
        if old and old["state"] == "archived":
            raise UnknownOutcome("archived entity cannot be recreated")
        payload = (old["request"]["body"] if old else
                   {"type": "card_json", "data": json.dumps(card, ensure_ascii=False)})
        data = await self._operation(route, request_key + ":entity", "POST", "/open-apis/cardkit/v1/cards",
                                     payload)
        card_id = data.get("card_id")
        if not isinstance(card_id, str) or not card_id:
            raise UnknownOutcome("entity ACK omitted card ID")
        message_id = await self._send(route, "interactive", {"type": "card", "data": {"card_id": card_id}}, request_key + ":message")
        return Ref(card_id, message_id, fingerprint(json.loads(payload["data"])))

    async def create_topic(self, route, title, key):
        """Two idempotent IM sends; the server supplies the actual thread ID."""
        self._route(route)
        root_route = replace(route, thread="", anchor="")
        root = await self._send(root_route, "text", {"text": title}, key + ":root")
        reply_route = replace(root_route, anchor=root)
        body = {"msg_type": "text", "content": json.dumps({"text": "在此话题继续对话。"}, ensure_ascii=False),
                "reply_in_thread": True, "uuid": self._uuid(key + ":reply")}
        async with self._send_lock:
            await asyncio.sleep(max(0, self._next_send - time.monotonic()))
            self._next_send = time.monotonic() + self.send_interval
            data = await self._operation(reply_route, key + ":reply", "POST",
                f"/open-apis/im/v1/messages/{quote(root, safe='')}/reply", body, recoverable=True)
        if data.get("chat_id") != route.chat or not data.get("thread_id") or not data.get("message_id"):
            raise UnknownOutcome("topic receipt lacks a verified chat/thread/message binding")
        return root, data["thread_id"], data["message_id"]

    async def recover_create(self, route, request_key):
        self._route(route)
        entity = self.store.operation(request_key + ":entity")
        if not entity or entity["state"] != "done" or not entity["data"].get("card_id"):
            return None
        if entity["request"]["route"] != asdict(route):
            raise Conflict("entity identity mismatch")
        card_id = entity["data"]["card_id"]
        mid = await self._send(route, "interactive", {"type": "card", "data": {"card_id": card_id}}, request_key + ":message")
        return Ref(card_id, mid, fingerprint(json.loads(entity["request"]["body"]["data"])))

    async def _card_write(self, route, ref, sequence, suffix, method, payload, *, max_seq_heal=3):
        if not 0 < sequence < 2**31:
            raise ValueError("CardKit sequence outside int32 range")
        current_seq = sequence
        for attempt in range(max_seq_heal + 1):
            key = f"{digest(json.dumps(asdict(route), sort_keys=True))}:{ref.card_id}:{current_seq}:{suffix}"
            body = dict(payload, sequence=current_seq, uuid=self._uuid(key))
            path = f"/open-apis/cardkit/v1/cards/{quote(ref.card_id, safe='')}{suffix}"
            try:
                await self._operation(route, key, method, path, body)
                self._card_rate_hits.pop(ref.card_id, None)
                return current_seq
            except SequenceConflict:
                if attempt >= max_seq_heal:
                    raise
                current_seq += 1
        return current_seq

    async def update(self, route, ref, card, sequence):
        return await self._card_write(route, ref, sequence, "", "PUT", {"card": {"type": "card_json", "data": json.dumps(card, ensure_ascii=False)}})

    async def update_body(self, route, ref, text, sequence):
        return await self._card_write(route, ref, sequence, "/elements/answer/content", "PUT", {"content": text})

    async def update_metrics(self, route, ref, changes, sequence):
        return await self._card_write(route, ref, sequence, "/elements/metrics", "PATCH",
                                      {"partial_element": json.dumps(changes, ensure_ascii=False)})

    async def reopen_streaming(self, route, ref, card, sequence):
        """Proactively renew or self-heal the 600s CardKit streaming window via full card PUT."""
        renewed = json.loads(json.dumps(card, ensure_ascii=False))
        renewed.setdefault("config", {})["streaming_mode"] = True
        return await self._card_write(route, ref, sequence, "", "PUT",
                                      {"card": {"type": "card_json", "data": json.dumps(renewed, ensure_ascii=False)}})

    async def close(self, route, ref, sequence, *, card=None):
        try:
            seq = await self._card_write(route, ref, sequence, "/settings", "PATCH",
                                         {"settings": json.dumps({"config": {"streaming_mode": False}})})
        except _SettingsNotFound:
            if card is None:
                raise
            # A full PUT can change content. Verify the new frame and explicit
            # closure independently, ignoring any historical local seal.
            closed_card = json.loads(json.dumps(card, ensure_ascii=False))
            closed_card.setdefault("config", {})["streaming_mode"] = False
            seq = await self._card_write(route, ref, sequence + 1, "", "PUT",
                                         {"card": {"type": "card_json", "data": json.dumps(closed_card, ensure_ascii=False)}})
            observed = await self._read_card(route, ref, allow_cached_seal=False)
            expected = body_text(closed_card)
            # The exact same projection of the same acknowledged Studio frame
            # can prove closure without upgrading a review-only delivery.
            unchanged = ref.kept_projection_hash == digest(fingerprint(closed_card) + observed.body)
            if not observed.closed or (observed.body != expected and not unchanged and not
                    feishu_card_content_equivalent(observed.body, expected, allow_layout_whitespace=True)):
                raise UnknownOutcome("static card seal not verified")
        self.store.save_operation("sealed:" + ref.card_id, {"route": asdict(route), "message_id": ref.message_id})
        return seq

    async def _message(self, route, message_id):
        self._route(route)
        # Default IM projection flattens cards. This documented query returns
        # original schema 2.0, allowing exact body verification after updates.
        data = await self._request("GET", f"/open-apis/im/v1/messages/{quote(message_id, safe='')}?card_msg_content_type=user_card_content")
        items = data.get("items", [])
        if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict) or items[0].get("message_id") != message_id:
            raise UnknownOutcome("exact message receipt missing")
        item = items[0]
        if item.get("deleted"):
            raise Unavailable("message recalled")
        if item.get("chat_id") != route.chat or (item.get("thread_id") or "") != route.thread:
            raise Conflict("message readback route mismatch")
        sender = item.get("sender") or {}
        if not isinstance(sender, dict):
            raise UnknownOutcome("invalid sender representation")
        if sender.get("id_type") != "app_id" or sender.get("id") != route.bot:
            raise Conflict("readback sender mismatch")
        try:
            body = json.loads(item["body"]["content"])
        except (KeyError, TypeError, ValueError):
            raise UnknownOutcome("message body is not readable") from None
        return item, body

    async def read(self, route, ref):
        return await self._read_card(route, ref, allow_cached_seal=True)

    async def _read_card(self, route, ref, *, allow_cached_seal):
        item, card = await self._message(route, ref.message_id)
        if item.get("msg_type") != "interactive" or not isinstance(card, dict):
            raise UnknownOutcome("unexpected card representation")
        body = card.get("body")
        if not isinstance(body, dict) or not isinstance(body.get("elements"), list) or not isinstance(card.get("config"), dict):
            raise UnknownOutcome("card body projection unavailable; exact readback required")
        elements = body["elements"]
        if any(not isinstance(e, dict) for e in elements):
            raise UnknownOutcome("invalid card elements")
        answers = [e for e in elements if e.get("element_id") == "answer"]
        # Empty cards are permitted only when their full schema is available.
        if card.get("schema") != "2.0" or len(answers) > 1 or any(
                e.get("tag") != "markdown" or not isinstance(e.get("content"), str) for e in answers):
            raise UnknownOutcome("card body projection unavailable; exact readback required")
        streaming = card["config"].get("streaming_mode")
        closed = streaming is False
        if streaming is None and allow_cached_seal:
            sealed = self.store.operation("sealed:" + ref.card_id)
            closed = bool(sealed and sealed.get("route") == asdict(route)
                          and sealed.get("message_id") == ref.message_id)
        return Observation(route, body_text(card), closed, projection="feishu_card")

    async def send_text(self, route, text, request_key):
        return await self._send(route, "text", {"text": text}, request_key)

    async def recover_text(self, route, request_key):
        self._route(route)
        op = self.store.operation(request_key)
        if not op:
            return None
        if op["state"] == "archived":
            raise UnknownOutcome("archived text cannot be replayed")
        req = op["request"]
        if req["route"] != asdict(route):
            raise Conflict("text receipt identity mismatch")
        payload = json.loads(req["body"]["content"])
        return await self._send(route, "text", payload, request_key)

    async def read_text(self, route, message_id):
        item, body = await self._message(route, message_id)
        if item.get("msg_type") != "text" or not isinstance(body, dict) or not isinstance(body.get("text"), str):
            raise UnknownOutcome("exact text projection unavailable")
        return Observation(route, body["text"], True)
