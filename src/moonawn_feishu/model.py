"""Typed reply phases: identity and explicit events, never text-length heuristics."""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import asdict, dataclass, field
import hashlib
import json
import time
from .headers import SCENES
from .tool_display import clean_tool_data


def digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


FOOTER_DEFAULT = "standard"
FOOTER_COMPACT = "compact"


class Conflict(ValueError):
    pass


@dataclass(frozen=True)
class Route:
    tenant: str
    bot: str
    profile: str
    chat: str
    thread: str = ""
    anchor: str = ""

    def __post_init__(self):
        if not all((self.tenant, self.bot, self.profile, self.chat)):
            raise ValueError("tenant, bot, profile and chat are required")


@dataclass(frozen=True)
class Identity:
    route: Route
    turn: str
    phase: int = 0

    def __post_init__(self):
        if not self.turn or self.phase < 0:
            raise ValueError("explicit turn and nonnegative phase required")

    @property
    def key(self) -> str:
        return digest(json.dumps(asdict(self), sort_keys=True, ensure_ascii=False))


@dataclass(frozen=True)
class Event:
    identity: Identity
    event_id: str
    seq: int
    kind: str
    text: str = ""
    tool_id: str = ""
    tool_state: str = ""
    data: dict = field(default_factory=dict)


@dataclass
class Phase:
    identity: Identity
    seq: int = -1
    body: str = ""
    status: str = "thinking"
    clarify_prompt: str = ""
    clarify_ack: str = ""
    terminal: str = ""
    tools: dict = field(default_factory=dict)
    metrics: dict = field(default_factory=dict)
    typing: bool = True
    activity_motion: bool = True
    tool_count: int = 0
    tool_seen: dict = field(default_factory=dict)
    tool_count_capped: bool = False
    content_hash: str = ""
    card_id: str = ""
    message_id: str = ""
    sequence: int = 0
    create_attempted: bool = False
    delivery: str = "pending"
    seal: str = "open"
    mode: str = "card"
    # Never infer an acknowledged final from a legacy preview cache.
    final_ack_hash: str = ""
    kept_projection_hash: str = ""
    attention_close_attempts: int = 0
    last_render_hash: str = ""
    last_structure_hash: str = ""
    update_attempts: int = 0
    retry_after: float = 0
    parts: list = field(default_factory=list)
    diagnostic: str = ""
    updated_at: float = field(default_factory=time.time)
    archived: bool = False
    preview_retired: bool = False
    card_created_at: float = 0.0
    stream_reopened_at: float = 0.0
    header: dict = field(default_factory=dict)
    header_layout: int = 6
    # Only bounded ephemeral replay protection; final state is durably frozen.
    seen: OrderedDict = field(default_factory=OrderedDict, repr=False)

    @property
    def needs_attention_close(self) -> bool:
        return bool(self.delivery == "attention" and self.card_id and self.seal != "closed"
                    and self.attention_close_attempts < 3
                    and (self.diagnostic.startswith("unverifiable_card_kept:")
                         or self.diagnostic in {"text_rejected", "text_readback_mismatch"}))

    @property
    def native_flow(self) -> bool:
        return self.header_layout >= 5 and self.header.get("style") == "starflow"

    @property
    def scene_flow(self) -> bool:
        return self.native_flow and self.header_layout >= 6 and self.header.get("edition") in SCENES

    @property
    def compact_footer(self) -> bool:
        # Keep this display preference in the existing persisted snapshot so
        # older versions can still read the phase after a rollback.
        return self.header.get("footer") == FOOTER_COMPACT

    def apply(self, event: Event) -> bool:
        if event.identity != self.identity:
            raise Conflict("event belongs to another reply phase")
        if not event.event_id or event.seq < 0 or len(event.text.encode()) > 2_000_000:
            raise ValueError("invalid event envelope")
        fingerprint = digest(json.dumps(asdict(event), sort_keys=True, ensure_ascii=False))
        if event.event_id in self.seen:
            if self.seen[event.event_id] != fingerprint:
                raise Conflict("event id reused with another payload")
            return False
        if self.terminal:
            if event.kind == "final" and self.terminal == "final" and digest(event.text) != self.content_hash:
                raise Conflict("frozen final cannot be replaced; start a new phase")
            return False
        if event.seq <= self.seq:
            return False
        if event.kind not in {"begin", "snapshot", "status", "clarify", "tool", "metrics", "final", "cancel", "error"}:
            raise ValueError("unsupported event kind")
        if event.kind == "status" and event.text not in {"thinking", "working", "waiting"}:
            raise ValueError("unsupported status")
        if event.kind == "tool" and (not event.tool_id or event.tool_state not in {"running", "done", "failed"}):
            raise ValueError("invalid tool event")
        if event.kind == "final" and not event.text.strip():
            raise ValueError("empty final requires explicit cancel or error")
        self.seq = event.seq
        self.updated_at = time.time()
        self.seen[event.event_id] = fingerprint
        if len(self.seen) > 512:
            self.seen.popitem(last=False)
        if event.kind == "begin" and event.data.get("header") and self.seq == 0:
            self.header = dict(event.data["header"])
        elif event.kind == "snapshot":
            self.body = event.text
            self.status = "working"
        elif event.kind == "clarify":
            self.clarify_prompt = event.text
        elif event.kind == "status":
            self.status = event.text
        elif event.kind == "metrics":
            self.metrics = event.data
        elif event.kind == "tool":
            tool_key = digest(event.tool_id)
            if tool_key not in self.tool_seen:
                if len(self.tool_seen) < 4096:
                    self.tool_seen[tool_key] = True
                    self.tool_count += 1
                else:
                    self.tool_count_capped = True
            previous = self.tools.get(event.tool_id, {})
            if event.tool_state == "running" and previous.get("state") in {"done", "failed"}:
                return True
            self.tools[event.tool_id] = {**previous, "label": event.text[:160], "state": event.tool_state,
                                         **clean_tool_data(event.data)}
            # Display history is bounded; final body is never cropped.
            if len(self.tools) > 12:
                keys = list(self.tools)
                # Reserve three older exceptions/unfinished/slow calls, then
                # fill with newest calls. Routine successes cannot erase the
                # only explanation of an earlier problem in a long task.
                priority = lambda k: (3 if self.tools[k]["state"] == "failed" else
                                      2 if self.tools[k]["state"] == "running" else
                                      1 if self.tools[k].get("elapsed", 0) >= 10 else 0)
                older = [k for k in keys[:-9] if priority(k)]
                important = sorted(older, key=lambda k: (priority(k), keys.index(k)), reverse=True)[:3]
                keep = set(important + keys[-(12 - len(important)):])
                self.tools = {k: v for k, v in self.tools.items() if k in keep}
        elif event.kind in {"final", "cancel", "error"}:
            self.clarify_prompt = ""
            self.terminal = event.kind
            if event.kind == "final" or event.kind == "error" and event.text:
                self.body = event.text
            self.content_hash = digest(self.body)
        return True

    def encode(self) -> str:
        obj = asdict(self)
        obj.pop("seen")
        # Tool insertion order is the execution start order. Sorting nested
        # call IDs here silently reordered the activity timeline on restore.
        return json.dumps(obj, ensure_ascii=False)

    @classmethod
    def decode(cls, value: str) -> Phase:
        obj = json.loads(value)
        # Existing persisted tasks keep their old combined motion setting.
        # New turns resolve the two preferences independently at admission.
        obj.setdefault("activity_motion", obj.get("typing", True))
        obj.setdefault("header_layout", 1)
        raw = obj.pop("identity")
        return cls(identity=Identity(Route(**raw.pop("route")), **raw), **obj)
