"""Explicit profile identity resolution for Multiplex multi-profile streaming.

Never exposes host paths, credentials or private prompts; produces only
sanitized public display labels and optional default header theme choices.
"""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import re

from .headers import SCENES, THEMES

_SAFE_PROFILE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")
_SAFE_LABEL = re.compile(r"[^\w\u4e00-\u9fff·\- ]+", re.UNICODE)
_INTERNAL_ID = re.compile(r"^(?:ou|oc|om|omt|on|cli)_[A-Za-z0-9]+$")
_VALID_ROLE_COLORS = frozenset({"blue", "indigo", "purple", "turquoise", "green", "orange", "wathet", "violet", "grey", "neutral"})
_VALID_SHOW_RECIPIENT = frozenset({"group", "always", "off"})


def sanitize_identity_label(value: str | None, *, limit: int = 16) -> str:
    if not isinstance(value, str):
        return ""
    cleaned = _SAFE_LABEL.sub("", value).strip()
    cleaned = " ".join(cleaned.split())
    if not cleaned or "://" in cleaned or cleaned.lower().startswith(("sk-", "sk_")) or _INTERNAL_ID.fullmatch(cleaned):
        return ""
    return cleaned[:limit]


def sanitize_recipient_label(value: str | None, *, limit: int = 24) -> str:
    """Sanitize a Feishu speaker/user display name for public card context."""
    return sanitize_identity_label(value, limit=limit)


def resolve_recipient_identity(
    source,
    *,
    admin_ids=None,
    show_recipient: str = "group",
    aliases: dict | None = None,
) -> dict:
    """Resolve safe public recipient identity from an inbound SessionSource.

    Never performs network I/O and never exposes raw platform OpenIDs/UnionIDs.
    By default (``show_recipient="group"``), recipient attribution appears only
    in multi-user group/channel/thread chats so DMs remain uncluttered.
    In external groups where Feishu omits sender names, optional local
    ``recipient_aliases`` (keyed by sender ID) can supply a display name; if
    still unknown in a group chat, returns ``recipient_role="member"`` so the
    card still distinguishes owners from group members without leaking IDs.
    """
    mode = str(show_recipient or "group").strip().lower()
    if mode not in _VALID_SHOW_RECIPIENT:
        mode = "group"
    if mode == "off" or source is None:
        return {}
    chat_type = str(getattr(source, "chat_type", "") or "").strip().lower()
    is_group = chat_type in {"group", "channel", "thread"}
    if mode == "group" and not is_group:
        return {}
    name = sanitize_recipient_label(getattr(source, "user_name", None))
    sender_ids_ordered = [
        str(x) for x in (
            getattr(source, "user_id", None),
            getattr(source, "user_id_alt", None),
        ) if x
    ]
    if not name and isinstance(aliases, dict):
        for sid in sender_ids_ordered:
            mapped = sanitize_recipient_label(aliases.get(sid))
            if mapped:
                name = mapped
                break
    admins = {str(x) for x in (admin_ids or ()) if x}
    sender_ids = set(sender_ids_ordered)
    is_owner = bool(admins and sender_ids and (sender_ids & admins))
    if not name and not is_owner and not is_group:
        return {}
    return {
        "recipient_name": name,
        "recipient_role": "owner" if is_owner else "member",
        "chat_type": chat_type or ("group" if is_group else "dm"),
    }


def resolve_profile_name(home_path: Path, explicit: str | None = None) -> str:
    if isinstance(explicit, str):
        cand = explicit.strip()
        if cand and _SAFE_PROFILE.fullmatch(cand):
            return cand
    resolved = Path(home_path).resolve()
    parts = resolved.parts
    if len(parts) >= 2 and parts[-2] == "profiles" and _SAFE_PROFILE.fullmatch(parts[-1]):
        return parts[-1]
    return "default"


def _valid_style(style: str | None) -> str:
    if not isinstance(style, str):
        return ""
    s = style.strip().lower()
    if s in SCENES or s in THEMES or s == "galaxy":
        return s
    return ""


def _load_identity_file(home_path: Path | None) -> dict:
    if home_path is None:
        return {}
    cfg_path = Path(home_path) / "moonawn-feishu" / "identity.json"
    try:
        if cfg_path.is_file() and not cfg_path.is_symlink() and cfg_path.stat().st_size <= 8192:
            data = json.loads(cfg_path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
    except (OSError, ValueError, TypeError):
        return {}
    return {}


def resolve_profile_identity(
    profile_name: str,
    *,
    home_path: Path | None = None,
    env: dict | None = None,
) -> dict:
    """Resolve safe public identity metadata for the active Hermes profile.

    Backward compatibility: ``default`` with no explicit override keeps an
    empty ``identity_label`` and ``default_style`` so legacy single-profile
    renders stay byte-for-byte identical. Non-default child profiles (such as
    ``work``) automatically receive a visible identity label and distinct
    light/dark-adaptive ``dust`` (浮念) default scene unless overridden.
    """
    source_env = os.environ if env is None else env
    file_cfg = _load_identity_file(home_path)
    env_key = f"MOONAWN_FEISHU_IDENTITY_{re.sub(r'[^A-Za-z0-9]+', '_', profile_name).upper()}"
    raw_label = (
        source_env.get(env_key)
        or source_env.get("MOONAWN_FEISHU_IDENTITY_LABEL")
        or file_cfg.get("label")
        or file_cfg.get("display_name")
        or ""
    )
    label = sanitize_identity_label(raw_label)
    raw_style = (
        source_env.get(f"MOONAWN_FEISHU_STYLE_{re.sub(r'[^A-Za-z0-9]+', '_', profile_name).upper()}")
        or source_env.get("MOONAWN_FEISHU_DEFAULT_STYLE")
        or file_cfg.get("default_style")
        or ""
    )
    default_style = _valid_style(raw_style)

    raw_locale = (
        source_env.get(f"MOONAWN_FEISHU_LOCALE_{re.sub(r'[^A-Za-z0-9]+', '_', profile_name).upper()}")
        or source_env.get("MOONAWN_FEISHU_LOCALE")
        or file_cfg.get("locale")
        or ""
    )
    locale = str(raw_locale).strip().lower()
    if locale not in {"en", "zh"}:
        locale = ""

    raw_transient = file_cfg.get("transient_banner")
    env_transient = source_env.get("MOONAWN_FEISHU_TRANSIENT_BANNER")
    if isinstance(env_transient, str) and env_transient.strip().lower() in {"1", "true", "yes", "on"}:
        transient_banner = True
    elif isinstance(env_transient, str) and env_transient.strip().lower() in {"0", "false", "no", "off"}:
        transient_banner = False
    else:
        transient_banner = bool(raw_transient)

    raw_header_mode = (
        source_env.get("MOONAWN_FEISHU_HEADER_MODE")
        or file_cfg.get("header_mode")
        or ""
    )
    header_mode = str(raw_header_mode).strip().lower()
    if header_mode not in {"studio", "classic"}:
        header_mode = ""

    raw_delay = source_env.get("MOONAWN_FEISHU_THINKING_CARD_DELAY_S", file_cfg.get("thinking_card_delay_s", 0))
    try:
        delay = float(str(raw_delay))
    except ValueError:
        delay = 0

    prof_suffix = re.sub(r"[^A-Za-z0-9]+", "_", profile_name).upper()
    raw_role_badge = (
        source_env.get(f"MOONAWN_FEISHU_ROLE_BADGE_{prof_suffix}")
        or source_env.get("MOONAWN_FEISHU_ROLE_BADGE")
        or file_cfg.get("role_badge")
        or ""
    )
    role_badge = sanitize_identity_label(raw_role_badge, limit=16)

    raw_role_color = (
        source_env.get(f"MOONAWN_FEISHU_ROLE_COLOR_{prof_suffix}")
        or file_cfg.get("role_color")
        or ""
    )
    role_color = str(raw_role_color).strip().lower()
    if role_color not in _VALID_ROLE_COLORS:
        role_color = ""

    raw_show_recipient = (
        source_env.get(f"MOONAWN_FEISHU_SHOW_RECIPIENT_{prof_suffix}")
        or source_env.get("MOONAWN_FEISHU_SHOW_RECIPIENT")
        or file_cfg.get("show_recipient")
        or ""
    )
    show_recipient = str(raw_show_recipient).strip().lower()
    if show_recipient not in _VALID_SHOW_RECIPIENT:
        show_recipient = ""

    raw_aliases = file_cfg.get("recipient_aliases")
    recipient_aliases = {}
    if isinstance(raw_aliases, dict):
        for k, v in raw_aliases.items():
            if isinstance(k, str) and k.strip():
                cleaned = sanitize_recipient_label(v)
                if cleaned:
                    recipient_aliases[k.strip()] = cleaned

    if profile_name != "default":
        if not label:
            label = sanitize_identity_label(profile_name)
        if not default_style:
            default_style = "dust"
        if not role_badge:
            role_badge = "Subagent" if locale == "en" else "子体"
        if not role_color:
            role_color = "blue"

    result = {
        "profile_name": profile_name,
        "identity_label": label,
        "default_style": default_style,
    }
    if locale:
        result["locale"] = locale
    if transient_banner:
        result["transient_banner"] = True
    if header_mode:
        result["header_mode"] = header_mode
    if math.isfinite(delay) and delay > 0:
        result["thinking_card_delay_s"] = min(30.0, max(0.5, delay))
    if role_badge:
        result["role_badge"] = role_badge
    if role_color:
        result["role_color"] = role_color
    if show_recipient:
        result["show_recipient"] = show_recipient
    if recipient_aliases:
        result["recipient_aliases"] = recipient_aliases
    return result
