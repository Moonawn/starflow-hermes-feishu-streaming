#!/usr/bin/env python3
"""Read-only health check for Hermes + moonawn-feishu deployments.

Runs purely locally without sending any messages, restarting processes, or
modifying configuration files. Safe to invoke on demand after Hermes updates
or config edits.
"""
from __future__ import annotations

import argparse
import inspect
import json
import os
from pathlib import Path
import shutil
import sys
import urllib.request

try:
    import yaml
except ModuleNotFoundError:  # pragma: no cover - fallback when run outside Hermes venv
    yaml = None


def _check_disk(home: Path, min_free_gib: float) -> tuple[str, str]:
    usage = shutil.disk_usage(home)
    free_gib = usage.free / (1024 ** 3)
    pct_used = (usage.used / usage.total * 100) if usage.total else 0.0
    status = "OK" if free_gib >= min_free_gib else "WARN"
    return status, f"{free_gib:.1f} GiB free ({pct_used:.0f}% used; threshold >= {min_free_gib:.0f} GiB)"


def _check_proxy(host: str) -> tuple[str, str]:
    bypassed = urllib.request.proxy_bypass(host)
    proxies = urllib.request.getproxies()
    if bypassed or not proxies:
        return "OK", f"{host} bypasses proxy (NO_PROXY / direct)"
    # Also check macOS launchd gateway plist when doctor is invoked from a regular shell.
    plist = Path.home() / "Library" / "LaunchAgents" / "ai.hermes.gateway.plist"
    if plist.is_file():
        try:
            import plistlib
            with plist.open("rb") as fh:
                env = (plistlib.load(fh).get("EnvironmentVariables") or {})
            np = env.get("NO_PROXY") or env.get("no_proxy") or ""
            if any(tok.strip() in {host, ".feishu.cn", "*.feishu.cn"} for tok in np.split(",")):
                return "OK", f"{host} bypasses proxy in ai.hermes.gateway.plist (NO_PROXY={np})"
        except Exception:
            pass
    return "WARN", f"{host} currently routes through system proxy {proxies.get('https') or proxies.get('http')}"


def _load_yaml(path: Path) -> dict | None:
    if not path.is_file() or yaml is None:
        return None
    with path.open(encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def _check_profile(label: str, home: Path) -> list[tuple[str, str, str]]:
    results: list[tuple[str, str, str]] = []
    cfg_path = home / "config.yaml"
    cfg = _load_yaml(cfg_path)
    if cfg is None:
        results.append(("WARN", f"{label}:config", f"unreadable or PyYAML unavailable ({cfg_path})"))
        return results

    display = cfg.get("display") or {}
    streaming = cfg.get("streaming") or {}
    plat_feishu = (display.get("platforms") or {}).get("feishu") or {}
    show_reasoning = bool(display.get("show_reasoning", False))
    stream_on = bool(streaming.get("enabled", True)) and bool(plat_feishu.get("streaming", True))
    if stream_on and not show_reasoning:
        results.append(("OK", f"{label}:streaming", "streaming enabled & display.show_reasoning=false (live deltas active)"))
    else:
        results.append(("FAIL", f"{label}:streaming", f"stream_on={stream_on}, display.show_reasoning={show_reasoning} (live text deltas suppressed if show_reasoning=true)"))

    if "hermes_lark_streaming" in cfg:
        results.append(("WARN", f"{label}:legacy_config", "obsolete 'hermes_lark_streaming' block still present in config.yaml"))

    web = cfg.get("web") or {}
    plugins = cfg.get("plugins") or {}
    disabled_by_update = plugins.get("disabled_by_update") or {}
    search_backend = web.get("search_backend", "")
    if search_backend in disabled_by_update or (search_backend == "tavily-ddgs" and "tavily-ddgs-router" in disabled_by_update):
        results.append(("FAIL", f"{label}:web_search", f"search_backend={search_backend!r} conflicts with disabled_by_update"))
    else:
        results.append(("OK", f"{label}:web_search", f"search_backend={search_backend or 'default'}"))

    if disabled_by_update:
        results.append(("WARN", f"{label}:plugins_drift", f"disabled_by_update={sorted(disabled_by_update)}"))

    health_path = home / "moonawn-feishu" / "health.json"
    if health_path.is_file():
        try:
            health = json.loads(health_path.read_text(encoding="utf-8"))
            ok = bool(health.get("adapter_active") and health.get("factory_matches") and health.get("streaming_global"))
            status = "OK" if ok else "FAIL"
            extra = ""
            if "pending_seal" in health or "kept_unverified" in health:
                extra = f" seal_pending={health.get('pending_seal', 0)} kept={health.get('kept_unverified', 0)}"
            results.append((status, f"{label}:health", f"v={health.get('plugin_version')} active={health.get('adapter_active')} lag_max={health.get('max_loop_lag_ms')}ms pending={health.get('pending_delivery')}{extra}"))
        except Exception as exc:
            results.append(("WARN", f"{label}:health", f"could not parse health.json: {exc}"))
    else:
        results.append(("WARN", f"{label}:health", "health.json not found"))

    delivery_db = home / "moonawn-feishu" / "delivery.db"
    if delivery_db.is_file():
        dmb = delivery_db.stat().st_size / (1024 * 1024)
        results.append(("OK" if dmb < 128 else "WARN", f"{label}:delivery_db", f"{dmb:.1f} MiB"))

    state_db = home / "state.db"
    if state_db.is_file():
        mb = state_db.stat().st_size / (1024 * 1024)
        results.append(("OK" if mb < 1024 else "WARN", f"{label}:state_db", f"{mb:.1f} MiB"))
    return results


def _check_adapter_contracts(plugin_src: Path, home: Path) -> tuple[str, str]:
    try:
        if str(plugin_src) not in sys.path:
            sys.path.insert(0, str(plugin_src))
        from moonawn_feishu.plugin import adapter_class  # noqa: F401
        for candidate in (plugin_src.parent, home / "plugins" / "moonawn-feishu"):
            if (candidate / "starflow_official" / "__init__.py").is_file() and str(candidate) not in sys.path:
                sys.path.insert(0, str(candidate))
        from starflow_official.adapter import FeishuAdapter
        cls = adapter_class(FeishuAdapter)
        checked = 0
        mismatches = []
        for name, member in cls.__dict__.items():
            if not callable(member) or name.startswith("_moonawn"):
                continue
            base = getattr(FeishuAdapter, name, None)
            if base is None or not callable(base):
                continue
            checked += 1
            sub_sig = inspect.signature(member)
            base_sig = inspect.signature(base)
            sub_has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sub_sig.parameters.values())
            if not sub_has_var_kw:
                missing = [
                    p_name for p_name, p in base_sig.parameters.items()
                    if p.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
                    and p_name not in sub_sig.parameters
                ]
                if missing:
                    mismatches.append(f"{name} missing {missing}")
        if mismatches:
            return "FAIL", "; ".join(mismatches)
        return "OK", f"{checked}/{checked} overridden FeishuAdapter signatures compatible"
    except Exception as exc:
        return "WARN", f"signature check skipped ({exc})"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only health check for Hermes + moonawn-feishu")
    parser.add_argument("--home", default=os.environ.get("HERMES_HOME", str(Path.home() / ".hermes")))
    parser.add_argument("--profiles", nargs="*", default=["work"], help="Additional profile names under <home>/profiles/")
    parser.add_argument("--min-free-gib", type=float, default=15.0)
    args = parser.parse_args(argv)

    home = Path(args.home).expanduser().resolve()
    checks: list[tuple[str, str, str]] = []
    st, msg = _check_disk(home, args.min_free_gib)
    checks.append((st, "host:disk", msg))
    st, msg = _check_proxy("open.feishu.cn")
    checks.append((st, "network:feishu_proxy", msg))
    plugin_src = Path(__file__).resolve().parents[1] / "src"
    if not (plugin_src / "moonawn_feishu").is_dir():
        plugin_src = home / "plugins" / "moonawn-feishu"
    st, msg = _check_adapter_contracts(plugin_src, home)
    checks.append((st, "plugin:contracts", msg))

    checks.extend(_check_profile("default", home))
    for prof in args.profiles:
        prof_home = home / "profiles" / prof
        if prof_home.is_dir():
            checks.extend(_check_profile(prof, prof_home))

    has_fail = False
    for status, key, detail in checks:
        print(f"[{status:4s}] {key:22s} {detail}")
        if status == "FAIL":
            has_fail = True
    return 1 if has_fail else 0


if __name__ == "__main__":
    raise SystemExit(main())
