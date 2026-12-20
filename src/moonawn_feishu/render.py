"""Readable CardKit 2.0: stable body, quiet status and collapsed activity."""
from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum
from html import escape, unescape
from copy import deepcopy
import re
import math
from .headers import (SCENES, THEMES, colors, compact_identity_header, scene_header,
                      starflow_art, studio_scene_header, themed_header)
from .identity_profile import safe_open_id, sanitize_recipient_label
from .tool_display import redact_paths
from .model import Phase, digest
from .telemetry import (TIMELINE_LIMIT, cache_hit, metric_lines, output_speed, remaining_time_detail,
                        safe_model_name, starflow_line, starflow_model)

CARD_BYTES = 28_500  # Conservative ceiling below Feishu's 30 KB CardKit JSON limit.
LIVE_TAIL_CHARS = 1200
LIVE_TAIL_STEP = 800
ACTIVITY_VISIBLE_TOOLS = 12
_FENCE = re.compile(r"^[ ]{0,3}(`{3,}|~{3,})(.*)$")
_THINK_NAMES = ("think", "thinking", "reasoning", "thought", "reasoning_scratchpad", "思考", "反思", "推理", "推敲", "mm:think")
_THINK_OPEN = re.compile(r"[ \t]*<(" + "|".join(_THINK_NAMES) + r")>", re.IGNORECASE)
_THINK_TAG = re.compile(r"<(/?)(" + "|".join(_THINK_NAMES) + r")>", re.IGNORECASE)
_INLINE = re.compile(r"\\[^\w\s]|`+|\[|\]|\(|\)")
_PIPE = re.compile(r"(?<!\\)\|")
_ALIGN_CELL = re.compile(r"\s*(:?)-{3,}(:?)\s*")


class CardBudgetExceeded(ValueError):
    pass


def safe_tool_label(value: str) -> str:
    """Tool chrome is public UI, never a raw command/argument/result log."""
    value = re.sub(r"(?i)(?:bearer\s+\S+|sk[-_][A-Za-z0-9_-]{8,}|(?:api[_-]?key|token|secret)\s*[:=]\s*\S+)", "[已隐藏]", str(value))
    value = redact_paths(value)
    value = re.sub(r"<[^>]*>", "", value)
    value = re.sub(r"[`*\[\]{}<>\\]", "", value)
    return " ".join(value.split())[:80] or "执行工具"


def summary_text(value: str) -> str:
    value = re.sub(r"<[^>]*>", "", value)
    value = re.sub(r"[`#*_]", "", value)
    return " ".join(value.split())[:80]


def literal(value):
    text = escape(str(value))
    for char in "_*`[]\\":
        text = text.replace(char, f"&#{ord(char)};")
    return text


def _fence_marker(line):
    end = len(line)
    while end and line[end - 1] in "\r\n":
        end -= 1
    match = _FENCE.match(line, 0, end)
    if match and (line[match.start(1)] == "~" or line.find("`", match.end(1), end) == -1):
        return match
    return None


def _closes_fence(marker, fence):
    return marker and marker[1].startswith(fence) and not marker[2].strip()


def public_snapshot(text: str) -> str:
    """Suppress model reasoning blocks before an assistant snapshot is retained."""
    if "<" not in text:
        return text
    fence, hidden, visible = "", [], []
    for line in text.splitlines(keepends=True):
        if fence:
            visible.append(line)
            if _closes_fence(_fence_marker(line), fence):
                fence = ""
            continue
        # As in the native Hermes stream, a tag starts a reasoning block
        # at a line boundary. Tags in ordinary prose and code stay visible.
        while hidden or (opening := _THINK_OPEN.match(line)):
            if not hidden:
                hidden.append(opening[1].lower())
                line = line[opening.end():]
            for tag in _THINK_TAG.finditer(line):
                name = tag[2].lower()
                if not tag[1]:
                    hidden.append(name)
                elif name == hidden[-1]:
                    hidden.pop()
                    if not hidden:
                        line = line[tag.end():]
                        break
            else:
                line = ""
                break
        tail = line.lstrip(" \t").lower()
        if tail.startswith("<") and any(f"<{name}>".startswith(tail) for name in _THINK_NAMES):
            continue  # The current snapshot may end partway through a tag.
        if marker := _fence_marker(line):
            fence = marker[1]
        visible.append(line)
    return "".join(visible)


def _live_inline(line):
    """Keep open code spans and link labels readable until Markdown closes."""
    if "`" not in line and "[" not in line:
        return line
    tokens = list(_INLINE.finditer(line))
    next_tick, close_tick, close_paren, parens = {}, {}, {}, []
    for i in range(len(tokens) - 1, -1, -1):
        token = tokens[i][0]
        if token.startswith("`"):
            close_tick[i] = next_tick.get(token, i)
            next_tick[token] = i
        elif token == ")":
            parens.append(i)
        elif token == "(" and parens:
            close_paren[i] = parens.pop()
    brackets, provisional = [], set()
    i = 0
    while i < len(tokens):
        token = tokens[i][0]
        if token.startswith("`"):
            if close_tick[i] == i:
                provisional.add(i)
            i = close_tick[i]
        elif token == "[":
            brackets.append(i)
        elif token == "]" and brackets:
            opening = brackets.pop()
            after = tokens[i].end()
            if after == len(line):
                provisional.add(opening)
            elif line[after] == "(":
                if i + 1 in close_paren:
                    i = close_paren[i + 1]
                else:
                    provisional.add(opening)
        i += 1
    provisional.update(brackets)
    result, pos = [], 0
    for i in sorted(provisional):
        token = tokens[i]
        result.extend((line[pos:token.start()], literal(token[0])))
        pos = token.end()
    result.append(line[pos:])
    return "".join(result)


def _table_cells(line):
    return _PIPE.split(line.strip().removeprefix("|").removesuffix("|"))


def _table_cell_ranges(line):
    start, end = 0, len(line)
    while start < end and line[start].isspace():
        start += 1
    while end > start and line[end - 1].isspace():
        end -= 1
    if start < end and line[start] == "|":
        start += 1
    if end > start and line[end - 1] == "|":
        end -= 1
    for pipe in _PIPE.finditer(line, start, end):
        yield start, pipe.start()
        start = pipe.end()
    yield start, end


def _live_table_header(line, rule, limit):
    if not _PIPE.search(rule):
        return None
    if len(line) + len(rule) <= limit:
        cells = _table_cells(rule)
        if len(_table_cells(line)) != len(cells) or not all(_ALIGN_CELL.fullmatch(cell) for cell in cells):
            return None
        header = _live_inline(line)
        if len(header) + len(rule) <= limit:
            return header, rule, len(cells)

    # A copied header needs only bounded cell previews. Scan offsets in the
    # source so a huge cell or delimiter never becomes a token list.
    alignment = []
    for start, end in _table_cell_ranges(rule):
        cell = _ALIGN_CELL.fullmatch(rule, start, end)
        if not cell or len(alignment) == limit // 16:
            return None
        alignment.append(cell[1] + "---" + cell[2])
    count = len(alignment)
    divider = "| " + " | ".join(alignment) + " |\n"
    width = (limit - len(divider) - 3 * (count + 1) - count) // (6 * count)
    if width < 1:
        return None
    labels = []
    for start, end in _table_cell_ranges(line):
        if len(labels) == count:
            return None
        label = literal(line[start:min(end, start + width)].strip()).replace("|", "&#124;")
        labels.append(label + ("…" if end - start > width else ""))
    if len(labels) == count:
        return "| " + " | ".join(labels) + " |\n", divider, count
    return None


def _live_markdown(text, start=0):
    """Project appendable prose, keeping enough context around a cropped block."""
    fence, fence_open, table = "", "", None
    lines = text.splitlines(keepends=True)
    visible, pos, rule_index = [], 0, -1
    for i, line in enumerate(lines):
        end = pos + len(line)
        at_window = start and pos <= start < end
        cropped = pos < start < end
        marker = _fence_marker(line)
        in_code = bool(fence)
        context = ""
        if fence:
            shown = line
            if at_window:
                context = fence_open
            if _closes_fence(marker, fence):
                fence = ""
        elif marker:
            table = None
            if end == len(text) and not line.endswith(("\n", "\r")):
                shown = line if cropped else literal(line).replace("~", "&#126;")
            else:
                fence, fence_open = marker[1], "" if cropped else line
                shown = line
        else:
            has_pipe = bool(_PIPE.search(line))
            if table and not has_pipe:
                table = None
            if at_window and table:
                context = table[0] if i == rule_index else table[0] + table[1]
            if not table and has_pipe and i + 1 < len(lines):
                table = _live_table_header(line, lines[i + 1], LIVE_TAIL_CHARS if start else CARD_BYTES)
                if table:
                    rule_index = i + 1
            shown = line
            if end > start and not cropped:
                shown = _live_inline(line)
                if has_pipe and not table and line.lstrip().startswith("|"):
                    shown = _PIPE.sub("&#124;", shown)
                elif (table and i > rule_index and end == len(text) and not line.endswith(("\n", "\r"))
                      and (not line.rstrip().endswith("|") or len(_table_cells(line)) != table[2])):
                    shown = "\n" + _PIPE.sub("&#124;", shown)
        if end > start:
            if at_window:
                if len(context) <= LIVE_TAIL_CHARS:
                    visible.append(context)
                elif in_code:
                    fence_open = ""
                if cropped:
                    # A cut inside a long line cannot introduce new Markdown.
                    fragment = line[start - pos:]
                    shown = fragment if in_code else literal(fragment).replace("|", "&#124;")
                    if table and i == rule_index:
                        shown = table[1]
                    elif table and i + 1 == rule_index:
                        shown += "\n" + table[0]
            if in_code and not fence_open:
                shown = literal(shown)
            visible.append(shown)
        pos = end
    if fence and fence_open and visible:
        visible.extend(("" if text.endswith(("\n", "\r")) else "\n", fence))
    return "".join(visible)


def md(content):
    return {"tag": "markdown", "content": content, "text_size": "notation"}


def disclosure(title, elements, *, element_id, expanded=False, indent=True):
    is_round = element_id.startswith("loop_") and element_id != "loop_usage"
    if is_round and elements and indent:
        # Supported native column container; host owns fonts and theme colors.
        elements = [{"tag": "column_set", "flex_mode": "none", "horizontal_spacing": "0px",
                     "padding": "0px 0px 4px 20px",
                     "columns": [{"tag": "column", "width": "weighted", "weight": 1,
                                  "vertical_spacing": "4px", "elements": elements}]}]
    return {"tag": "collapsible_panel", "element_id": element_id, "expanded": expanded,
            "header": {"title": md(title),
                       "icon": {"tag": "standard_icon", "token": "down-small-ccm_outlined", "color": "grey", "size": "16px 16px"},
                       "icon_position": "right", "icon_expanded_angle": -180,
                       "padding": "4px 0px 4px 0px" if is_round else "6px 0px 6px 0px"},
            "padding": "0px", "vertical_spacing": "4px", "elements": elements}


def short_elapsed(value):
    """Missing timing is not zero; measured sub-tenth intervals stay readable."""
    if not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        return '耗时未记录'
    return ('<1ms' if 0 < value < .001 else f'{value * 1000:.0f}ms') if value < 1 else f'{value:.1f}s'


def tool_rows(tools, terminal, *, summary_in_header=False, show_round=False):
    """Group adjacent successes that have the same visible facts."""
    groups = []
    for tool in tools:
        state = tool["state"]
        label = literal(safe_tool_label(tool["label"]))
        iteration = tool.get("iteration", 0) if show_round else 0
        action = tool.get("action", "")
        if action.strip().casefold() in {"running", "执行中", "正在执行", "执行", "运行", tool["label"].strip().casefold()}:
            action = ""
        outcome = tool.get("outcome", "")
        if state == "done" and outcome.strip().casefold() in {
            "完成", "已完成", "读取完成", "核对完成", "成功", "done", "completed", "success"
        }:
            outcome = ""
        detail = " · ".join(dict.fromkeys(literal(x) for x in (tool.get("preview") or action, outcome) if x))
        key = (label, state, detail, iteration)
        if state == "done" and groups and groups[-1][0] == key:
            groups[-1][1].append(tool)
        else:
            groups.append((key, [tool]))
    rows = []
    for (label, state, detail, iteration), calls in groups:
        status = {"done": "✓", "failed": "调用失败", "running": "状态未回传" if terminal else "执行中"}[state]
        measured = [t["elapsed"] for t in calls if "elapsed" in t]
        elapsed = sum(measured)
        timing = (f" · {'累计 ' if len(calls) > 1 else ''}{literal(short_elapsed(elapsed))}" if measured else "")
        if measured and len(measured) != len(calls):
            timing = f" · 已知 {literal(short_elapsed(elapsed))}（{len(measured)}/{len(calls)} 次有计时）"
        count = f" ×{len(calls)}" if len(calls) > 1 else ""
        lead = f"**{label}{count}** · {status}{timing}"
        if iteration:
            lead = f"第 {iteration:02d} 轮 · {lead}"
        if state == "failed":
            lead = f"<font color='red'>{lead}</font>"
        if summary_in_header and len(groups) == 1 and len(calls) == 1:
            if detail:
                rows.append(md(f"<font color='grey'>↳ {detail}</font>"))
            continue
        rows.append(md(lead + (f"\n<font color='grey'>{detail}</font>" if detail else "")))
    return rows


def _counter_group(part):
    """Prevent CJK labels breaking mid-word before a short value. Metadata only."""
    label, space, value = part.partition(" ")
    if not space or len(part) > 16:
        return part
    if label in {"工具", "含推理", "非缓存输入"}:
        label = "\u2060".join(label)
    return label + "\u00a0" + value


def usage_panel(metrics, *, minimal=False, flow=False, layered=False, scene=False):
    """Split the scan line from secondary counters for the native Starflow disclosure."""
    usage = metrics.get("usage")
    missing = "未回报" if metrics.get("eta", {}).get("state") == "finished" else "待回报"
    lines, overview = [], []
    totals_title = ""

    def add(label, parts):
        if parts:
            if flow:
                parts = [_counter_group(part) for part in parts]
            gap = "　" if layered else "  "
            lines.append(f"**{label}**{gap}<font color='grey'>{literal(' · '.join(parts))}</font>")

    timing, calls = [], []
    if "first_body_s" in metrics:
        timing = ["等首段 " + short_elapsed(metrics["first_body_s"]),
                  "产出 " + short_elapsed(metrics.get("output_span_s"))]
    if metrics.get("api_calls") is not None:
        calls.append(f"API {metrics['api_calls']}" + ("" if flow else " 次"))
    if (metrics.get("tools_done") is not None and metrics.get("tools_started") is not None
            and (not layered or metrics["tools_started"])):
        prefix = "工具" if flow else "工具回传"
        calls.append(f"{prefix} {metrics['tools_done']}/{metrics['tools_started']}")
    if layered:
        if timing:
            add("时间", timing)
        elif calls:
            add("调用", calls)
            calls = []
        overview, lines = lines, []
    elif flow:
        add("时间" if timing else "调用", timing + calls)
    else:
        add("时间", timing)
    if isinstance(usage, dict):
        counts = {k: v for k, v in usage.items() if type(v) is int and v >= 0}

        def tokens(key):
            return f"{counts[key]:,}" if key in counts else missing

        totals = [f"输入 {tokens('input')}", f"输出 {tokens('output')}"]
        total_label = "Token" if flow else "用量"
        if flow and {"input", "output"} <= counts.keys():
            total_label += f" {counts['input'] + counts['output']:,}"
        if layered and {"input", "output"} <= counts.keys():
            totals_title = f"**用量**　{counts['input'] + counts['output']:,}\u00a0Token"
            totals_title += "<font color='grey'> · " + " · ".join(map(_counter_group, totals)) + "</font>"
            totals = []
            total_label = "输出"
        if "reasoning" in counts:
            totals.append(f"含推理 {counts['reasoning']:,}")
        add(total_label, totals)
        cache = [f"读取 {tokens('cache_read')}"]
        if {"input", "cache_read", "cache_write"} <= counts.keys():
            uncached = counts["input"] - counts["cache_read"] - counts["cache_write"]
            if uncached >= 0:
                cache.append(f"非缓存输入 {uncached:,}")
        cache.append(f"创建 {tokens('cache_write')}")
        hit = missing
        if {"input", "cache_read"} <= counts.keys():
            hit = cache_hit(counts) or ("不可计算（输入为 0）" if counts["input"] == 0 else "不可计算")
        if not flow or minimal or cache_hit(usage) is None:
            cache.append(f"命中 {hit}")
        add("缓存", cache)
    elif not layered:
        add("用量", [missing])
        add("缓存", [f"命中 {missing}"])

    if minimal and not scene:
        model = safe_model_name(metrics.get("model")) or missing
        speed = output_speed(metrics) or ("不可计算" if isinstance(usage, dict) and "output" in usage else missing)
        if not layered or model != missing or output_speed(metrics):
            add("执行", [f"模型 {model}", f"输出均速 {speed}"])

    if isinstance(metrics.get("cache_warm_s"), int) and metrics["cache_warm_s"] > 0:
        warm_s = metrics["cache_warm_s"]
        warm_label = f"{warm_s // 60}m{warm_s % 60:02d}s" if warm_s >= 60 else f"{warm_s}s"
        lines.append(f"**缓存热态**　余 {warm_label}")

    if not flow or layered:
        add("调用", calls)
    request = []
    model = safe_model_name(metrics.get("model"))
    if flow and not scene and not minimal and model and model != starflow_model(metrics):
        request.append("模型 " + model)
    fallback_model = safe_model_name(metrics.get("fallback_model"))
    if fallback_model:
        request.append("降级 " + fallback_model)
    context = metrics.get("request_context")
    if isinstance(context, dict) and isinstance(context.get("input"), int) and isinstance(context.get("limit"), int) and context["limit"] > 0:
        used, limit = context["input"], context["limit"]
        request.append(f"最近输入 {used:,} / {limit:,}（{used / limit:.1%}）")
    if metrics.get("reasoning_effort"):
        request.append(f"推理强度 {metrics['reasoning_effort']}")
    if isinstance(metrics.get("plan_gauge"), str) and metrics["plan_gauge"].strip():
        request.append("额度 " + literal(metrics["plan_gauge"].strip()[:40]))
    add("请求", request)
    if layered:
        result = [md(row) for row in overview]
        if lines:
            detail = {**md("\n".join(lines)), "element_id": "usage_summary"}
            if totals_title:
                panel = disclosure(totals_title, [detail], element_id="loop_usage")
                panel["header"]["padding"] = "2px 0px 2px 0px"
                result.append(panel)
            else:
                result.append(detail)
        elif totals_title:
            result.append(md(totals_title))
        return result
    return {**md("\n".join(lines)), "element_id": "usage_summary"}


def _meter(ratio: float, width: int = 8) -> str:
    clamped = max(0.0, min(1.0, ratio))
    filled = round(clamped * width)
    return "█" * filled + "░" * (width - filled)


def _short_tok(value: int) -> str:
    if value >= 999_950:
        return f"{value / 1_000_000:.1f}M"
    if value >= 1_000:
        return f"{value / 1000:.1f}K"
    return str(value)


def _en_tool_rows(tools, terminal, *, show_round=False, summary_in_header=False):
    rows, groups = [], []
    for tool in tools:
        state = tool["state"]
        key = (tool.get("iteration", 0) if show_round else 0, safe_tool_label(tool["label"]),
               tool.get("preview", ""), tool.get("outcome", ""), state)
        if state == "done" and groups and groups[-1][0] == key:
            groups[-1][1].append(tool)
        else:
            groups.append((key, [tool]))
    for (iteration, label, preview, outcome, state), calls in groups:
        status = {"done": "✓", "failed": "Failed", "running": "Pending" if terminal else "Running"}[state]
        times = [call["elapsed"] for call in calls if "elapsed" in call]
        timing = ""
        if len(calls) == 1 and times:
            timing = " · " + short_elapsed(times[0])
        elif times:
            timing = " · " + short_elapsed(sum(times))
        count = f" ×{len(calls)}" if len(calls) > 1 else ""
        parts = []
        if preview:
            parts.append(literal(preview))
        if outcome and outcome != preview:
            parts.append(literal(outcome))
        detail = " · ".join(parts)
        lead = f"**{literal(label)}{count}** · {status}{literal(timing)}"
        if iteration:
            lead = f"#{iteration:02d} · {lead}"
        if state == "failed":
            lead = f"<font color='red'>{lead}</font>"
        if summary_in_header and len(groups) == 1 and len(calls) == 1:
            if detail:
                rows.append(md(f"<font color='grey'>↳ {detail}</font>"))
            continue
        rows.append(md(lead + (f"\n<font color='grey'>{detail}</font>" if detail else "")))
    return rows


def _en_kpi_grid(phase, metrics):
    """3-column CardKit 2.0 KPI grid for settled/final cards (full PUT only, never PATCH)."""
    cols = []
    context = metrics.get("request_context")
    if isinstance(context, dict) and isinstance(context.get("input"), int) and isinstance(context.get("limit"), int) and context["limit"] > 0:
        used, limit = context["input"], context["limit"]
        ratio = used / limit
        effort = f" · {metrics['reasoning_effort']}" if metrics.get("reasoning_effort") else ""
        cols.append({
            "tag": "column", "width": "weighted", "weight": 1, "vertical_align": "top",
            "elements": [md(
                f"<font color='grey'>CONTEXT</font>\n"
                f"**{ratio:.0%}**{literal(effort)}\n"
                f"<font color='grey'>{_short_tok(used)} / {_short_tok(limit)}</font>\n"
                f"`{_meter(ratio)}`"
            )],
        })

    usage = metrics.get("usage")
    counts = {k: v for k, v in usage.items() if type(v) is int and v >= 0} if isinstance(usage, dict) else {}
    if {"input", "cache_read"} <= counts.keys() and counts["input"] > 0:
        ratio = counts["cache_read"] / counts["input"]
        sub_parts = [f"{_short_tok(counts['cache_read'])} read"]
        if isinstance(metrics.get("cache_warm_s"), int) and metrics["cache_warm_s"] > 0:
            ws = metrics["cache_warm_s"]
            sub_parts.append(f"warm {ws // 60}m" if ws >= 60 else f"warm {ws}s")
        cols.append({
            "tag": "column", "width": "weighted", "weight": 1, "vertical_align": "top",
            "elements": [md(
                f"<font color='grey'>CACHE</font>\n"
                f"<font color='green'>**{ratio:.1%}**</font>\n"
                f"<font color='grey'>{' · '.join(sub_parts)}</font>\n"
                f"`{_meter(ratio)}`"
            )],
        })

    if {"input", "output"} <= counts.keys():
        tot = counts["input"] + counts["output"]
        extra = []
        if phase.body and (rate := output_speed(metrics)):
            extra.append(rate)
        if counts.get("reasoning", 0) > 0:
            extra.append(f"{counts['reasoning']:,} think")
        tail = f"\n<font color='grey'>{literal(' · '.join(extra))}</font>" if extra else ""
        cols.append({
            "tag": "column", "width": "weighted", "weight": 1, "vertical_align": "top",
            "elements": [md(
                f"<font color='grey'>TOKENS</font>\n"
                f"**{_short_tok(tot)}**\n"
                f"<font color='grey'>{_short_tok(counts['input'])} in · {_short_tok(counts['output'])} out</font>"
                + tail
            )],
        })

    if len(cols) >= 2:
        return {"tag": "column_set", "element_id": "usage_summary", "flex_mode": "none",
                "horizontal_spacing": "12px", "columns": cols}
    return None


def _en_activity_rows(phase, metrics):
    """Intuitive, scannable English telemetry dashboard + compact execution timeline."""
    rows = []
    meta = []
    model = safe_model_name(metrics.get("model"))
    if model:
        meta.append(model)
    tag = metrics.get("session_tag")
    if isinstance(tag, str) and re.fullmatch(r"[A-F0-9]{6}", tag):
        meta.append("#" + tag)
    if metrics.get("api_calls") is not None:
        meta.append(f"{metrics['api_calls']} API")
    if metrics.get("tools_started"):
        meta.append(f"{metrics.get('tools_done', 0)}/{metrics['tools_started']} tools")
    fb = safe_model_name(metrics.get("fallback_model"))
    if fb:
        meta.append(f"fallback: {fb}")
    if meta:
        rows.append(md("<font color='grey'>" + literal("  ·  ".join(meta)) + "</font>"))

    # Settled/final cards use a 3-column KPI grid (full-card PUT).
    # Live cards use compact bars so PATCH /elements/metrics stays column_set-free.
    kpi_grid = _en_kpi_grid(phase, metrics) if phase.terminal else None
    if kpi_grid is not None:
        rows.append(kpi_grid)
        if isinstance(metrics.get("plan_gauge"), str) and metrics["plan_gauge"].strip():
            gauge = metrics["plan_gauge"].strip().replace("周 ", "7d ")
            rows.append(md("<font color='grey'>**Quota**  " + literal(gauge[:40]) + "</font>"))
    else:
        kpi_lines = []
        context = metrics.get("request_context")
        if isinstance(context, dict) and isinstance(context.get("input"), int) and isinstance(context.get("limit"), int) and context["limit"] > 0:
            used, limit = context["input"], context["limit"]
            ratio = used / limit
            bar = _meter(ratio)
            parts = [f"`{bar}` {ratio:.0%}", f"{_short_tok(used)} / {_short_tok(limit)}"]
            if metrics.get("reasoning_effort"):
                parts.append(f"effort: {metrics['reasoning_effort']}")
            kpi_lines.append("**Context**　" + " · ".join(parts))

        usage = metrics.get("usage")
        if isinstance(usage, dict):
            counts = {k: v for k, v in usage.items() if type(v) is int and v >= 0}
            if {"input", "cache_read"} <= counts.keys() and counts["input"] > 0:
                ratio = counts["cache_read"] / counts["input"]
                bar = _meter(ratio)
                cache_parts = [f"`{bar}` {ratio:.1%}", f"{_short_tok(counts['cache_read'])} read"]
                if "cache_write" in counts:
                    miss = counts["input"] - counts["cache_read"] - counts["cache_write"]
                    if miss >= 0:
                        cache_parts.append(f"{_short_tok(miss)} miss")
                if isinstance(metrics.get("cache_warm_s"), int) and metrics["cache_warm_s"] > 0:
                    ws = metrics["cache_warm_s"]
                    wlabel = f"{ws // 60}m{ws % 60:02d}s" if ws >= 60 else f"{ws}s"
                    cache_parts.append(f"warm {wlabel}")
                kpi_lines.append("**Cache**　　" + " · ".join(cache_parts))
            if {"input", "output"} <= counts.keys():
                tot = counts["input"] + counts["output"]
                tok_parts = [f"{_short_tok(tot)} total", f"{_short_tok(counts['input'])} in", f"{_short_tok(counts['output'])} out"]
                if counts.get("reasoning", 0) > 0:
                    tok_parts.append(f"{counts['reasoning']:,} think")
                if phase.body and (rate := output_speed(metrics)):
                    tok_parts.append(rate)
                kpi_lines.append("**Tokens**　 " + " · ".join(tok_parts))

        if isinstance(metrics.get("plan_gauge"), str) and metrics["plan_gauge"].strip():
            gauge = metrics["plan_gauge"].strip().replace("周 ", "7d ")
            kpi_lines.append("**Quota**　　" + literal(gauge[:40]))

        if kpi_lines:
            rows.append({**md("\n".join(kpi_lines)), "element_id": "usage_summary"})

    step_rows = []
    groups = {}
    retained = [tool for key, tool in phase.tools.items() if key != "approval"][-ACTIVITY_VISIBLE_TOOLS:]
    for tool in retained:
        groups.setdefault(tool.get("iteration", 0), []).append(tool)
    observations = {s["iteration"]: s for s in metrics.get("timeline", [])[-TIMELINE_LIMIT:]}
    current = metrics.get("iteration", 0)
    iterations = sorted(set(groups) | set(observations) | ({current} if current else set()))[-TIMELINE_LIMIT:]
    if current > len(iterations):
        step_rows.append(md(f"<font color='grey'>Showing last {len(iterations)} of {current} loops</font>"))
    status_en, _, _ = stage_display(phase, locale="en")
    for iteration in iterations:
        tools = groups.get(iteration, [])
        step = observations.get(iteration)
        number = f"{iteration:02d}" if iteration else "—"
        model_t = f"Think {literal(short_elapsed(step.get('model_elapsed')))}" if (step and step.get("model_elapsed") is not None) else "Think"
        total = max(len(tools), step.get("tools_started", 0) if step else 0)
        details = _en_tool_rows(tools, phase.terminal, summary_in_header=total == 1)
        if total == 1 and len(tools) == 1:
            tool = tools[0]
            state_lbl = {"done": "✓", "failed": "Failed", "running": "Pending" if phase.terminal else "Running"}[tool["state"]]
            label = literal(safe_tool_label(tool["label"]))
            if "elapsed" in tool:
                label += " " + literal(short_elapsed(tool["elapsed"]))
            scolor = {"done": "green", "failed": "red", "running": "grey"}[tool["state"]]
            end = f"**{label}** · <font color='{scolor}'>{state_lbl}</font>"
        elif total:
            done = max(sum(t["state"] != "running" for t in tools), step.get("tools_done", 0) if step else 0)
            failed = sum(t["state"] == "failed" for t in tools)
            end = f"{done}/{total} tools" + (f" · <font color='red'>{failed} failed</font>" if failed else "")
        else:
            if iteration == current and phase.terminal == "final" and phase.mode == "card":
                end = "Answer"
            elif iteration == current and phase.terminal:
                end = status_en
            elif step and step.get("model_active"):
                end = "Generating"
            elif step and step.get("ended"):
                end = "Done"
            else:
                end = "Waiting"
        title = f"<font color='grey'>{number}  {model_t}  →  </font>{end}"
        expanded = any(t["state"] in {"failed", "running"} for t in tools)
        step_rows.append(disclosure(title, details, element_id=f"loop_{iteration}", expanded=expanded, indent=False) if details else md(title))

    if step_rows:
        if rows:
            rows.append({"tag": "hr"})
        rows.extend(step_rows)
    return rows or [md("<font color='grey'>Waiting for first turn…</font>")]


def activity_rows(phase, metrics):
    """Only five recent native rounds and twelve retained tool details enter JSON.

    Collapsing alone is not a size limit: old rounds never enter the client DOM.
    Model intervals are callback boundaries, not private reasoning transcripts.
    """
    if phase.header.get("locale") == "en":
        return _en_activity_rows(phase, metrics)
    flow = phase.header.get("style") == "starflow" and phase.header_layout >= 4
    groups = {}
    retained = [tool for key, tool in phase.tools.items() if key != "approval"][-ACTIVITY_VISIBLE_TOOLS:]
    for tool in retained:
        groups.setdefault(tool.get("iteration", 0), []).append(tool)
    observations = {s["iteration"]: s for s in metrics.get("timeline", [])[-TIMELINE_LIMIT:]}
    current = metrics.get("iteration", 0)
    iterations = sorted(set(groups) | set(observations) | ({current} if current else set()))[-TIMELINE_LIMIT:]
    rows, shown = [], 0
    if metrics.get("progress") and not phase.terminal and (not phase.scene_flow or phase.body):
        from .tool_display import safe_detail
        rows.append(md("进展 · " + literal(safe_detail(metrics["progress"], 180))))
    # Older retained exceptions get a disclosure after the recent rounds.
    earlier = [t for t in retained if t.get("iteration", 0) not in iterations
               and (t["state"] != "done" or t.get("elapsed", 0) >= 10)]
    priority = {"failed": 2, "running": 1, "done": 0}
    critical = sorted(range(len(earlier)), key=lambda i: (priority[earlier[i]["state"]], i), reverse=True)[:3]
    notable = [earlier[i] for i in sorted(critical)]
    status, _, _ = stage_display(phase)
    wait = {"待选择": "等待选择", "待确认": "等待确认"}.get(status)
    if wait:
        rows.append(md(f"{wait} · 暂停估时"))
    elif not phase.terminal and metrics.get("eta", {}).get("state") in {"estimate", "overdue"}:
        remaining = remaining_time_detail(metrics)
        rows.append(md(remaining))
    if current > len(iterations):
        rows.append(md(f"<font color='grey'>共 {current} 轮 · 显示最近 {len(iterations)} 轮</font>"))
    for iteration in iterations:
        tools = groups.get(iteration, [])
        step = observations.get(iteration)
        number = f"{iteration:02d}" if iteration else "—"
        model = f"Think {literal(short_elapsed(step.get('model_elapsed')))}" if step else "Think 未记录"
        if phase.native_flow and (not step or step.get("model_elapsed") is None):
            model = "Think"
        total = max(len(tools), step.get("tools_started", 0) if step else 0)
        details = tool_rows(tools, phase.terminal, summary_in_header=total == 1)
        shown += len(tools)
        if total == 1 and len(tools) == 1:
            tool = tools[0]
            state = {"done": "✓", "failed": "调用失败", "running": "状态未回传" if phase.terminal else "执行中"}[tool["state"]]
            label = literal(safe_tool_label(tool["label"]))
            if "elapsed" in tool:
                label += ' ' + literal(short_elapsed(tool['elapsed']))
            state_color = {"done": "green", "failed": "red", "running": "grey"}[tool["state"]]
            end = f"**{label}** · <font color='{state_color}'>{state}</font>"
        elif total:
            done = max(sum(t["state"] != "running" for t in tools), step.get("tools_done", 0) if step else 0)
            failed = sum(t["state"] == "failed" for t in tools)
            end = f"工具 {done}/{total}"
            if failed:
                end += f" · {'至少 ' if total > len(tools) else ''}{failed} 次失败"
        else:
            if iteration == current and (phase.terminal or wait):
                end = wait or status
                if flow and phase.terminal == "final" and phase.mode == "card":
                    end = "Answer"
            elif step and step.get("model_active"):
                end = "生成中"
            elif step and step.get("ended"):
                end = "本轮结束"
            else:
                end = "阶段待回报"
        title = f"<font color='grey'>{number}  {model}  →</font>  {end}"
        if phase.native_flow:
            title = f"<font color='grey'>{number}　{model}　→　</font>{end}"
        if total > len(tools):
            details.append(md(f"保留 {len(tools)} / {total} 项摘要"))
        expanded = ((phase.header.get("style") != "starflow" and
                     (current <= TIMELINE_LIMIT or iteration == current))
                    or any(t["state"] in {"failed", "running"} for t in tools))
        # The native element endpoint rejects padding on a nested column_set.
        # Tool previews already have their own hanging arrow.
        rows.append(disclosure(title, details, element_id=f"loop_{iteration}", expanded=expanded,
                               indent=not phase.native_flow) if details else md(title))
    if notable:
        old_failures = sum(t['state'] == 'failed' for t in notable)
        failures = f" · {old_failures} 失败" if old_failures else ''
        rows.append(disclosure(f"较早关键调用 {len(notable)} 项{failures}", tool_rows(notable, phase.terminal, show_round=True),
                               element_id="loop_important", indent=not phase.native_flow))
        shown += len(notable)
    count = max(phase.tool_count - ("approval" in phase.tools), metrics.get("tools_started") or 0)
    if count > shown or phase.tool_count_capped:
        lead = "至少" if phase.tool_count_capped else "已记录"
        rows.append(md(f"<font color='grey'>{lead} {count} 次调用 · 保留 {shown} 项摘要</font>"))
    if phase.native_flow:
        facts = usage_panel(metrics, minimal=phase.compact_footer, flow=True, layered=True, scene=phase.scene_flow)
        if phase.scene_flow:
            # Model and topic identify the trace, not the answer. Show once on opening.
            details = []
            title = phase.header.get("title", "")
            if len(title) > 5:
                details.append(title)
            tag = metrics.get("session_tag")
            if isinstance(tag, str) and re.fullmatch(r"[A-F0-9]{6}", tag):
                details.append("#" + tag)
            model = safe_model_name(metrics.get("model"))
            if model:
                details.append(model)
            if phase.compact_footer and phase.body and output_speed(metrics):
                details.append("均速 " + output_speed(metrics))
            if details:
                rows.insert(0, md("<font color='grey'>" + literal("  ·  ".join(details)) + "</font>"))
        if not rows and not facts:
            return [md("<font color='grey'>等待首轮回传</font>")]
        return [*rows, *([{"tag": "hr"}] if facts and rows else []), *facts]
    usage = usage_panel(metrics, minimal=phase.compact_footer, flow=flow)
    divider = [{"tag": "hr"}] if rows else []
    if phase.header.get("style") == "starflow" and not flow:
        return [usage, *divider, *rows]
    return [*rows, *divider, usage]


def stage_display(phase, *, locale=""):
    """Resolve the badge and its companion line from the same observed event state."""
    en = locale == "en"
    if phase.terminal:
        if phase.terminal == "final" and phase.mode == "text":
            return ("Text fallback" if en else "分段答复"), "neutral", ""
        if en:
            label = {"final": "Done", "cancel": "Stopped", "error": "Failed"}.get(phase.terminal, "Ended")
        else:
            label = {"final": "答复完成", "cancel": "已停止", "error": "本次执行未完成"}.get(phase.terminal, "已结束")
        return label, "red" if phase.terminal == "error" else "neutral", ""
    if phase.seal == "closed":
        return ("Ended" if en else "已结束"), "neutral", ""
    if phase.clarify_prompt:
        return ("Choose" if en else "待选择"), "orange", ""
    if (phase.metrics or {}).get("eta", {}).get("state") == "finished":
        return ("Finalizing" if en else "正在定稿"), "neutral", ""
    if phase.metrics and phase.metrics.get("waiting"):
        return ("Confirm" if en else "待确认"), "orange", ("Waiting for confirmation" if en else "等待你的确认")
    if phase.status == "waiting":
        return ("Choose" if en else "待选择"), "orange", ("Waiting for choice" if en else "等待你的选择")
    running = [tool for key, tool in phase.tools.items() if key != "approval" and tool["state"] == "running"]
    if running:
        names = []
        for tool in running:
            label = safe_tool_label(tool["label"])
            if label not in names:
                names.append(label)
        visible = [name if len(name) <= 24 else name[:23] + "…" for name in names[:2]]
        if len(names) > len(visible):
            visible.append("…")
        if en:
            lead = "Running" if len(running) == 1 else f"Parallel ({len(running)})"
            return "Running", "blue", f"{lead} · " + ", ".join(visible)
        lead = "执行中"
        if len(running) > 1:
            lead = "并行调用" if phase.tool_count > len(phase.tools) else f"并行 {len(running)} 项"
        return "调用中", "blue", f"{lead} · " + "、".join(visible)
    if phase.body:
        return ("Streaming" if en else "回复中"), "turquoise", ("" if en else "等待后续输出")
    return ("Thinking" if en else "待首字"), "turquoise", ("" if en else "等待首段回复")


def scene_summary(phase, metrics, status, tool_running, *, locale=""):
    """One native tap target; only the current action competes with the text."""
    en = locale == "en"
    action = ""
    if tool_running:
        tools = [t["label"] for key, t in phase.tools.items() if key != "approval" and t["state"] == "running"]
        if en:
            action = safe_tool_label(tools[0])[:18] if len(tools) == 1 else f"{len(tools)} tools"
        else:
            verbs = {"terminal": "执行命令", "read_file": "读取文件", "write_file": "写入文件",
                     "web_search": "搜索网页", "web_extract": "阅读网页", "delegate_task": "委派任务",
                     "execute_code": "运行代码", "search_files": "搜索文件", "image_generate": "生成图片"}
            action = verbs.get(tools[0], "调用工具") if len(tools) == 1 else "并行调用"
    elif en:
        if phase.terminal == "final" and phase.mode == "card":
            action = "Done"
        elif status != "Streaming":
            action = status
    elif status != "回复中" and not (phase.terminal == "final" and phase.mode == "card"):
        action = "等待首段" if status == "待首字" else status
    if phase.identity.phase:
        prefix = f"Part {phase.identity.phase}" if en else f"补充 {phase.identity.phase}"
        action = prefix + (" · " + action if action else "")
    loop_word = "Loop" if en else "Agentloop"
    loop = loop_word + (f"\u00a0{metrics['iteration']}" if metrics.get("iteration") else "")
    fields = []
    if action:
        if en and action == "Done":
            color = "green"
        else:
            color = "red" if phase.terminal == "error" else "orange" if status in {"待选择", "待确认", "Choose", "Confirm"} else "turquoise"
        fields.append(f"<font color='{color}'>**{literal(action)}**</font>")
    fields.append("**" + loop + "**")
    totals = starflow_line(metrics, minimal=True, reported_only=True, locale=locale)
    if totals:
        fields.append(literal(totals))
    if not phase.compact_footer:
        hit = cache_hit(metrics.get("usage"))
        if hit:
            hit_str = hit.replace(".00%", "%")
            fields.append((f"{hit_str}\u00a0cache") if en else ("命\u2060中\u00a0" + hit_str))
        if phase.body and not tool_running and (rate := output_speed(metrics)):
            fields.append(literal(rate.replace(" ", "\u00a0")))
    return fields[0] + ("<font color='grey'>　" + " · ".join(fields[1:]) + "</font>" if len(fields) > 1 else "")


def render(phase: Phase, *, ripple_key: str = "", masthead_key: str = "", galaxy_key: str = "",
           part_index: int = 0, part_total: int = 0) -> dict:
    metrics = dict(phase.metrics or {})
    locale = phase.header.get("locale", "")
    en = locale == "en"
    continuing = part_index < part_total
    part_label = f"Part {part_index}/{part_total}" if en else f"第 {part_index}/{part_total} 部分"
    transient_done = bool(phase.header.get("transient_banner") and phase.terminal and not part_total)
    status, tag_color, detail = stage_display(phase, locale=locale)
    waiting = bool(phase.clarify_prompt or phase.status == "waiting" or metrics.get("waiting"))
    tool_running = status in {"调用中", "Running"}
    scene_title = scene_summary(phase, metrics, status, tool_running, locale=locale) if phase.scene_flow else ""
    if continuing:
        status, tag_color = part_label, "blue"
    elif part_total and phase.terminal == "final":
        status, tag_color = ("✓ Done" if en else "✓ 已完成"), "green"
    elif phase.identity.phase and not part_total:
        status = (f"Part {phase.identity.phase} · {status}" if en else f"补充答复 {phase.identity.phase} · {status}")

    style = phase.header.get("style", "galaxy")
    themed = style in THEMES
    starflow = style == "starflow"
    flow = starflow and phase.header_layout >= 4
    short_reply = (not part_total and phase.terminal == "final" and phase.mode == "card" and 0 < len(phase.body) <= 60
                   and "\n" not in phase.body and metrics.get("elapsed", 0) <= 8
                   and not phase.tool_count and not phase.tools and not phase.identity.phase
                   and metrics.get("iteration", 0) in (0, 1))
    identity_label = literal(phase.header.get("identity_label", "")) if phase.header.get("identity_label") else ""
    role_badge = literal(phase.header.get("role_badge", "")) if phase.header.get("role_badge") else ""
    role_color = str(phase.header.get("role_color") or "blue")
    brand_name = identity_label or "HERMES"
    brand = md(f"<font color='green'>✦</font>  **{brand_name}**" if short_reply else
               f"<font color='cus-2'>✦</font>  <font color='cus-1'>**{brand_name}**</font>")
    brand["text_size"] = "notation" if short_reply else "normal_v2"
    columns = [{"tag": "column", "width": "weighted", "weight": 1, "vertical_align": "center",
                "elements": [brand]}]
    # The final event can precede the streaming seal acknowledgement.
    animate = phase.activity_motion and not phase.terminal and phase.seal == "open" and not waiting and metrics.get("eta", {}).get("state") != "finished"
    art_key = galaxy_key if animate and galaxy_key else masthead_key
    if art_key and not short_reply:
        engraving = {"tag": "img", "img_key": art_key, "alt": {"tag": "plain_text", "content": ""},
                    "scale_type": "fit_horizontal", "transparent": True, "preview": False}
        columns[0]["weight"] = 2
        columns.append({"tag": "column", "width": "weighted", "weight": 3,
                        "vertical_align": "center", "elements": [engraving]})
    badge = md(f"<text_tag color='{tag_color}'>{status}</text_tag>" if (themed or not short_reply) else
               f"<font color='grey'>{status}</font>")
    columns.append({"tag": "column", "width": "auto", "vertical_align": "center", "elements": [badge]})
    elements = [{"tag": "column_set", "element_id": "status", "flex_mode": "none", "columns": columns,
                 "padding": "0px" if short_reply else "7px 12px 7px 12px", "horizontal_spacing": "8px",
                 **({} if short_reply else {"background_style": "cus-0"})}]
    if themed:
        art = (phase.header.get("gif") if animate else "") or phase.header.get("png", "")
        session_tag = metrics.get("session_tag")
        if not isinstance(session_tag, str) or not re.fullmatch(r"[A-F0-9]{6}", session_tag):
            session_tag = ""
        if starflow:
            if flow:
                art = starflow_art(phase.header, terminal=phase.terminal, waiting=waiting, animate=animate,
                                   tool_running=tool_running, has_body=bool(phase.body))
                if not tool_running:
                    detail = ""  # avoid repeating the header above an empty answer
                elif phase.native_flow:
                    name = detail.partition(" · ")[2]
                    status = status.replace("调用中", name + " 运行中" if len(name) <= 12 and "、" not in name
                                            else detail.partition(" · ")[0])
                    detail = ""
                status = status.replace("答复完成", "已完成").replace("待首字", "生成中")
            shade = "green" if phase.terminal == "final" else "grey" if tag_color == "neutral" else tag_color
            if not part_total:
                badge["content"] = f"<font color='{shade}'>{literal(status)}</font>"
        if phase.scene_flow:
            topic = phase.header.get("title", "")
            scene = SCENES[phase.header["edition"]]
            studio_mode = phase.header.get("header_mode") == "studio" or part_total
            if transient_done:
                elements[0] = compact_identity_header(
                    literal(topic) if len(topic) <= 12 else "",
                    identity_label=identity_label,
                    role_badge=role_badge,
                    role_color=role_color,
                )
            elif studio_mode:
                elapsed_s = metrics.get("elapsed_s", metrics.get("elapsed"))
                if isinstance(elapsed_s, (int, float)) and elapsed_s >= 60:
                    elapsed_txt = f"{int(elapsed_s) // 60}m{int(elapsed_s) % 60:02d}s"
                elif elapsed_s is not None:
                    elapsed_txt = short_elapsed(elapsed_s)
                else:
                    elapsed_txt = ""
                if part_total:
                    badge_txt, badge_col = status, tag_color
                    sub_txt = "" if continuing else part_label
                elif phase.terminal == "final":
                    badge_txt = "✓ Done" if en else "✓ 已完成"
                    badge_col = "green"
                    sub_txt = elapsed_txt
                elif phase.terminal == "error":
                    badge_txt = "Failed" if en else "失败"
                    badge_col = "red"
                    sub_txt = elapsed_txt
                elif phase.terminal == "cancel":
                    badge_txt = "Stopped" if en else "已停止"
                    badge_col = "neutral"
                    sub_txt = elapsed_txt
                elif waiting:
                    badge_txt = ("Choose" if phase.clarify_prompt else "Confirm") if en else ("待选择" if phase.clarify_prompt else "待确认")
                    badge_col = "orange"
                    sub_txt = "Waiting" if en else "等待确认"
                elif tool_running:
                    running_entries = [t for k, t in phase.tools.items() if k != "approval" and t["state"] == "running"]
                    badge_txt = "Running" if en else "调用中"
                    badge_col = "orange"
                    if len(running_entries) == 1:
                        rt = running_entries[0]
                        rt_label = safe_tool_label(rt["label"])
                        rt_preview = str((rt.get("data") or {}).get("preview") or "")
                        if rt_label == "delegate_task" and rt_preview.startswith("↳ Delegate "):
                            target_txt = rt_preview[len("↳ Delegate "):].strip()
                            sub_txt = f"→ {target_txt[:16]}…"
                            badge_col = "purple"
                            badge_txt = "Delegating" if en else "委派中"
                        else:
                            sub_txt = rt_label[:16] + "…"
                    else:
                        sub_txt = f"{len(running_entries)} tools…" if en else f"{len(running_entries)} 项调用…"
                elif phase.body:
                    badge_txt = "Streaming" if en else "输出中"
                    badge_col = "turquoise"
                    sub_txt = ""
                else:
                    badge_txt = "Thinking" if en else "思考中"
                    badge_col = "blue"
                    sub_txt = ""
                elements[0] = studio_scene_header(
                    literal(topic) if len(topic) <= 8 else "",
                    art,
                    scene,
                    identity_label=identity_label,
                    role_badge=role_badge,
                    role_color=role_color,
                    sub_text=literal(sub_txt),
                    badge_text=literal(badge_txt),
                    badge_color=badge_col,
                    locale=locale,
                )
            else:
                elements[0] = scene_header(literal(topic) if len(topic) <= 5 else "", art, scene,
                                           identity_label=identity_label, role_badge=role_badge,
                                           role_color=role_color, locale=locale)
            # The host's public interim message is transient, never part of the
            # cumulative answer, the chat summary or the final read-back.
            if not (phase.body or phase.terminal or waiting) and metrics.get("progress"):
                from .tool_display import safe_detail
                note = safe_detail(public_snapshot(metrics["progress"]), 46)
                if note:
                    elements.append({**md("<font color='grey'>" + literal(note) + "</font>"),
                                     "element_id": "live_note"})
        else:
            if transient_done:
                elements[0] = compact_identity_header(
                    literal(phase.header.get("title", "")),
                    identity_label=identity_label,
                )
            else:
                elements[0] = themed_header(style, literal(phase.header.get("title", "")), art, badge,
                                            layout=phase.header_layout, session_tag=session_tag,
                                            identity_label=identity_label)
        if short_reply and not starflow:
            elements[0]["padding"] = "2px 8px 2px 8px"
    if part_total and not continuing and not phase.scene_flow:
        badge["content"] = f"<font color='grey'>{part_label}</font>  " + badge["content"]
    # Optional recipient attribution bar (kept outside the answer element so
    # body_text() and CardKit update_body streaming stay 100% pure).
    oid = safe_open_id(phase.header.get("recipient_open_id"))
    recipient_name = literal(sanitize_recipient_label(phase.header.get("recipient_name")))
    recipient_role = str(phase.header.get("recipient_role") or "")
    recipient_chat = str(phase.header.get("chat_type") or "")
    if oid or recipient_name or recipient_role in {"owner", "member"}:
        owner = recipient_role == "owner"
        who = f"<at id={oid}></at>" if oid else ""
        if not who and recipient_name:
            mark = "✦ " if owner and recipient_chat != "dm" else ""
            who = f"**{mark}{recipient_name}**"
        if recipient_chat == "dm":
            lead = "↳ DM ·" if en else "↳ 私聊 ·"
            display_who = who or ("**Owner**" if en else "**本人**")
            rec_content = f"<font color='grey'>{lead}</font>  {display_who}"
        else:
            lead = "↳ To" if en else "↳ 回复"
            if owner:
                label, color = ("Owner" if en else "主人"), "indigo"
            else:
                label, color = (("Member" if who else "Group Member") if en else "群成员"), "neutral"
            tag = f"<text_tag color='{color}'>{label}</text_tag>"
            rec_content = "  ".join(filter(None, (f"<font color='grey'>{lead}</font>", who, tag)))
        elements.append({"tag": "markdown", "element_id": "recipient", "text_size": "notation", "content": rec_content})
    # A character costs at least one encoded byte. Skip full serialization for
    # clearly oversized snapshots. The Phase always retains the complete body.
    large_body = len(phase.body) > CARD_BYTES
    if large_body and phase.terminal:
        raise CardBudgetExceeded("full content exceeds project card budget")
    if phase.body:
        answer = {"tag": "markdown", "element_id": "answer",
                  "content": (phase.body if phase.terminal else "" if large_body else _live_markdown(phase.body)),
                  "text_size": "normal_v2"}
        elements.append(answer)
    if phase.clarify_prompt and not phase.terminal:
        elements.append({"tag": "markdown", "element_id": "clarify_prompt", "content": literal(phase.clarify_prompt),
                         "text_size": "normal_v2"})
    if detail and not (starflow and detail == "等待后续输出"):
        continuation = {**md(f"<font color='grey'>{literal(detail)}</font>"), "element_id": "stream_state"}
        if animate and ripple_key and not starflow:
            continuation["icon"] = {"tag": "custom_icon", "img_key": ripple_key}
        elements.append(continuation)
    if not continuing and phase.terminal in {"cancel", "error"}:
        notice_text = (("Partial output preserved." if phase.body else "No complete reply generated.") if en
                       else ("已有内容已保留。" if phase.body else "本次未生成完整答复。"))
        elements.append({"tag": "markdown", "element_id": "notice", "text_size": "notation",
                         "content": notice_text})
    if phase.terminal:
        metrics["eta"] = {**metrics.get("eta", {}), "state": "finished"}
    compact = bool(phase.identity.route.thread)
    if continuing:
        cue = "Continued below ↓" if en else "后续见下方接续卡片 ↓"
        elements.append({**md(f"<font color='grey'>{cue} · {part_label}</font>"),
                         "element_id": "metrics", "text_size": "notation"})
    else:
        # The summary IS the disclosure header: one footer line, no second panel.
        line = (starflow_line(metrics, minimal=phase.compact_footer, reported_only=phase.native_flow,
                              show_rate=bool(phase.body) and not tool_running, locale=locale) if flow else
                metric_lines(metrics, compact=compact, minimal=phase.compact_footer, starflow=starflow)[0])
        content = literal(line)
        loop = str(metrics["iteration"]) if metrics.get("iteration") else "—" if (compact or en) else "待启动"
        number = "" if phase.native_flow and not metrics.get("iteration") else f" {loop}"
        loop_label = "Loop" if en else "Agentloop"
        title = f"**{loop_label}{number}**" + (f"<font color='grey'> · {content}</font>" if line else "")
        rows = activity_rows(phase, metrics)
        if not phase.scene_flow:
            elements.append({"tag": "hr", "element_id": "metrics_rule"})
        elements.append(disclosure(scene_title or title, rows, element_id="metrics"))
        if flow:
            elements[-1]["header"]["padding"] = "2px 0px 2px 0px"
        if phase.terminal == "final" and phase.mode == "card" and not starflow:
            elements[-1]["header"]["title"]["content"] = "✓ " + title
    doc = {"schema": "2.0", "config": {"update_multi": True, "streaming_mode": phase.seal != "closed" and phase.typing,
                                         "summary": {"content": summary_text(phase.body[:1024]) or status},
                                         "streaming_config": {"print_frequency_ms": {"default": 50},
                                                              "print_step": {"default": 2}, "print_strategy": "fast"}},
           "body": {"direction": "vertical", "padding": "12px 12px 10px 12px" if compact else "16px 16px 12px 16px", "vertical_spacing": "4px" if short_reply else "10px", "elements": elements}}
    if flow:
        doc["body"]["vertical_spacing"] = "4px" if short_reply else "6px"
        if phase.typing:
            doc["config"]["streaming_config"] = {"print_frequency_ms": {"default": 40},
                                                  "print_step": {"default": 2}, "print_strategy": "delay"}
    if not short_reply and not starflow:
        doc["config"]["style"] = {"color": {
            "cus-0": {"light_mode": "rgba(29,59,53,1)", "dark_mode": "rgba(34,64,58,1)"},
            "cus-1": {"light_mode": "rgba(247,246,230,1)", "dark_mode": "rgba(247,246,230,1)"},
            "cus-2": {"light_mode": "rgba(235,205,143,1)", "dark_mode": "rgba(235,205,143,1)"},
        }}
    if themed and not starflow:
        doc["config"]["style"] = {"color": colors(THEMES[style])}
    if phase.scene_flow:
        if scene.background and not transient_done:
            doc["config"]["style"] = {"color": colors(scene)}
        doc["body"]["vertical_spacing"] = "8px"
        doc["body"]["padding"] = "10px 12px 10px 12px"
    if large_body or len(json.dumps(doc, ensure_ascii=False).encode()) > CARD_BYTES:
        if phase.terminal and not large_body and not part_total:
            # Keep a borderline report on its original card. Drop the verbose
            # per-round drilldowns first; the original answer, critical calls
            # and usage counters still participate in the final byte check.
            compact_rows = []
            for row in rows:
                round_id = row.get("element_id", "").removeprefix("loop_")
                if row.get("tag") == "collapsible_panel" and round_id.isdecimal():
                    compact_rows.append(md(row["header"]["title"]["content"]))
                else:
                    compact_rows.append(row)
            if compact_rows != rows:
                elements[-1]["elements"] = [md("长文优先展示正文，轮次按摘要呈现。"), *compact_rows]
                if len(json.dumps(doc, ensure_ascii=False).encode()) <= CARD_BYTES:
                    return doc
            # Second-stage compaction for very long replies (~25–28 KB): shrink
            # the collapsed metrics panel body to a single concise line before
            # giving up on the card.
            if elements and elements[-1].get("element_id") == "metrics":
                elements[-1]["elements"] = [md("Long reply — detailed breakdown compacted." if en else "长文优先展示正文，明细已折叠精简。")]
                if len(json.dumps(doc, ensure_ascii=False).encode()) <= CARD_BYTES:
                    return doc
        if phase.terminal or len(phase.body) <= LIVE_TAIL_CHARS:
            raise CardBudgetExceeded("full content exceeds project card budget")
        # Keep a stable beginning while new tokens arrive. Moving the window
        # changes the notice (hence the structure hash) and resets the body in
        # one whole-card update. Within a window CardKit gets appendable text.
        start = ((len(phase.body) - LIVE_TAIL_CHARS + LIVE_TAIL_STEP - 1) // LIVE_TAIL_STEP) * LIVE_TAIL_STEP
        if phase.body[start - 1] != "\n":
            boundary = phase.body.find("\n", start, start + LIVE_TAIL_STEP // 4)
            if boundary >= 0:
                start = boundary + 1
        answer["content"] = _live_markdown(phase.body, start)
        notice = md(f"长文预览 · 第 {start + 1:,} 字起")
        elements.insert(elements.index(answer), {**notice, "element_id": "long_preview_notice"})
        if len(json.dumps(doc, ensure_ascii=False).encode()) > CARD_BYTES:
            raise CardBudgetExceeded("card details exceed project card budget")
    return doc


def body_text(card: dict) -> str:
    body = card.get("body")
    elements = body.get("elements") if isinstance(body, dict) else None
    if not isinstance(elements, list):
        return ""
    return next((e["content"] for e in elements if isinstance(e, dict)
                 and e.get("element_id") == "answer" and e.get("tag") == "markdown"
                 and isinstance(e.get("content"), str)), "")


def opening_phrase(text, *, formatted=False):
    """Use an intact first phrase for bursty prose. Never slice Markdown or a code point cluster."""
    if formatted:
        # Send a complete, self-contained lead with the scene change. The
        # remainder can append natively without first painting a blank card.
        lead = re.match(r"(?:\*\*[^*\r\n\x60\\\[\]<>|]{1,120}\*\*(?=[\s，。！？]|$)"
                        r"|#{1,6} [^*\r\n\x60\\\[\]<>|]{1,96}(?=\r?\n))", text)
        if lead:
            return lead[0]
    match = re.match(r"[A-Za-z0-9\u3400-\u9fff \u3000、（）《》]{3,23}?[。！？，：；,!?]", text)
    if not match:
        match = re.match(r"[\u3400-\u9fff]{10}(?=[\u3400-\u9fff])", text)
    return match[0].rstrip() if match else ""


def flow_frame_hash(card):
    """Only the answer and the last disclosure are independently replaceable."""
    elements = card["body"]["elements"]
    if elements[-1].get("element_id") != "metrics":
        return ""
    return structure_fingerprint({**card, "body": {**card["body"], "elements": elements[:-1]}})


def feishu_markdown_projection(text: str) -> str:
    """One-way, narrowly observed user_card_content formatting conversion.

    Real Feishu readback joins a fenced block to the preceding paragraph,
    doubles code-body newlines, projects heading/rule boundaries, expands
    table separators and removes the blank line after a table. This does not
    strip arbitrary whitespace or change code, cell contents or alignment.
    Unsupported conversions still require the lossless fallback.
    """
    def outside(part):
        lines = part.splitlines(keepends=True)
        heading = lambda line: bool(re.match(r"^#{1,6} \S", line))
        table = lambda line: line.strip().startswith("|") and line.strip().endswith("|")
        list_item = lambda line: bool(re.match(r"^(?:[-+*]|\d+[.)]) \S", line))
        rules = {i for i, line in enumerate(lines) if line.rstrip("\n") == "---"
                 and (i == 0 or lines[i - 1] == "\n")}
        original = list(lines)
        for i, line in enumerate(original):
            if i in rules:
                lines[i] = "<hr>" + ("\n" if line.endswith("\n") else "")
            elif line == "\n" and 0 < i < len(lines) - 1:
                prev, after = original[i - 1], original[i + 1]
                # CardKit preserves boundaries between block constructs, but
                # joins headings and list endings to ordinary paragraphs.
                if ((i + 1 in rules and not list_item(prev)) or
                    (heading(after) and not heading(prev) and not table(prev) and not list_item(prev) and i - 1 not in rules) or
                    (heading(prev) and not heading(after) and not table(after)) or
                    (table(after) and prev.strip() and not heading(prev) and not list_item(prev)
                     and not table(prev) and i - 1 not in rules) or
                    (i - 1 in rules and not after.startswith(("|", "#"))) or
                    # CardKit joins a list to a colon / bold lead-in, and a
                    # hyphen list to a sentence ending in a Chinese full stop.
                    # Keep text, item contents and other paragraph breaks exact.
                    (list_item(after) and (prev.rstrip().endswith(("：", ":"))
                     or (bool(re.search(r"[。！？.!?✅✓☑️✨🌙⭐🔥💡📌👉🎯]\n$", prev)) and after.startswith("- "))
                     or re.fullmatch(r"\*\*[^\n]+\*\*\n?", prev))
                     and not heading(prev) and not table(prev) and not list_item(prev)) or
                    (list_item(prev) and not list_item(after) and i + 1 not in rules
                     and not heading(after) and not table(after))):
                    lines[i] = ""
        for i, line in enumerate(lines):
            if i == 0 or not lines[i - 1].strip().startswith("|"):
                continue
            stripped = line.strip()
            if not (stripped.startswith("|") and stripped.endswith("|")):
                continue
            cells = [c.strip() for c in stripped[1:-1].split("|")]
            if not cells or not all(re.fullmatch(r":?-{3,}:?", c) for c in cells):
                continue
            cells = [(":" if c.startswith(":") else "") + "--------" + (":" if c.endswith(":") else "") for c in cells]
            lines[i] = "| " + " | ".join(cells) + " |" + ("\n" if line.endswith("\n") else "")
            j = i + 1
            while j < len(lines) and lines[j].strip().startswith("|") and lines[j].strip().endswith("|"):
                j += 1
            if (j > i + 1 and j + 1 < len(lines) and lines[j] == "\n"
                    and lines[j + 1].strip() and not heading(lines[j + 1])):
                lines[j] = ""
        # A heading immediately followed by a table gains a blank line in
        # user_card_content, even when the source omitted that boundary.
        result = "".join(line + ("\n" if heading(line) and i + 1 < len(lines) and table(lines[i + 1]) else "")
                         for i, line in enumerate(lines))
        # A list ending the answer is serialized with its closing newline.
        if lines and list_item(lines[-1]) and not result.endswith("\n"):
            result += "\n"
        return result

    result, end = [], 0
    pattern = re.compile(r"^```[A-Za-z0-9_+.-]*\n[\s\S]*?^```(?=\n|$)", re.MULTILINE)
    for match in pattern.finditer(text):
        prefix = outside(text[end:match.start()])
        if prefix.endswith("\n"):
            tail = prefix.rstrip("\n")
            prefix = tail + ("\n" if tail.split("\n")[-1].startswith("|") else "")
        block = match.group()
        opening, code = block[:-3].split("\n", 1)
        result.extend((prefix, opening + "\n" + code.replace("\n", "\n\n") + "```"))
        end = match.end()
    result.append(outside(text[end:]))
    projected = "".join(result)
    # CardKit prepends one line to a leading heading or pipe table. Require
    # a valid rule and matching column count; never trim the observed text.
    first = text.split("\n", 2)
    table_first = False
    if len(first) == 3 and all(line.startswith("|") and line.endswith("|") for line in first[:2]):
        rules = _table_cells(first[1])
        table_first = (len(rules) == len(_table_cells(first[0]))
                       and all(_ALIGN_CELL.fullmatch(cell) for cell in rules))
    return ("\n" if table_first or re.match(r"^#{1,6} \S", text) else "") + projected


_BLOCKQUOTE_LEAD = re.compile(r"^[ \t]*(?:>|&gt;)+[ \t]*", re.MULTILINE)


def _is_md_block_line(line: str) -> bool:
    s = line.strip()
    if not s:
        return False
    return (
        bool(re.match(r"^#{1,6} \S", s))
        or s.startswith((">", "&gt;", "<quote>", "</quote>"))
        or (s.startswith("|") and s.endswith("|"))
        or s in {"---", "<hr>", "<hr/>", "<hr />"}
        or bool(re.match(r"^(?:[-+*]|\d+[.)]) \S", s))
    )


def _canonical_feishu_prose_lines(
    part: str,
    *,
    strip_blockquote_prefix: bool = False,
    known_block_lines: frozenset[str] = frozenset(),
) -> list[str]:
    """Normalize only lossless Feishu CardKit AST layout rewrites on prose lines.

    Preserves every word, digit, CJK character, punctuation, table cell value,
    URL, ordinary paragraph-to-paragraph blank lines, and ordering verbatim;
    only normalizes:
    - blank-line insertion/removal adjacent to Markdown block constructs
      (headings, > blockquotes, pipe tables, lists, ---/<hr>, and segment edges)
    - standalone horizontal rule ``---`` <-> ``<hr>``
    - pipe-table alignment delimiter row expansion/colon shifts (preserving exact column count)
    - standalone empty blockquote markers (``>`` / ``&gt;``) and Feishu blockquote
      marker escaping/stripping (``> text`` / ``>text`` / ``&gt; text`` / ``<quote>``)
    """
    raw_lines = [raw.rstrip() for raw in part.splitlines()]
    norm: list[str] = []
    block_flags: list[bool] = []
    for line in raw_lines:
        stripped = line.strip()
        if not stripped:
            norm.append("")
            block_flags.append(False)
            continue
        # Standalone empty blockquote marker (e.g. ">" or "&gt;") acts as a
        # blank paragraph separator inside a blockquote in Feishu CardKit AST.
        if stripped in {">", "&gt;", "<quote>", "</quote>"}:
            norm.append("")
            block_flags.append(True)
            continue
        if stripped in {"---", "<hr>", "<hr/>", "<hr />"}:
            norm.append("<hr>")
            block_flags.append(True)
            continue
        if stripped.startswith("|") and stripped.endswith("|"):
            cells = [c.strip() for c in stripped[1:-1].split("|")]
            if cells and all(re.fullmatch(r":?-{3,}:?", c) for c in cells):
                # Feishu CardKit may drop or add alignment colons (e.g. --- vs ---:
                # vs :--------) on table separator rows while keeping column count
                # and every header/data cell verbatim.
                norm.append("| " + " | ".join("---" for _ in cells) + " |")
                block_flags.append(True)
                continue
            # Normalize outer padding inside pipe-table cells (e.g. empty cells
            # "| | |" vs "|  |  |") while keeping every cell's exact content verbatim.
            norm.append("| " + " | ".join(cells) + " |")
            block_flags.append(True)
            continue
        is_block = _is_md_block_line(line)
        cleaned = line
        if cleaned.startswith("<quote>"):
            cleaned = cleaned[len("<quote>"):].lstrip()
            is_block = True
        if cleaned.endswith("</quote>"):
            cleaned = cleaned[:-len("</quote>")].rstrip()
            is_block = True
        if _BLOCKQUOTE_LEAD.match(cleaned):
            is_block = True
            body_part = _BLOCKQUOTE_LEAD.sub("", cleaned, count=1)
            cleaned = body_part if strip_blockquote_prefix else ("> " + body_part)
        elif known_block_lines and cleaned in known_block_lines:
            is_block = True
        norm.append(cleaned)
        block_flags.append(is_block)

    # Collapse blank lines ONLY when adjacent to a Markdown block construct or
    # segment boundary (e.g. code fence edge); keep ordinary paragraph-to-paragraph
    # blank lines intact so accidental paragraph joining still fails verification.
    out: list[str] = []
    n = len(norm)
    for i, line in enumerate(norm):
        if line != "":
            out.append(line)
            continue
        if block_flags[i]:
            continue
        prev_idx = next((j for j in range(i - 1, -1, -1) if norm[j] != ""), None)
        next_idx = next((j for j in range(i + 1, n) if norm[j] != ""), None)
        if prev_idx is None or next_idx is None:
            continue
        if block_flags[prev_idx] or block_flags[next_idx]:
            continue
        if not out or out[-1] != "":
            out.append("")
    return out


_INLINE_CODE_RE = re.compile(r"(`+)([^`]+?)\1")
_HTML_LINK_RE = re.compile(
    r"""<a\b(?:[^>"']|"[^"]*"|'[^']*')*?\s+href\s*=\s*(["'])(.*?)\1[^>]*>(.*?)</a>""",
    re.IGNORECASE | re.DOTALL)
_MD_LINK_RE = re.compile(r"""\[([^\]\n]+)\]\(((?:[^()\s]|\([^()\s]*\))+)(?:\s+(?:"[^"]*"|'[^']*'))?\)""")
_URL_TOKEN = re.compile(r"""<(https?://[^<>\x01\s]+)>|https?://[^\s\x01<>"'`|，。；：！？、（）【】《》“”‘’\u3400-\u9fff]+""", re.I)
_URL_AMP = re.compile(r"&(?:amp|#0*38|#x0*26);", re.I)
_HTML_STYLE_TAG_RE = re.compile(r"</?(?:b|strong|i|em|s|del)>", re.IGNORECASE)
_ESC_PUNCT_RE = re.compile(r"\\([\\`*_{}\[\]()#+\-.!|>~])")
_ITALIC_STAR_RE = re.compile(r"(?<!\w)\*([^\s*](?:[^*]*[^\s*])?)\*(?!\w)")


def _strip_inline_md_style(text: str) -> str:
    text = _HTML_STYLE_TAG_RE.sub("", text)
    text = re.sub(r"(\*\*|__|~~)(?!\s)(.+?)(?<!\s)\1", r"\2", text)
    return _ITALIC_STAR_RE.sub(r"\1", text)


def _spacing(text: str) -> str:
    """Preserve ASCII word boundaries, including across line breaks."""
    text = " ".join(text.split())
    return re.sub(r"(?<![A-Za-z0-9]) | (?![A-Za-z0-9])", "", text)


def _url_value(url: str) -> str:
    return _URL_AMP.sub("&", url.strip())


def _link_tokens(text: str):
    """One pass per syntax, shielding extracted destinations from subsequent passes."""
    links = []

    def stash(label, url):
        url = _url_value(url)
        label = _HTML_STYLE_TAG_RE.sub("", label).strip()
        while label and _url_value(label) != url:
            for marker in ("**", "__", "~~", "*"):
                if len(label) > 2 * len(marker) and label.startswith(marker) and label.endswith(marker):
                    label = label[len(marker):-len(marker)].strip()
                    break
            else:
                break
        suffix = ""
        if label and _url_value(label).rstrip(".,;:!?，。；！？") == url:
            suffix = label[len(label.rstrip(".,;:!?，。；！？")):]
            label = ""
        elif _url_value(label) == url:
            label = ""
        links.append((label, url))
        return f"\x01LINK{len(links)-1}\x01" + suffix

    def bare(m):
        if m[1]:
            return stash("", m[1])
        raw = m[0]
        url = raw.rstrip(".,;:!?")
        for left, right in (("(", ")"), ("[", "]"), ("{", "}")):
            extra = url.count(right) - url.count(left)
            if extra > 0:
                url = url[:len(url) - min(extra, len(url) - len(url.rstrip(right)))]
        for marker in ("**", "__", "~~", "*"):
            if url.endswith(marker) and m.string.endswith(marker, 0, m.start()):
                url = url[:-len(marker)]
                break
        return stash("", url) + raw[len(url):]

    text = _HTML_LINK_RE.sub(lambda m: stash(m[3], m[2]), text)
    text = _MD_LINK_RE.sub(lambda m: stash(m[1], m[2]), text)
    text = _URL_TOKEN.sub(bare, text)
    return text, links


def _readback_urls(text: str) -> list[str]:
    work, links = _link_tokens(text)
    urls = []
    for index in re.findall(r"\x01LINK(\d+)\x01", work):
        if len(index) > 8 or int(index) >= len(links):
            continue
        label, url = links[int(index)]
        urls.extend(_url_value(m[1] or m[0]) for m in _URL_TOKEN.finditer(label))
        urls.append(url)
    return urls


def _canonical_prose_semantic(part: str, *, strip_blockquote_prefix: bool = False) -> str:
    """Retain exact code, ordered link destinations and table delimiters."""
    lines = _canonical_feishu_prose_lines(part, strip_blockquote_prefix=strip_blockquote_prefix)
    out = []
    for line in lines:
        if not line:
            continue
        spans = []

        def stash_code(m):
            spans.append(m[0])
            return f"\x01CODE{len(spans)-1}\x01"

        work, links = _link_tokens(_INLINE_CODE_RE.sub(stash_code, line))
        work = re.sub(r"^[ \t]*[-+*][ \t]+(?=[^\d\s])", "- ", work)
        work = re.sub(r"^[ \t]*(\d+)[.)][ \t]+", r"\1. ", work)
        work = _strip_inline_md_style(_ESC_PUNCT_RE.sub(r"\1", unescape(work)))
        work = _spacing(work)
        for idx, (label, url) in enumerate(links):
            label = _spacing(_strip_inline_md_style(_ESC_PUNCT_RE.sub(r"\1", unescape(label))))
            token = f"{label}\x00{url}" if label else url
            work = work.replace(f"\x01LINK{idx}\x01", token)
        for idx, code in enumerate(spans):
            work = work.replace(f"\x01CODE{idx}\x01", code)
        out.append(work)
    return "\n".join(out)


def _canonical_prose_nonws(part: str, *, strip_blockquote_prefix: bool = False) -> str:
    lines = _canonical_feishu_prose_lines(part, strip_blockquote_prefix=strip_blockquote_prefix)
    return _spacing("\n".join(lines))


class ReadbackVerdict(str, Enum):
    VERIFIED = "verified"
    PROJECTION_UNCERTAIN = "projection_uncertain"
    UNVERIFIABLE = "unverifiable"
    MISMATCH = "mismatch"


@dataclass(frozen=True)
class ReadbackResult:
    verdict: ReadbackVerdict
    branch: str
    summary: str


# Adjacent projected blocks can share a line (closing and opening runs touch).
_READBACK_FENCE = re.compile(r"(`{3,}+|~{3,}+)([^`~\r\n]*)\r?\n([\s\S]*?)\1")
_RETIREMENT_NOTICES = {
    "Full reply sent as text.", "Partial reply sent as text.",
    "完整答复改用分段文本发送。", "已生成的部分改用文本发送。",
}


def _prose_branch(op: str, ep: str, studio: bool) -> str:
    if _canonical_feishu_prose_lines(op) == _canonical_feishu_prose_lines(ep):
        return "canonical_prose"
    has_bq = bool(_BLOCKQUOTE_LEAD.search(ep))
    if has_bq:
        quoted = frozenset(
            _BLOCKQUOTE_LEAD.sub("", raw.rstrip(), count=1)
            for raw in ep.splitlines()
            if _BLOCKQUOTE_LEAD.match(raw.rstrip()) and raw.strip() not in {">", "&gt;"}
        )
        if (_canonical_feishu_prose_lines(op, strip_blockquote_prefix=True, known_block_lines=quoted)
                == _canonical_feishu_prose_lines(ep, strip_blockquote_prefix=True, known_block_lines=quoted)):
            return "blockquote_prose"
    if studio:
        for normalize, branch in ((_canonical_prose_nonws, "nonws_prose"),
                                  (_canonical_prose_semantic, "semantic_prose")):
            if normalize(op, strip_blockquote_prefix=has_bq) == normalize(ep, strip_blockquote_prefix=has_bq):
                return branch
    return "prose_mismatch"


def _compare_blocks(observed, expected, obs, exp, studio):
    if not observed.strip() or not expected.strip():
        return False, "empty"
    if len(exp) != len(obs):
        return False, "code_fence_count"
    for oc, ec in zip(obs, exp):
        if oc.group(1, 2) != ec.group(1, 2):
            return False, "code_open"
        if oc[3] not in (ec[3], ec[3].replace("\n", "\n\n")):
            return False, "code_body"

    # Report the strongest normalization actually required, even if the last
    # prose segment happens to be empty or exact.
    levels = ("canonical_prose", "blockquote_prose", "nonws_prose", "semantic_prose")
    level = oi = ei = 0
    for oc, ec in [*zip(obs, exp), (None, None)]:
        op = observed[oi:oc.start() if oc else None]
        ep = expected[ei:ec.start() if ec else None]
        branch = _prose_branch(op, ep, studio)
        if branch == "prose_mismatch":
            return False, branch
        level = max(level, levels.index(branch))
        if oc and ec:
            oi, ei = oc.end(), ec.end()
    return True, levels[level]


_TEXT_FENCES = {"", "text", "txt", "plain", "ascii", "diagram", "plaintext"}
_NUMBER = re.compile(r"[+\-−]?\d+(?:[.,]\d+)*(?:[%％])?")
_OPERATOR = re.compile(r">=|<=|!=|==|&&|\|\||[<>=≤≥≠]")


def _code_lines(block, *, plain=None):
    if plain is None:
        plain = block[2].strip().lower() in _TEXT_FENCES
    clean = str.strip if plain else str.rstrip
    return [clean(line) for line in block[3].splitlines() if line.strip()]


def _code_check(expected, observed):
    if len(expected) != len(observed):
        return False, False
    exact = True
    for ec, oc in zip(expected, observed):
        plain = all(m[2].strip().lower() in _TEXT_FENCES for m in (ec, oc))
        a, b = _code_lines(ec, plain=plain), _code_lines(oc, plain=plain)
        if a == b:
            continue
        exact = False
        # Display transformations may explain this difference but cannot prove
        # executable indentation or altered code. Never confirm on this path.
        def display(lines):
            return [re.sub(r"\s+", " ", unescape(line).strip()) if plain else unescape(line)
                    for line in lines]
        if display(a) != display(b):
            return False, False
    return exact, True


def _prose_parts(text):
    return _READBACK_FENCE.sub("\n\x00FENCE\x00\n", text)


def _content_stream(text: str) -> str:
    # Do not discard punctuation, signs, inline operators or emoji.
    return _canonical_prose_semantic(_prose_parts(text), strip_blockquote_prefix=True)


def _protected(text):
    prose = _prose_parts(text)
    inline = tuple(m[0] for m in _INLINE_CODE_RE.finditer(prose))
    work, _ = _link_tokens(prose)
    # Two adjacent cell boundaries denote an empty cell, not logical OR.
    # Keep the explicit per-row check below even when padding changes.
    work = re.sub(r"(?m)^[ \t]*\|[^\n]*\|[ \t]*$", lambda m: m[0].replace("|", " | "), work)
    # Quoted numeric comparisons such as "> 10" must retain the operator.
    work = re.sub(r"(?m)^(?:>|&gt;)+(?![ \t]*[=+\-0-9])", "", work)
    work = re.sub(r"</?(?:quote|hr|br|strong|b|i|em|del|s)\s*/?>", "", work, flags=re.I)
    work = re.sub(r"(?m)^\s*[-+*]\s+(?=\S)", "", work)
    work = unescape(work)
    tables = tuple(_canonical_prose_semantic(line) for line in prose.splitlines()
                   if line.strip().startswith("|") and line.strip().endswith("|"))
    # Ignore token indices: HTML and Markdown links can be mixed in either order.
    work = re.sub(r"\x01LINK\d+\x01", "", work)
    return (inline, _NUMBER.findall(work), _OPERATOR.findall(work), tables,
            re.findall(r"[✅❌⚠→↓↑←✔✘✓✗]\ufe0f?", prose))


def _display_only(text):
    """A second, deliberately non-authoritative view for review-only outcomes."""
    text = re.sub(r"(?m)^[ \t]*\d+[.)][ \t]+", "LIST ", text)
    text = re.sub(r"(?i)<sup>(\d+)</sup>", r"[\1]", text)
    text = re.sub(r"(?m)^[ \t]*(?:(?:>|&gt;)[ \t]*)+(?=[^\d=+\-\s])", "", text)
    text = re.sub(r"(?m)^\*{3,}$", "---", text)
    text = re.sub(r"(?i)</?(?:br|quote|code|font|span|strong|em|sup|b|i|hr)(?:\s+[^<>]*)?\s*/?>", "", text)
    # Unknown paired emphasis wrappers can justify review, never confirmation.
    text = re.sub(r"(?i)<((?!a\b)[a-z][a-z0-9]*)>([^<>]*)</\1>", r"\2", text)
    text = re.sub(r"(?m)^---$", "", text)
    return _spacing(_content_stream(text).translate(str.maketrans("（）“”‘’", "()\"\"''")))


def verify_feishu_card_readback(
    observed: str, expected: str, *, allow_projection_uncertain: bool = False,
    allow_layout_whitespace: bool = False,
) -> ReadbackResult:
    """Only acknowledged Studio finals may keep an unexplained projection."""
    if expected.strip() and observed == expected:
        return ReadbackResult(ReadbackVerdict.VERIFIED, "exact", "")
    if expected.strip() and observed == feishu_markdown_projection(expected):
        return ReadbackResult(ReadbackVerdict.VERIFIED, "projection", "")

    exp = list(_READBACK_FENCE.finditer(expected))
    obs = list(_READBACK_FENCE.finditer(observed))
    urls_ok = _readback_urls(expected) == _readback_urls(observed)
    exp_protected, obs_protected = _protected(expected), _protected(observed)
    protected_ok = exp_protected == obs_protected
    passed, branch = _compare_blocks(observed, expected, obs, exp,
                                     allow_layout_whitespace or allow_projection_uncertain)
    if not urls_ok:
        branch = "missing_url"
    elif passed and protected_ok:
        return ReadbackResult(ReadbackVerdict.VERIFIED, branch, "")
    elif passed:
        branch = "protected_content"

    e, o = _content_stream(expected), _content_stream(observed)
    head_ok = bool(e) and e[:24] == o[:24]
    tail_ok = bool(e) and e[-24:] == o[-24:]
    length_ok = bool(observed.strip()) and len(observed.strip()) >= int(len(expected.strip()) * .90)
    code_ok, code_display = _code_check(exp, obs)
    verdict = ReadbackVerdict.MISMATCH
    if (allow_projection_uncertain and length_ok and observed.strip() not in _RETIREMENT_NOTICES
            and urls_ok and code_display):
        if head_ok and tail_ok and e == o and protected_ok and code_ok:
            verdict = ReadbackVerdict.PROJECTION_UNCERTAIN
        elif (exp_protected[0] == obs_protected[0] and (e != o or not code_ok)
              and _display_only(expected) == _display_only(observed)):
            verdict = ReadbackVerdict.UNVERIFIABLE
    summary = (f"verdict={verdict.value} branch={branch} exp_len={len(expected)} obs_len={len(observed)} "
               f"exp_fences={len(exp)} obs_fences={len(obs)} head_ok={head_ok} tail_ok={tail_ok} "
               f"urls_ok={urls_ok} length_ok={length_ok} code_ok={code_ok} content_ok={e == o} "
               f"protected_ok={protected_ok}")
    return ReadbackResult(verdict, branch, summary)


def feishu_card_content_equivalent(
    observed: str, expected: str, *, allow_layout_whitespace: bool = False,
) -> bool:
    """Compatibility API. Uncertain projections never count as strict equivalence."""
    return verify_feishu_card_readback(
        observed, expected, allow_layout_whitespace=allow_layout_whitespace,
    ).verdict is ReadbackVerdict.VERIFIED


def describe_feishu_readback_mismatch(observed: str, expected: str) -> str:
    """Return a zero-content structural summary of the first readback difference."""
    def _kind(line: str) -> str:
        s = line.strip()
        if not s:
            return "blank"
        if s in {"---", "<hr>", "<hr/>", "<hr />"}:
            return "hr"
        if re.match(r"^#{1,6} ", s):
            return "heading"
        if s.startswith((">", "&gt;", "<quote>")):
            return "blockquote"
        if s.startswith("|") and s.endswith("|"):
            cells = [c.strip() for c in s[1:-1].split("|")]
            if cells and all(re.fullmatch(r":?-{3,}:?", c) for c in cells):
                return "table_sep"
            return "table_row"
        if re.match(r"^(?:[-+*]|\d+[.)]) ", s):
            return "list"
        if s.startswith("```"):
            return "fence"
        if "](" in s or "<a " in s:
            return "link"
        return "para"

    exp_lines = _canonical_feishu_prose_lines(expected, strip_blockquote_prefix=bool(_BLOCKQUOTE_LEAD.search(expected)))
    obs_lines = _canonical_feishu_prose_lines(observed, strip_blockquote_prefix=bool(_BLOCKQUOTE_LEAD.search(expected)))
    diff_idx = -1
    exp_k = obs_k = "eof"
    for i in range(max(len(exp_lines), len(obs_lines))):
        el = exp_lines[i] if i < len(exp_lines) else None
        ol = obs_lines[i] if i < len(obs_lines) else None
        if el != ol:
            diff_idx = i
            exp_k = _kind(el) if el is not None else "eof"
            obs_k = _kind(ol) if ol is not None else "eof"
            break
    return (
        f"exp_len={len(expected)} obs_len={len(observed)} "
        f"exp_lines={len(exp_lines)} obs_lines={len(obs_lines)} "
        f"diff_idx={diff_idx} exp_kind={exp_k} obs_kind={obs_k}"
    )


def fingerprint(card: dict) -> str:
    # Streaming closure is an independent transport state, not a body change.
    normalized = dict(card)
    normalized["config"] = {k: v for k, v in card.get("config", {}).items() if k != "streaming_mode"}
    return digest(json.dumps(normalized, ensure_ascii=False, sort_keys=True))


def structure_fingerprint(card: dict) -> str:
    """Ignore changing answer text and preview summary, retain every other field."""
    normalized = deepcopy(card)
    normalized.get("config", {}).pop("summary", None)
    for element in normalized.get("body", {}).get("elements", []):
        if element.get("element_id") == "answer":
            element["content"] = ""
    return fingerprint(normalized)


def _markdown_blocks(text, size):
    """Ranges of fenced blocks and contiguous pipe-table rows that fit one message."""
    fence = ""
    start, offset = 0, 0
    table = False
    for line in text.splitlines(keepends=True):
        end = offset + len(line)
        stripped = line.rstrip("\r\n").lstrip(" ")
        if table and not stripped.startswith("|"):
            if offset - start <= size:
                yield start, offset
            table = False
        marker = re.match(r"^[ ]{0,3}(`{3,}|~{3,})(.*)$", line.rstrip("\r\n"))
        if fence:
            if marker and marker[1].startswith(fence) and not marker[2].strip():
                if end - start <= size:
                    yield start, end
                fence = ""
        elif marker:
            fence, start = marker[1], offset
        elif stripped.startswith("|") and not table:
            table, start = True, offset
        offset = end
    if (table or fence) and offset - start <= size:
        yield start, offset


def card_chunks(text: str, max_bytes: int = 18_000) -> list[str]:
    """Pack exact UTF-8 slices, keeping any fence or table that fits on one card."""
    if max_bytes < 1:
        raise ValueError("card byte limit must be positive")
    encoded = text.encode()
    if len(encoded) <= max_bytes:
        return [text] if text else []
    blocks = _markdown_blocks(text, len(text))
    block = next(blocks, None)
    parts, start, offset = [], 0, 0
    while len(encoded) - offset > max_bytes:
        # Only the upper bound can bisect a code point. Slice the original
        # text for output so a partial character stays on the following card.
        window = encoded[offset:offset + max_bytes].decode("utf-8", errors="ignore")
        if not window:
            raise ValueError("card byte limit cannot fit a single character")
        end = start + len(window)
        if len(window) > 1 and text[end - 1:end + 1] == "\r\n":
            end -= 1
        cut = 0
        for match in re.finditer(r"\n(?:\r?\n|(?= {0,3}#{1,6}[ \t]))", text[start:end]):
            cut = start + match.end()
        if not cut:
            line = text.rfind("\n", start, end)
            cut = line + 1 if line >= start else end
        while block and block[1] <= cut:
            block = next(blocks, None)
        if block and block[0] < cut:
            if block[1] <= end:
                cut = block[1]
            elif block[0] > start:
                cut = block[0]
        parts.append(text[start:cut])
        offset += len(parts[-1].encode())
        start = cut
    if start < len(text):
        parts.append(text[start:])
    return parts


def chunks(text: str, size: int = 3000) -> list[str]:
    """Prefer a paragraph or line boundary in the latter half of each part."""
    if size < 1:
        raise ValueError("chunk size must be positive")
    if len(text) <= size:
        return [text] if text else []
    blocks = _markdown_blocks(text, size)
    block = next(blocks, None)
    parts, start = [], 0
    while len(text) - start > size:
        end = start + size
        if size > 1 and text[end - 1:end + 1] == "\r\n":
            end -= 1
        low = start + size // 2
        lf = text.rfind("\n\n", low, end)
        crlf = text.rfind("\n\r\n", low, end)
        paragraph = max(lf + 2 if lf >= 0 else 0, crlf + 3 if crlf >= 0 else 0)
        line = text.rfind("\n", low, end)
        cut = paragraph or (line + 1 if line >= 0 else end)
        while block and block[1] <= cut:
            block = next(blocks, None)
        if block and block[0] < cut:
            cut = block[0] if start < block[0] else block[1]
        parts.append(text[start:cut])
        start = cut
    if start < len(text):
        parts.append(text[start:])
    return parts
