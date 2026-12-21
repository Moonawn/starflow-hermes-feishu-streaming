<div align="center">

# Starflow

### Native Feishu / Lark CardKit 2.0 Streaming Plugin for Hermes Agent v1.0+

**Follow the progress. Keep the answer clear.**

[简体中文](README.md) · **English**

[![Hermes Agent](https://img.shields.io/badge/Hermes%20Agent-v1.0%2B-6E56CF.svg)](https://github.com/Moonawn/starflow-hermes-feishu-streaming) [![Feishu CardKit](https://img.shields.io/badge/Feishu-CardKit%202.0-00B96B.svg)](https://open.feishu.cn/document/cardkit-v1/streaming-updates-openapi-overview) [![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](https://www.python.org/) [![CI](https://github.com/Moonawn/starflow-hermes-feishu-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/Moonawn/starflow-hermes-feishu-streaming/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[Highlights](#highlights) · [Preview](#preview) · [Themes & Config](#themes--configuration) · [Quick Start](#quick-start) · [Architecture & Health](#architecture--diagnostics)

</div>

---

**Starflow** is a Python-native Feishu / Lark streaming plugin built for **Hermes Agent `v1.0+`**. Powered by Feishu **CardKit 2.0** and Hermes's in-process platform plugin architecture, it delivers real-time streaming answers, collapsible Agentloop telemetry, multi-agent role attribution, and split-card continuation for long responses.

> **Compatibility baseline**: Built for **Hermes Agent `v1.0+`** (live-verified on `v1.0.7` Multiplex multi-profile gateways; legacy `0.22.x` hosts are no longer targeted). Detailed guides are available in [Installation](docs/installation.md) and [Interaction Design](docs/interaction-design.md).

![Starflow · Hermes Feishu streaming answers and independent conversations](assets/cover.png)

---

## Highlights

| Area | What Starflow delivers |
| :--- | :--- |
| **CardKit 2.0 Live Streaming** | Real-time incremental card streaming with optional early thinking-card reveal (`thinking_card_delay_s`) and HTTP Keep-Alive pooling |
| **Studio Themes** | Built-in **Veil (洄光)**, **Dust (浮念)**, and **River (月下行舟)** themes with animated wait / tool / write loops that settle cleanly on completion or confirmation prompts (`Confirm` / `Choose`) |
| **Multi-Agent Roles & Group `@` Attribution** | Distinct badges and colors per agent profile (`role_badge` / `role_color`, plus `Delegating → <target>`), and native CardKit `<at id=open_id></at>` recipient attribution in group chats without hardcoded alias tables |
| **Zero-Repetition Multi-Card Continuation** | Replies exceeding the 28.5 KB card payload budget split cleanly along paragraph, table, and code-fence boundaries into `Part 1/N → Part N/N` continuation cards |
| **Non-Destructive Final Delivery** | Durable delivery state machine backed by real final-write receipts (`final_ack_hash`) and positive-damage detection — ACKed Studio cards are kept and sealed cleanly rather than wiped on benign Feishu Markdown re-serialization |
| **Agentloop & True Telemetry** | Compact footer showing **Loop · elapsed · model · tokens · cache hit · output rate**, expanding on demand into per-round tool calls and usage from native host callbacks |
| **Native Sessions & Parallel Threads** | Integrates with Hermes `v1.0+` `/resume` session switching, parallel Feishu threads, `/queue` sequencing, and read-only health inspection via `scripts/doctor.py` |

---

## Preview

The answer stays clean and readable while execution details remain collapsed until needed.

![Streamed answer and compact metrics footer](assets/streaming.png)

<details>
<summary><strong>Expand Agentloop: per-round tool calls, cache, and usage</strong></summary>

![Expanded Agentloop and usage](assets/agentloop.png)

Calls are grouped by round with timing and sanitized summaries, highlighting key failures while bounding visible history on long runs.

</details>

<details>
<summary><strong>Switch sessions and open parallel threads</strong></summary>

![Session panel and two independent threads](assets/sessions.png)

Backed by native Hermes `v1.0+` context and permissions; active sessions stay protected in place while parallel tasks run in separate threads.

</details>

<details>
<summary><strong>Live Feishu Web capture: nested disclosure controls</strong></summary>

![Agentloop disclosure in the actual Feishu Web client](assets/feishu-web-demo.gif)

Light-mode screenshots above come from the local offline renderer with synthetic data; the GIF captures real Feishu Web interaction ([static image](assets/feishu-web.png)).

</details>

---

## Themes & Configuration

### 1. Per-Topic Theme Switching (Hermes `v1.0+`)

Run `/resume` inside any DM or group topic (applies from the next reply and persists across upgrades):

| Action | Command | Notes |
| :--- | :--- | :--- |
| Starflow default (Veil) | `/resume style starflow` or `/resume style veil` | Deep luminous ribbon; optional custom title suffix |
| Light surface (Dust) | `/resume style dust` | Subtle particles adapting to light/dark Feishu themes |
| Moonlit River | `/resume style river` | Classic calm river header |
| Reset to default | `/resume style galaxy` | Restores standard compact style |

### 2. Profile Identity & Behavior (`identity.json`)

Place `identity.json` inside each profile's Starflow data directory (e.g. `~/.hermes/moonawn-feishu/identity.json` or `~/.hermes/profiles/work/moonawn-feishu/identity.json`):

```json
{
  "label": "Work",
  "role_badge": "Subagent",
  "role_color": "blue",
  "default_style": "dust",
  "locale": "en",
  "header_mode": "studio",
  "transient_banner": false,
  "show_recipient": "group",
  "thinking_card_delay_s": 3.0,
  "oversize_mode": "split_cards"
}
```

---

## Quick Start

### Requirements

- **Hermes Agent `v1.0+`** (with `streaming.enabled: true` and `display.show_reasoning: false` so live deltas stream into cards)
- **Python 3.11+** (macOS / Linux, zero external runtime dependencies; reuses the host's Feishu SDK and credentials)

### Verify & Build from Source

```sh
git clone https://github.com/Moonawn/starflow-hermes-feishu-streaming.git
cd starflow-hermes-feishu-streaming

# Run the offline unit test suite (400+ tests)
PYTHONPATH=src python3 -m unittest discover -s tests -q

# Run the public-tree sanitization check
python3 scripts/check_public_tree.py

# Build release ZIP and SHA-256 manifest
python3 scripts/build_release.py
```

Outputs `dist/moonawn-feishu-<version>.zip`. Follow [installation & rollback](docs/installation.md) to attach to a profile. Avoid running multiple Feishu streaming plugins on the same profile simultaneously, and bypass HTTP proxies for `open.feishu.cn,.feishu.cn,.larkoffice.com` via `NO_PROXY` for low-latency CardKit updates.

---

## Architecture & Diagnostics

- **Streaming cadence**: Determined by two layers — real model token generation coalesced at a `0.25s` minimum push interval (`Coalescer`), paired with Feishu CardKit 2.0's adaptive client typewriter config (`40ms / 2 chars / fast` in Starflow mode so slow models stay smooth while fast models catch up automatically; `50ms / 2 chars / fast` in standard mode).
- **Read-only health check**: Run `python3 scripts/doctor.py` to verify host disk headroom, direct Feishu proxy bypass, all 20 adapter contract signatures, streaming config, and event-loop lag across profiles.
- **Zero-content logs**: Operational logs never emit user prose, URLs, or secrets; only the latest local readback mismatch diff is written atomically (`0600`) beside `delivery.db` for diagnostics.

<details>
<summary><strong>Documentation & Offline Preview</strong></summary>

- [Architecture](docs/architecture.md) · [Feishu API Contract](docs/feishu-api-contract.md) · [Session Experience](docs/session-experience.md)
- [Acceptance & Scope](docs/acceptance.md) · [Regression Suite](docs/regression-suite.md)
- [Offline Interactive Study (preview/starflow.html)](preview/starflow.html): open locally in a browser for visual design inspection.

</details>

---

<div align="center">

Inspired by the card design in the [official OpenClaw Feishu plugin](https://github.com/larksuite/openclaw-lark) and earlier maintenance of [HLS fork](https://github.com/Moonawn/hermes-lark-streaming) ([upstream](https://github.com/Aowen-Nowor/hermes-lark-streaming)).

[Credits](ACKNOWLEDGEMENTS.md) · [Third-Party Notices](docs/THIRD_PARTY_NOTICES.md) · [Issues](https://github.com/Moonawn/starflow-hermes-feishu-streaming/issues) · [MIT License](LICENSE) · [简体中文](README.md)

Copyright © 2026 Moonawn

</div>
