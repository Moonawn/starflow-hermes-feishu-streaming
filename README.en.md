<div align="center">

# Starflow · 星流

### Native Feishu / Lark CardKit 2.0 Streaming Layer for Hermes Agent v1.0+

**Follow the progress. Keep the answer clear.**

[简体中文](README.md) · **English**

[![Hermes Agent](https://img.shields.io/badge/Hermes%20Agent-v1.0%2B-6E56CF.svg)](https://github.com/Moonawn/starflow-hermes-feishu-streaming) [![Feishu CardKit](https://img.shields.io/badge/Feishu-CardKit%202.0-00B96B.svg)](https://open.feishu.cn/document/cardkit-v1/streaming-updates-openapi-overview) [![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](https://www.python.org/) [![CI](https://github.com/Moonawn/starflow-hermes-feishu-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/Moonawn/starflow-hermes-feishu-streaming/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[Live Showcase](#live-showcase) · [Highlights](#highlights) · [Themes & Config](#themes--configuration) · [Quick Start](#quick-start) · [Architecture & Diagnostics](#architecture--diagnostics) · [Roadmap](#roadmap)

</div>

---

**Starflow (星流)** is a Python-native Feishu / Lark streaming interaction layer built for **Hermes Agent `v1.0+`**. Powered by Feishu **CardKit 2.0** and Hermes's in-process platform plugin architecture, it turns long-running reasoning, multi-round tool calls, multi-agent delegation, and 10,000+ character Markdown responses into calm, reliable, collapsible streaming cards.

> **Compatibility baseline**: Built for **Hermes Agent `v1.0+`** (live-verified on `v1.0.7` Multiplex multi-profile gateways with lossless split-card continuation and `40ms` adaptive fast typewriter rendering; legacy `0.22.x` hosts are no longer targeted). Detailed guides live in [Installation](docs/installation.md) and [Interaction Design](docs/interaction-design.md).

![Starflow · Hermes Feishu streaming answers and independent conversations](assets/cover.png)

---

## Live Showcase

### 1. Real Feishu Web Capture: Collapsible Agentloop Telemetry

Answers stay front and center while execution rounds, sanitized tool summaries, cache hits, and token breakdowns remain neatly collapsed until needed:

<div align="center">

![Agentloop disclosure in the actual Feishu Web client](assets/feishu-web-demo.gif)

<sub>Recorded directly in the Feishu Web client · <a href="assets/feishu-web.png">View static image</a></sub>

</div>

### 2. Starflow Studio Motion: State-Aware Animated Headers

Each Studio theme dynamically transitions across **Waiting → Tool Running → Writing** and settles cleanly onto a static frame on completion or human confirmation (`Confirm` / `Choose`):

| Theme | Waiting | Tool Running | Writing | Settled |
| :--- | :---: | :---: | :---: | :---: |
| **Veil (洄光)**<br>Deep luminous ribbon | ![Veil Wait](src/moonawn_feishu/art/veil-wait.gif) | ![Veil Tool](src/moonawn_feishu/art/veil-tool.gif) | ![Veil Write](src/moonawn_feishu/art/veil-write.gif) | ![Veil Settled](src/moonawn_feishu/art/veil-still.png) |
| **Dust (浮念)**<br>Transparent particles (light/dark native) | ![Dust Wait](src/moonawn_feishu/art/dust-wait.gif) | ![Dust Tool](src/moonawn_feishu/art/dust-tool.gif) | ![Dust Write](src/moonawn_feishu/art/dust-write.gif) | ![Dust Settled](src/moonawn_feishu/art/dust-still.png) |

<details>
<summary><strong>More screenshots: Streamed reply, expanded Agentloop, and parallel sessions</strong></summary>

#### Streamed Answer & Compact Metrics Footer

![Streamed answer and compact metrics footer](assets/streaming.png)

#### Expanded Agentloop: Per-Round Tool Calls, Cache & Usage

![Expanded Agentloop and usage](assets/agentloop.png)

Calls are grouped by round with timing and sanitized summaries, preserving key early failures while bounding visible history even across 1,000-round runs.

#### Native Session Switching & Parallel Threads

![Session panel and two independent threads](assets/sessions.png)

Backed by native Hermes `v1.0+` context and permissions; active sessions stay protected in place while parallel tasks run in separate Feishu threads.

</details>

---

## Highlights

| Area | What Starflow delivers |
| :--- | :--- |
| **Adaptive High-Speed Streaming** | Real model deltas coalesced at `0.25s` paired with Feishu CardKit 2.0's adaptive `40ms / 2 chars / fast` typewriter — smooth on deliberate models, automatic catch-up on fast models, with optional early thinking-card reveal (`thinking_card_delay_s`) and HTTP Keep-Alive pooling |
| **Studio Themes** | Built-in **Veil (洄光)**, **Dust (浮念)**, and **River (月下行舟)** themes built purely from native CardKit elements — zero text baked into images |
| **Multi-Agent Roles & Group `@` Attribution** | Per-profile `role_badge`, `role_color`, and `Delegating → <target>` indicators for Multiplex gateways; native CardKit `<at id=open_id></at>` recipient tagging in group chats with zero hardcoded alias tables |
| **Zero-Repetition Split-Card Continuation** | Long responses exceeding the `28.5 KB` single-card budget split cleanly along paragraph, table, and code-fence boundaries into `Part 1/N → Part N/N` continuation cards without full-reply repetition |
| **Non-Destructive Delivery & 500 Self-Healing** | Durable SQLite state machine with real final-write receipts (`final_ack_hash`) and positive-damage detection — ACKed Studio cards stay intact and seal cleanly instead of degrading on benign Feishu Markdown re-serialization; automatically recovers from transient `500/2200` and `429 Retry-After`, and compacts settled bodies after 7 days |
| **Agentloop & True Telemetry** | Compact footer showing **Loop · elapsed · model · tokens · cache hit · output rate** from native host callbacks — cleanly distinguishing unreported values from genuine zeros |
| **Read-Only Health Checks & 400+ Tests** | Built-in `scripts/doctor.py` 13-point health diagnostic (disk headroom, Feishu proxy bypass, 20 adapter contract checks, profile streaming config, DB size, and event-loop lag) backed by 400+ offline unit & incident replay tests |

---

## Themes & Configuration

### 1. Per-Topic Theme Switching (Hermes `v1.0+`)

Run `/resume` inside any DM or group topic (takes effect on the next reply and persists across upgrades):

| Action | Command | Notes |
| :--- | :--- | :--- |
| Starflow default (Veil) | `/resume style starflow` or `/resume style veil` | Deep luminous ribbon; supports custom short title suffix |
| Light surface (Dust) | `/resume style dust` | Subtle transparent particles adapting to light/dark Feishu themes |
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

- `role_badge` / `role_color`: clearly distinguishes primary agents from specialist subagents under Multiplex gateways.
- `show_recipient: "group"`: tags the active group speaker using native Feishu `<at id=open_id></at>`.
- `oversize_mode: "split_cards"`: seamlessly splits mega-replies into numbered continuation cards.
- `thinking_card_delay_s`: reveals a lightweight Thinking card when reasoning or tool execution exceeds the threshold.

---

## Quick Start

### Requirements

- **Hermes Agent `v1.0+`** (with `streaming.enabled: true` and `display.show_reasoning: false` so live deltas stream into cards)
- **Python 3.11+** (macOS / Linux, zero external runtime dependencies; reuses the host's Feishu SDK and credentials)

### Verify & Build from Source

```sh
git clone https://github.com/Moonawn/starflow-hermes-feishu-streaming.git
cd starflow-hermes-feishu-streaming

# 1. Run the offline unit test suite (400+ tests)
PYTHONPATH=src python3 -m unittest discover -s tests -q

# 2. Verify incident regression manifest coverage
python3 scripts/verify_regressions.py

# 3. Run the public-tree sanitization check
python3 scripts/check_public_tree.py

# 4. Build release ZIP and SHA-256 manifest
python3 scripts/build_release.py
```

Outputs `dist/moonawn-feishu-<version>.zip`. Follow [installation & rollback](docs/installation.md) to attach to a profile. Avoid running multiple Feishu streaming plugins on the same profile simultaneously, and bypass HTTP proxies for `open.feishu.cn,.feishu.cn,.larkoffice.com` via `NO_PROXY` for low-latency CardKit updates.

---

## Architecture & Diagnostics

- **Two-layer streaming cadence**: Real model token generation coalesced at a `0.25s` minimum push interval (`Coalescer`), paired with Feishu CardKit 2.0's adaptive client typewriter (`40ms / 2 chars / fast` in Starflow mode; `50ms / 2 chars / fast` in standard mode).
- **13-point read-only diagnostics**: Run `python3 scripts/doctor.py` anytime to verify host disk headroom, direct Feishu proxy bypass, all 20 adapter contract signatures, streaming config, `delivery.db` size, and event-loop lag across profiles.
- **Zero-content logs & bounded storage**: Operational logs never emit user prose, URLs, or secrets; only the latest local readback mismatch diff is written atomically (`0600`) beside `delivery.db`, and settled bodies older than 7 days are compacted automatically every 24 hours.

<details>
<summary><strong>Documentation & Offline Preview</strong></summary>

- [Architecture](docs/architecture.md) · [Feishu API Contract](docs/feishu-api-contract.md) · [Session Experience](docs/session-experience.md)
- [Acceptance & Scope](docs/acceptance.md) · [Regression Suite](docs/regression-suite.md)
- [Offline Interactive Study (preview/starflow.html)](preview/starflow.html): open locally in a browser for visual design inspection.

</details>

---

## Roadmap

Roughly 75% of Starflow (`engine.py`, `render.py`, `headers.py`, `store.py`, `transport.py`, `telemetry.py`) is already a host-agnostic **Feishu CardKit 2.0 streaming engine**. Next, Starflow is evolving into a **unified high-craft Feishu streaming layer for mainstream AI Agents**:

- [x] **Hermes Agent `v1.0+` Flagship Plugin**: Multiplex multi-profile support, subagent badges, native group `@` attribution, split-card continuation, adaptive fast streaming, and 7-day auto-compaction
- [ ] **Starflow Core Protocol**: Extract the streaming core into a clean 6-event contract (`turn.start`, `text.delta`, `tool.start|end`, `turn.waiting`, `metrics.update`, `turn.final|error`)
- [ ] **Thin Multi-Agent Adapters**: Lightweight bridges for **Claude Code, Codex CLI, ACP, OpenClaw**, and a standalone **Python SDK** bringing identical Studio streaming cards to any agent
- [ ] **Richer Interactive Cards**: Enhanced approval/selection cards, multi-agent delegation timelines, and pluggable card components

---

<div align="center">

Inspired by the card design in the [official OpenClaw Feishu plugin](https://github.com/larksuite/openclaw-lark) and earlier maintenance of [HLS fork](https://github.com/Moonawn/hermes-lark-streaming) ([upstream](https://github.com/Aowen-Nowor/hermes-lark-streaming)).

[Credits](ACKNOWLEDGEMENTS.md) · [Third-Party Notices](docs/THIRD_PARTY_NOTICES.md) · [Issues](https://github.com/Moonawn/starflow-hermes-feishu-streaming/issues) · [MIT License](LICENSE) · [简体中文](README.md)

Copyright © 2026 Moonawn

</div>
