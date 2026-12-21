<div align="center">

# Starflow 心流

### Hermes Agent v1.0+ 飞书 / Lark CardKit 2.0 原生流式交互插件

**看见进展，也看清答案。**

**简体中文** · [English](README.en.md)

[![Hermes Agent](https://img.shields.io/badge/Hermes%20Agent-v1.0%2B-6E56CF.svg)](https://github.com/Moonawn/starflow-hermes-feishu-streaming) [![Feishu CardKit](https://img.shields.io/badge/Feishu-CardKit%202.0-00B96B.svg)](https://open.feishu.cn/document/cardkit-v1/streaming-updates-openapi-overview) [![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](https://www.python.org/) [![CI](https://github.com/Moonawn/starflow-hermes-feishu-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/Moonawn/starflow-hermes-feishu-streaming/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[核心能力](#核心能力) · [界面预览](#界面预览) · [主题与配置](#主题与配置) · [快速开始](#快速开始) · [架构与体检](#架构与体检)

</div>

---

**Starflow（心流）** 是面向 **Hermes Agent `v1.0+`** 打造的 Python 原生飞书 / Lark 流式交互插件。基于飞书 **CardKit 2.0** 与 Hermes 进程内平台插件机制，它把长任务的思考、工具调用、多子体协作与长篇 Markdown 回复，收束进克制、稳定、可展开的流式卡片体验中。

> **版本基线**：面向 **Hermes Agent `v1.0+`**（已在 `v1.0.7` Multiplex 双实例网关实网验证，不再维护早期 `0.22.x` 兼容分支）。完整配置与边界见 [安装指南](docs/installation.md) 与 [交互设计说明](docs/interaction-design.md)。

![Starflow 心流 · Hermes 飞书流式交互与独立会话](assets/cover.png)

---

## 核心能力

| 维度 | Starflow 提供的能力 |
| :--- | :--- |
| **CardKit 2.0 实时流式** | 模型增量输出实时推送至流式卡片，支持 `thinking_card_delay_s` 早期思考提示与 HTTP Keep-Alive 连接复用 |
| **心流 Studio 视觉** | 内置 **洄光 (`veil`)**、**浮念 (`dust`)**、**月下行舟 (`river`)** 视觉主题；等待、工具调用、书写状态动态切换，任务结束或待确认（Confirm / Choose）自动定格 |
| **多子体角色与群聊归属** | 支持主实例与子体（如 `Work [Subagent]`）独立徽章/配色及 `Delegating → <target>` 委派状态；群聊通过原生 CardKit `<at id=open_id></at>` 自动标注回复对象，零硬编码别名 |
| **无重复多卡接续** | 超出单卡 28.5 KB 预算的长回复，按段落、表格与代码块边界自动拆分 `Part 1/N → Part N/N` 接续发送，避免整篇重复或退化刷屏 |
| **可靠终稿交付** | 基于持久化状态机与真实终稿写入回执（`final_ack_hash`）+ 积极损坏检测，默认保留已确认写入的卡片并安全封口；仅在明确损坏或拒写时受控降级（先验证替代文本再退卡） |
| **Agentloop 与真实用量** | 底部常驻 **Loop · 耗时 · 模型 · Token · 缓存命中 · 输出均速**，默认收起、按需展开每轮工具调用与推理明细；全部来自宿主原生回调与真实 usage |
| **原生多会话与并行话题** | 复用 Hermes `v1.0+` 原生 `/resume` 会话面板、独立飞书话题并行处理与 `/queue` 显式排队，内置只读巡检工具 `scripts/doctor.py` |

---

## 界面预览

正文与运行信息清晰分层，执行过程默认折叠，需要排查时一键展开。

![流式答复与底部运行信息](assets/streaming.png)

<details>
<summary><strong>展开 Agentloop：按轮次查看工具调用、缓存与用量明细</strong></summary>

![Agentloop 展开后的分层明细](assets/agentloop.png)

按 Loop 分组呈现模型思考耗时与工具执行结果，保留关键失败摘要，合并重复调用，避免超长任务展开后刷屏。

</details>

<details>
<summary><strong>多会话切换与并行话题</strong></summary>

![会话列表与两个独立话题](assets/sessions.png)

使用 Hermes `v1.0+` 原生会话上下文与权限体系；执行中的会话保持原地保护，可另开独立话题并行推进其他任务。

</details>

<details>
<summary><strong>飞书 Web 实录：多层折叠展开交互</strong></summary>

![真实飞书 Web 的 Agentloop 折叠操作](assets/feishu-web-demo.gif)

以上浅色卡片来自离线渲染演示（合成数据），动图为真实飞书 Web 端的折叠交互录屏（[查看静态图](assets/feishu-web.png)）。

</details>

---

## 主题与配置

### 1. 话题内实时切换主题（Hermes `v1.0+`）

在目标私聊或群聊话题中直接使用 `/resume` 命令切换（仅对当前话题的下一次回复生效，升级后已选风格自动保留）：

| 操作 | 命令 | 说明 |
| :--- | :--- | :--- |
| 选用心流默认（洄光） | `/resume style starflow` 或 `/resume style veil` | 深色光带流转，支持追加自定义短标题 |
| 切换轻盈主题（浮念） | `/resume style dust` | 细小光点随飞书明暗底色聚散 |
| 切换月下行舟 | `/resume style river` | 保留经典静谧水景 |
| 恢复默认卡片 | `/resume style galaxy` | 回到简洁默认样式 |

### 2. 实例身份与能力配置（`identity.json`）

在对应 Hermes profile 的数据目录（如 `~/.hermes/moonawn-feishu/identity.json` 或子体目录 `~/.hermes/profiles/work/moonawn-feishu/identity.json`）中配置角色与交互行为：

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

- `role_badge` / `role_color`：在多实例 / Multiplex 网关下清晰区分主 Agent 与工作子体。
- `show_recipient: "group"`：群聊中自动使用飞书原生 `<at id=open_id></at>` 标注当前回复的发言成员。
- `oversize_mode: "split_cards"`：长文超单卡字节上限时自动切分多张卡片无缝接续。
- `thinking_card_delay_s`：工具/思考耗时超过阈值时提前展示轻量 Thinking 卡片。

---

## 快速开始

### 环境要求

- **Hermes Agent `v1.0+`**（需启用流式配置 `streaming.enabled: true` 且 `display.show_reasoning: false` 以激活实时增量回调）
- **Python 3.11+**（macOS / Linux，零外部运行时依赖，直接复用宿主飞书 SDK 与认证）

### 源码校验与打包

```sh
git clone https://github.com/Moonawn/starflow-hermes-feishu-streaming.git
cd starflow-hermes-feishu-streaming

# 运行全量离线单元测试（400+ 项）
PYTHONPATH=src python3 -m unittest discover -s tests -q

# 运行公开树安全脱敏扫描
python3 scripts/check_public_tree.py

# 构建插件发布包与 SHA-256 清单
python3 scripts/build_release.py
```

产物位于 `dist/moonawn-feishu-<version>.zip`。安装部署、多 profile 接入与回退步骤请查阅 [安装与回退说明](docs/installation.md)。

> **提示**：避免在同一 Hermes profile 内同时启用多个飞书流式插件；若宿主机配置了全局 HTTP 代理，建议将 `open.feishu.cn,.feishu.cn,.larkoffice.com` 加入 `NO_PROXY` 以保证 CardKit 更新低延迟直连。

---

## 架构与体检

- **流式节奏机制**：由两层共同决定——底层按模型真实输出速率配合 `Coalescer`（`0.25s` 节流合并）向飞书推送增量；前端由飞书 CardKit 2.0 `streaming_config` 控制打字机渲染（心流模式默认 `40ms / 2字 / fast` 自适应追赶，慢模型柔滑逐字、快模型自动提速；普通模式 `50ms / 2字 / fast`）。
- **只读运行体检**：随时运行 `python3 scripts/doctor.py`，一键核验宿主机磁盘、飞书代理直连、插件 20 项适配器签名契约、双实例流式开关与事件循环延迟。
- **零正文日志与本地取证**：运行日志严格不打印任何用户正文、URL 或凭据；仅在本地 `delivery.db` 同目录以 `0600` 权限保留最新一条回读差值快照供排障。

<details>
<summary><strong>更多技术文档与离线交互样卡</strong></summary>

- [架构设计](docs/architecture.md) · [飞书 API 契约](docs/feishu-api-contract.md) · [交互与统计口径](docs/session-experience.md)
- [验收记录与范围边界](docs/acceptance.md) · [事故回归体系](docs/regression-suite.md)
- [离线交互样卡（preview/starflow.html）](preview/starflow.html)：下载后用浏览器直接打开，仅用于视觉与交互设计验证。

</details>

---

<div align="center">

致谢 [OpenClaw 飞书官方插件](https://github.com/larksuite/openclaw-lark) 的卡片设计启发，以及早期 [HLS fork](https://github.com/Moonawn/hermes-lark-streaming)（[上游](https://github.com/Aowen-Nowor/hermes-lark-streaming)）的维护经验。

[来源说明](ACKNOWLEDGEMENTS.md) · [第三方许可](docs/THIRD_PARTY_NOTICES.md) · [问题反馈](https://github.com/Moonawn/starflow-hermes-feishu-streaming/issues) · [MIT License](LICENSE) · [English](README.en.md)

Copyright © 2026 Moonawn

</div>
