<div align="center">

# Starflow · 星流

### Hermes Agent v1.0+ 飞书 / Lark CardKit 2.0 原生流式交互插件

**看见进展，也看清答案。**

**简体中文** · [English](README.en.md)

[![Hermes Agent](https://img.shields.io/badge/Hermes%20Agent-v1.0%2B-6E56CF.svg)](https://github.com/Moonawn/starflow-hermes-feishu-streaming) [![Feishu CardKit](https://img.shields.io/badge/Feishu-CardKit%202.0-00B96B.svg)](https://open.feishu.cn/document/cardkit-v1/streaming-updates-openapi-overview) [![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](https://www.python.org/) [![CI](https://github.com/Moonawn/starflow-hermes-feishu-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/Moonawn/starflow-hermes-feishu-streaming/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[动态预览](#动态预览) · [核心能力](#核心能力) · [主题与配置](#主题与配置) · [快速开始](#快速开始) · [架构与体检](#架构与体检)

</div>

---

**Starflow（星流）** 是面向 **Hermes Agent `v1.0+`** 打造的 Python 原生飞书 / Lark 流式交互插件。基于飞书 **CardKit 2.0** 与进程内平台插件机制，它将长任务的思考过程、工具调用、多子体协作与万字级 Markdown 回复，收束进克制、稳定、可展开的实时流式卡片体验中。

> **当前基线**：面向 **Hermes Agent `v1.0+`**（已在 `v1.0.7` Multiplex 多实例网关实网稳定运行，支持万字级群聊长回复无损多卡接续与 `40ms` 自适应追赶打字机；不再维护早期 `0.22.x` 兼容分支）。完整部署与边界见 [安装指南](docs/installation.md) 与 [交互设计说明](docs/interaction-design.md)。

![Starflow 星流 · 飞书流式交互](assets/cover.png)

---

## 动态预览

### 1. 全链路流式体验：思考 → 工具 → 40ms 自适应输出 → 定格与 Agentloop 展开

任务进行中随状态无缝切换动态光带，完成后自动定格并显示 `✓ Done`；正文清晰置顶，轮次、工具耗时、缓存命中与 Token 明细默认收起、按需展开：

<div align="center">

![Starflow 星流全链路动态预览](assets/feishu-web-demo.gif)

<sub>基于内置 Studio 动效与 CardKit 2.0 布局实录渲染 · <a href="assets/feishu-web.png">查看高清展开静图</a></sub>

</div>

### 2. 深浅双模视觉、多子体角色与万字多卡接续

内置 **洄光 (`veil`)** 与 **浮念 (`dust`)** 双模视觉主题，原生适配飞书深色 / 浅色底色；支持 Multiplex 多子体徽章、群聊原生 `<at id=open_id>` 归属标注及超长文 `Part 1/N → Part N/N` 无重复续卡：

<div align="center">

![Starflow 洄光深色多卡接续与浮念浅色多子体展示](assets/starflow-studio-demo.gif)

</div>

<details>
<summary><strong>查看更多界面截图：浅色离线卡片、Agentloop 明细与多会话并行</strong></summary>

#### 流式答复与底部紧凑指标栏

![流式答复与底部运行信息](assets/streaming.png)

#### 展开 Agentloop：按轮次查看工具调用、缓存与真实用量

![Agentloop 展开后的分层明细](assets/agentloop.png)

按 Loop 分组呈现模型思考耗时与脱敏工具摘要，自动保留早期关键失败记录、合并相邻重复调用，上千轮长任务依然有界可控。

#### 原生多会话与独立并行话题

![会话列表与两个独立话题](assets/sessions.png)

复用 Hermes `v1.0+` 原生会话上下文与权限体系；运行中的会话原地保护，随时可另开飞书话题并行推进其他任务。

</details>

---

## 核心能力

| 维度 | 具体实现与保障 |
| :--- | :--- |
| **自适应高速流式** | 底层按模型真实输出速率 + `Coalescer`（`0.25s` 节流合并）增量推送；前端采用 CardKit 2.0 `40ms / 2字 / fast` 自适应追赶策略——慢模型柔滑逐字、快模型自动提速不积压，配合 `thinking_card_delay_s` 早期思考提示与 HTTP Keep-Alive 复用 |
| **星流 Studio 视觉** | 内置 **洄光 (`veil`)**、**浮念 (`dust`)**、**月下行舟 (`river`)** 等多套主题；标题、角色徽章、动态光带与状态标签全部采用原生 CardKit 组件组合，任务结束或待确认（`Confirm` / `Choose`）自动定格为静帧 |
| **多子体角色与群聊 `@` 归属** | 通过 `identity.json` 为主实例与子体（如 `Work [Subagent]`）赋予独立徽章、主题色及 `Delegating → <target>` 委派标识；群聊中自动调用飞书原生 `<at id=open_id></at>` 精准标注回复对象，零硬编码别名表 |
| **万字长文无重复多卡接续** | 超出单卡 `28.5 KB` 载荷预算的长回复，自动按段落、Markdown 表格与代码围栏边界切分为 `Part 1/N → Part N/N` 接续卡片发送，保持格式完整、杜绝整篇重发或纯文本刷屏 |
| **非破坏性终稿交付与 500 自愈** | 持久化 SQLite 状态机 + 真实终稿写入回执（`final_ack_hash`）+ 积极损坏检测：已确认写入的 Studio 卡片默认保留并安全封口，不被飞书服务端 Markdown 规范化误杀；面对飞书偶发 `500/2200` 与 `429` 限流按 `Retry-After` 自动退避恢复，且 7 天后自动压缩历史终态正文防库膨胀 |
| **Agentloop 与真实用量指标** | 底部常驻 **Loop · 耗时 · 模型 · Token · 缓存命中 · 输出均速**，全部取自宿主原生回调与真实 usage；明确区分「未上报」与「真实为 0」，展开即可追溯每轮工具与缓存明细 |
| **零侵入运维与全量回归** | 内置 `scripts/doctor.py` 13 项只读健康体检（磁盘、代理直连、20 项宿主签名契约、双实例流式配置、数据库体积与事件循环延迟）+ `400+` 离线单元与事故回归测试 |

---

## 主题与配置

### 1. 话题内实时切换主题（Hermes `v1.0+`）

在任意私聊或群聊话题中直接输入 `/resume` 命令切换（仅对当前话题的下一次回复生效，插件升级后自动保留）：

| 操作 | 命令 | 效果 |
| :--- | :--- | :--- |
| 选用星流默认（洄光） | `/resume style starflow` 或 `/resume style veil` | 深色星轨光带流转，支持追加自定义短标题 |
| 切换轻盈主题（浮念） | `/resume style dust` | 透明细小光尘随飞书明暗主题自然融合 |
| 切换月下行舟 | `/resume style river` | 经典静谧水景，兼容早期话题偏好 |
| 恢复默认卡片 | `/resume style galaxy` | 回到简洁紧凑默认样式 |

> 旧别名 `/resume style 星流` 与 `/resume style 心流` 均向下兼容保留。

### 2. 实例身份与行为配置（`identity.json`）

在对应 Hermes profile 的数据目录（如 `~/.hermes/moonawn-feishu/identity.json` 或子体目录 `~/.hermes/profiles/work/moonawn-feishu/identity.json`）中配置角色与流式策略：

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

- `role_badge` / `role_color`：在 Multiplex 多实例网关下清晰区分主 Agent 与各职能子体。
- `show_recipient: "group"`：群聊自动通过飞书原生 `<at id=open_id></at>` 标注当前回复对象。
- `oversize_mode: "split_cards"`：超长回答按语义块自动切分为多张接续卡片。
- `thinking_card_delay_s`：长思考或工具调用超过设定秒数时提前浮现轻量 Thinking 卡片。

---

## 快速开始

### 环境要求

- **Hermes Agent `v1.0+`**（需在配置中开启 `streaming.enabled: true` 且关闭 `display.show_reasoning: false` 以启用实时增量回调）
- **Python 3.11+**（macOS / Linux，零外部运行时依赖，直接复用宿主飞书 SDK 与认证）

### 本地验证与打包

```sh
git clone https://github.com/Moonawn/starflow-hermes-feishu-streaming.git
cd starflow-hermes-feishu-streaming

# 1. 运行全量离线单元测试（400+ 项）
PYTHONPATH=src python3 -m unittest discover -s tests -q

# 2. 校验事故回归清单覆盖
python3 scripts/verify_regressions.py

# 3. 运行公开树安全脱敏扫描
python3 scripts/check_public_tree.py

# 4. 构建插件发布包与 SHA-256 清单
python3 scripts/build_release.py
```

产物位于 `dist/moonawn-feishu-<version>.zip`。安装部署、多 profile 挂载与回退方式请查阅 [安装与回退说明](docs/installation.md)。

> **网络提示**：避免在同一 Hermes profile 内同时启用多个飞书流式插件；若宿主机开启了全局 HTTP 代理，建议将 `open.feishu.cn,.feishu.cn,.larkoffice.com` 加入 `NO_PROXY`，确保 CardKit 流式更新低延迟直连。

---

## 架构与体检

- **两层流式节奏**：服务端随模型实时生成，经 `Coalescer`（`0.25s` 节流窗口）合并推送增量；飞书客户端按 `streaming_config`（星流 `40ms / 2字 / fast`、标准 `50ms / 2字 / fast`）平滑渲染并自动追赶高速模型。
- **13 项只读体检**：随时运行 `python3 scripts/doctor.py`，一键检查宿主机磁盘、飞书代理直连、20 项适配器签名契约、双实例流式配置、`delivery.db` 体积、待收敛队列与事件循环延迟。
- **零正文日志与本地取证**：运行日志严格不记录任何用户正文、URL 或凭据；仅在本地 `delivery.db` 同目录以 `0600` 权限保留最新一条回读差值快照供排障，且后台每 24 小时自动压缩 7 天前的终态正文。

<details>
<summary><strong>深入技术文档与离线交互样卡</strong></summary>

- [架构设计](docs/architecture.md) · [飞书 API 契约](docs/feishu-api-contract.md) · [交互与统计口径](docs/session-experience.md)
- [验收记录与范围边界](docs/acceptance.md) · [事故回归体系](docs/regression-suite.md)
- [离线交互样卡（preview/starflow.html）](preview/starflow.html)：下载后直接用浏览器打开，可本地体验卡片视觉与交互细节。

</details>

---

<div align="center">

致谢 [OpenClaw 飞书官方插件](https://github.com/larksuite/openclaw-lark) 的卡片设计启发，以及早期 [HLS fork](https://github.com/Moonawn/hermes-lark-streaming)（[上游](https://github.com/Aowen-Nowor/hermes-lark-streaming)）的维护经验。

[来源说明](ACKNOWLEDGEMENTS.md) · [第三方许可](docs/THIRD_PARTY_NOTICES.md) · [问题反馈](https://github.com/Moonawn/starflow-hermes-feishu-streaming/issues) · [MIT License](LICENSE) · [English](README.en.md)

Copyright © 2026 Moonawn

</div>
