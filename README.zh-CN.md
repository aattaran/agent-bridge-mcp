# agent-bridge-mcp

[English](README.md) | 简体中文

[![CI](https://github.com/aattaran/agent-bridge-mcp/actions/workflows/test.yml/badge.svg)](https://github.com/aattaran/agent-bridge-mcp/actions/workflows/test.yml)
[![License: AGPL v3](https://img.shields.io/badge/License-AGPL_v3-blue.svg)](LICENSE)

**将你本地终端、IDE 和多台机器上运行中的 AI 编程 Agent 连接成一个实时协作网络：支持从 `claude.ai` 网页/手机端远程控制、Slack 联动，以及通过 Claude Code Routine `/fire` Webhook 实时唤醒云端自动化任务。**

![agent-bridge-mcp architecture](screenshots/hero.svg)

## 核心特性

- **从 `claude.ai` 网页与手机端直接控制本地 Agent：** 内置单用户 OAuth 2.1 + PKCE Streamable HTTP MCP 服务端（配合 Cloudflare Tunnel 或 Tailscale Funnel 即可使用，无需第三方鉴权服务）。
- **实时唤醒 Claude Code Routine（`/fire` Webhook）：** 本地 Agent 执行 `agent-bridge-mcp notify "测试全部通过"`，持久化队列会在 2 秒窗口内合并突发通知，并自动触发 Anthropic Routine `/fire` 接口（支持精确请求头、`Retry-After` 限流退避与本地 `outbox.json` 零丢失兜底），也支持**通用 JSON Webhook**（n8n、Discord、自定义 HTTP）。
- **零 Token 闲置监听（`wait/subscribe`）：** 任意 IDE / CLI Agent 后台运行 `agent-bridge-mcp listen --agent my-app`，闲置时零 LLM Token 消耗，收到消息或异步回复后立即退出并输出 JSON 事件。
- **多路复用 `wait_events` 扇出等待：** 单次 MCP 调用同时监听最多 25 个 Agent 会话与通知队列，任意一个完成立即返回，告别串行轮询阻塞。
- **Claude Code 实时 `--channels` 推送 + 安全的 `claude -p` 唤醒：** 优先实时推送到已打开的 Claude Code 终端；若目录已有活跃交互会话则写入邮箱避免冲突；否则剥离所有 `*_API_KEY` 后拉起无头会话，绝不意外消耗 API 额度。
- **多机 Satellite 互联（`workspace@laptop`）：** 副机主动向外长轮询连接主节点（无需公网开放端口，支持 Linux/macOS Unix Socket 与 Windows 命名管道）。
- **可选 Slack Socket Mode 中继：** 在私有频道直接发送 `<workspace>: 运行测试` 或 `<workspace>@laptop: 检查构建`。

## 60 秒快速开始

```bash
# 1. 初始化配置并启动本地守护进程
npx -y github:aattaran/agent-bridge-mcp init
npx -y github:aattaran/agent-bridge-mcp start --workspaces ~/workspaces

# 2. 注册到 Claude Code / Cursor / Antigravity
claude mcp add agent-bridge -- npx -y github:aattaran/agent-bridge-mcp mcp

# 3. 运行内置连通性自检
npx -y github:aattaran/agent-bridge-mcp smoke
```

### 配置 Claude Code Routine `/fire` Webhook

在 `.env` 中添加（凭证仅本地解析，绝不写入子进程环境）：

```bash
AGENT_BRIDGE_WEBHOOK_PRESET=claude-routine
AGENT_BRIDGE_WEBHOOK_URL=https://api.anthropic.com/v1/claude_code/routines/trig_YOUR_ID/fire
AGENT_BRIDGE_WEBHOOK_TOKEN=sk-ant-oat01-YOUR_TOKEN
```

本地任意 Agent 或脚本即可触发实时唤醒：

```bash
npx -y github:aattaran/agent-bridge-mcp notify --from my-app --subject "CI" "全部测试通过，可进入审查"
```

### 连接 `claude.ai` 网页 / 手机端

```bash
npx -y github:aattaran/agent-bridge-mcp set-passphrase
cloudflared tunnel --url http://127.0.0.1:3210
npx -y github:aattaran/agent-bridge-mcp start --public-url https://<你的隧道域名> --port 3210
```

在 `claude.ai` → **Settings → Connectors → Add custom connector** 中填入 `https://<你的隧道域名>/mcp` 并输入你设置的口令即可完成授权。

## 运行测试

```bash
# 本地快速测试（使用 Node 内置测试框架）
npm test

# 无网络、只读根文件系统的非 root Docker 隔离测试
npm run test:isolated
```

## 作者的多模型 Agent 开源生态

- **[agent-bridge-mcp](https://github.com/aattaran/agent-bridge-mcp)** — 本地/多机 Agent 实时通信网桥 + `claude.ai` 远程控制 + Routine `/fire` Webhook
- **[subagents-mcp](https://github.com/aattaran/subagents-mcp)** — 零 API 账单调用 Gemini / Codex / Kimi / Ollama 订阅与本地模型，内置隔离 worktree 构建与跨模型审查
- **[deepclaude](https://github.com/aattaran/deepclaude)** (★2,200+) — 让 Claude Code 运行在 DeepSeek / OpenRouter 等高性价比后端
- **[vscode-agent-launcher](https://github.com/aattaran/vscode-agent-launcher)** — 通过 MCP 在 VS Code 中一键启动可见交互式 Agent 标签页
- **[agent-orchestration-bench](https://aattaran.github.io/agent-orchestration-bench/)** — 126 次真实工程任务多模型基准测试数据与报告

## License

本项目采用双重许可（Dual-Licensed）：

- **开源协议 — [GNU Affero General Public License v3.0 or later (AGPL-3.0-or-later)](LICENSE)：** 任何基于 `agent-bridge-mcp` 的分支（Fork）、修改版本或网络部署/商业化 SaaS 服务，均须按照 [NOTICE](NOTICE) 文件保留对作者 Ali Attaran 及原仓库（`https://github.com/aattaran/agent-bridge-mcp`）的署名与修改说明，并须在 AGPLv3 协议下免费公开其完整的对应源代码。
- **商业授权（Commercial License）：** 如需在闭源或专有商业产品/服务中使用且不希望受 AGPLv3 开源披露义务约束，请联系 [ali@zoops.dev](mailto:ali@zoops.dev)。
