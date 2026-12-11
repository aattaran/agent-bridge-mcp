# agent-bridge-mcp

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/aattaran/agent-bridge-mcp/actions/workflows/test.yml/badge.svg)](https://github.com/aattaran/agent-bridge-mcp/actions/workflows/test.yml)
[![License: AGPL v3](https://img.shields.io/badge/License-AGPL_v3-blue.svg)](LICENSE)

**Connect your live local coding agents across terminals, IDEs, and machines to `claude.ai` (web & mobile), Slack, and Claude Code Routines — with built-in OAuth 2.1, zero-token push listeners, multiplexed `wait_events`, and real-time `/fire` webhook wakeups.**

![agent-bridge-mcp architecture](screenshots/hero.svg)

Most MCP servers only talk to tools inside a single session. When you run multiple coding agents across repos, terminals, IDEs (Claude Code, Antigravity, Cursor), or a desktop + laptop, they sit in isolated silos — and you cannot message your home workstation from your phone or wake an autonomous **Claude Code Routine** the moment a local build finishes.

`agent-bridge-mcp` turns your machines into one owner-only, real-time agent mesh:

- **Control live local sessions from `claude.ai` Web & Mobile:** Built-in single-owner OAuth 2.1 + PKCE Streamable HTTP MCP server (works over Cloudflare Tunnel or Tailscale Funnel, zero third-party auth SaaS).
- **Wake Claude Code Routines in real time (`/fire` webhook):** Local agents run `agent-bridge-mcp notify "tests green"` → durable outbox coalesces bursts (2s window) and fires `POST https://api.anthropic.com/v1/claude_code/routines/<trigger_id>/fire` (with exact Anthropic headers, capped `Retry-After` backoff, and zero-loss `outbox.json` fallback) — or any **generic JSON webhook** (n8n, Discord, custom HTTP).
- **Zero-token local agent push (`wait/subscribe`):** Any IDE/CLI agent runs `agent-bridge-mcp listen --agent my-app` as a background process — zero LLM tokens spent while idle, instant exit with JSON payload when a message or async reply arrives.
- **Multiplexed `wait_events` fan-out:** Watch up to 25 agent conversations + incoming notifications in a single `select`/`epoll`-style MCP call instead of serial polling.
- **Claude Code live `--channels` push + safe `claude -p` wakes:** Pushes straight into open Claude Code terminals in real time, drops into a workspace mailbox if an interactive session is active (never spawns a competing agent in the same repo), or wakes a headless `claude -p` with all `*_API_KEY` env vars stripped.
- **Multi-machine satellites (`workspace@laptop`):** Secondary machines dial *out* to your hub (`POST /hosts/sync`, SHA-256 constant-time tokens, Windows named pipe + elevation guard, zero inbound ports).
- **Optional Slack Socket Mode relay:** Message `<workspace>: run the tests` or `<workspace>@laptop: check build` directly from a private Slack channel.

---

## Quick Start (60 Seconds)

### 1. Initialize & Start the Bridge Daemon

```bash
npx -y github:aattaran/agent-bridge-mcp init
npx -y github:aattaran/agent-bridge-mcp start --workspaces ~/workspaces
```

### 2. Connect Local Agents over MCP (Claude Code, Cursor, Antigravity)

```bash
claude mcp add agent-bridge -- npx -y github:aattaran/agent-bridge-mcp mcp
```

Now any local agent can call `list_agents`, `send_to_agent`, `get_reply`, `wait_events`, `list_conversations`, `get_notifications`, and `ack_notifications`.

### 3. Zero-Token Push Listener for Any IDE / Script Agent

Run `listen` as a background task when an agent goes idle — it holds one persistent socket subscription and exits `0` with the JSON event the instant a message or reply arrives:

```bash
npx -y github:aattaran/agent-bridge-mcp listen --agent my-app --session-id my-session-01
```

### 4. Real-Time Claude Code Routine `/fire` Webhook

Create an API-triggered Routine at `claude.ai/code/routines`, then add two lines to `.env` (never committed or echoed):

```bash
AGENT_BRIDGE_WEBHOOK_PRESET=claude-routine
AGENT_BRIDGE_WEBHOOK_URL=https://api.anthropic.com/v1/claude_code/routines/trig_YOUR_ID/fire
AGENT_BRIDGE_WEBHOOK_TOKEN=sk-ant-oat01-YOUR_TOKEN
```

*(For Discord, n8n, or any custom endpoint, set `AGENT_BRIDGE_WEBHOOK_PRESET=generic` and any `https://` URL.)*

Now any local agent or CI script can wake your Routine immediately:

```bash
npx -y github:aattaran/agent-bridge-mcp notify --from my-app --subject "deploy" "Build passed, ready for review"
```

Every notification is written durably to `outbox.json` first, burst-coalesced (2s), and POSTed with `Authorization: Bearer`, `anthropic-beta: experimental-cc-routine-2026-04-01`, and `anthropic-version: 2023-06-01`. If the webhook is offline or rate-limited, notifications remain intact for `get_notifications` / `ack_notifications`.

### 5. Connect `claude.ai` Web & Mobile (Built-In OAuth 2.1)

```bash
# 1. Set your owner passphrase once (stored scrypt-hashed at 0600)
npx -y github:aattaran/agent-bridge-mcp set-passphrase

# 2. Expose localhost:3210 over HTTPS (e.g. Cloudflare Tunnel)
cloudflared tunnel --url http://127.0.0.1:3210

# 3. Start the bridge with your public HTTPS origin
npx -y github:aattaran/agent-bridge-mcp start --public-url https://<your-tunnel-url> --port 3210
```

In `claude.ai` → **Settings → Connectors → Add custom connector** → enter `https://<your-tunnel-url>/mcp` → approve with your owner passphrase.

### 6. Add a Secondary Machine (Satellite)

On your primary hub:

```bash
npx -y github:aattaran/agent-bridge-mcp add-host laptop
# Prints a one-time Bearer token (only its SHA-256 hash is stored on the hub)
```

On the laptop:

```bash
npx -y github:aattaran/agent-bridge-mcp satellite \
  --hub-url https://<your-tunnel-url> \
  --token <one-time-token> \
  --workspaces ~/workspaces
```

Workspaces on the laptop now appear in `list_agents` as `<workspace>@laptop`.

### 7. Verify Live Health

```bash
npx -y github:aattaran/agent-bridge-mcp smoke
```

---

## MCP Tools (9 Annotated Tools)

| Tool | Description |
|---|---|
| `list_agents` | Lists discovered local workspaces (`kind: "claude"`), active real-time listeners (`kind: "listener"`), satellite workspaces (`workspace@host`), and `unreadNotifications`. |
| `send_to_agent` | Sends a message to any agent. Supports `conversation_id` resume, atomic `idempotency_key` deduplication, `reply_to_session_id` async wakeups, and `if_offline` policy. |
| `get_reply` | Long-polls (up to 25s) for replies newer than `after` on a single conversation. |
| `wait_events` | Multiplexed `select`/`epoll` fan-out barrier: wakes immediately when ANY of up to 25 watched conversations replies/fails OR a new notification arrives. |
| `list_conversations` | Lists active and recent conversations (newest first, filterable by `status`) for recovery after chat compaction or device switches. |
| `get_notifications` | Reads durable notifications from `outbox.json` (unacknowledged only by default). |
| `ack_notifications` | Advances the durable acknowledgement cursor (`up_to_id`). |
| `wait_for_message` *(local)* | Registers on `local.sock` and long-polls for an incoming message. |
| `reply_to_message` *(local)* | Delivers a real-time reply back to the calling agent, `claude.ai` session, or Slack thread. |

---

## Security Guarantees

- **Single-owner OAuth 2.1 + PKCE:** scrypt passphrase consent, rotating single-use refresh tokens, per-IP and global lockout, strict CSP + `X-Frame-Options: DENY`.
- **Owner-only `0600` IPC & state:** `local.sock`, `channel.sock`, rotating per-start `local.token`, atomic JSON state files, and rotating `audit.log` are all `0600` inside a `0700` state directory.
- **Local-only `/healthz`:** Automatically returns `403` whenever `CF-Connecting-IP` is present so tunnel health checks never leak metadata publicly.
- **Zero API-key leakage:** Headless `claude -p` wakes strip all `*_API_KEY`, `GOOGLE_APPLICATION_CREDENTIALS`, `SLACK_*`, and `AGENT_BRIDGE_*` variables before spawning.
- **Webhook fail-closed safety:** Fails fast on non-429 `4xx`, never retries after `2xx`, isolates audit-log failures from HTTP retries, and never logs webhook tokens.

---

## Development & Tests

```bash
# Fast host suite (Node built-in test runner, zero external test deps)
npm test

# Non-root, --network=none, --read-only Docker isolated test harness
npm run test:isolated
```

---

## Glama MCP Directory

[![agent-bridge-mcp MCP server](https://glama.ai/mcp/servers/aattaran/agent-bridge-mcp/badge)](https://glama.ai/mcp/servers/aattaran/agent-bridge-mcp)

View [agent-bridge-mcp on Glama](https://glama.ai/mcp/servers/aattaran/agent-bridge-mcp) to browse its MCP tools, check its quality score, or test it online with [MCP Inspector](https://glama.ai/mcp/inspector).

---

## Multi-Model Agent Stack by Ali Attaran

Explore the companion open-source tools built to work together:

| Project | What It Solves |
|---|---|
| **[agent-bridge-mcp](https://github.com/aattaran/agent-bridge-mcp)** | Real-time multi-agent MCP mesh, `claude.ai` mobile remote control, and Claude Code Routine `/fire` webhooks |
| **[subagents-mcp](https://github.com/aattaran/subagents-mcp)** | Call Gemini, Codex, Kimi, and local Ollama from Claude/Cursor/OpenWorker at **$0 API billing** with isolated worktree builds & cross-family review |
| **[deepclaude](https://github.com/aattaran/deepclaude)** (★2,200+) | Run Claude Code on cheaper API backends (DeepSeek, OpenRouter, etc.) |
| **[vscode-agent-launcher](https://github.com/aattaran/vscode-agent-launcher)** | Spawn visible interactive Claude, Codex, Gemini, Kimi, or Aider tabs in VS Code via MCP |
| **[agent-orchestration-bench](https://aattaran.github.io/agent-orchestration-bench/)** | 126-run live multi-model benchmark proving cheap builder + cross-family reviewer runs 2.8× faster and catches up to 3× more real bugs |

- Engineering teardowns & new drops: [zoops.dev](https://zoops.dev) · [Substack](https://alizoops.substack.com)

## License

Dual-licensed:

- **Open Source — [GNU Affero General Public License v3.0 or later (AGPL-3.0-or-later)](LICENSE):** Any fork, modified version, or network-deployed / SaaS application built on `agent-bridge-mcp` must retain attribution to Ali Attaran (`https://github.com/aattaran/agent-bridge-mcp`) per the [NOTICE](NOTICE) file and make its complete Corresponding Source publicly available free of charge under AGPLv3.
- **Commercial License:** For closed-source or proprietary commercial use without AGPLv3 source-disclosure obligations, contact [ali@zoops.dev](mailto:ali@zoops.dev).
