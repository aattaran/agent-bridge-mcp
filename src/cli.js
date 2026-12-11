#!/usr/bin/env node
// Unified CLI for agent-bridge-mcp.

import fs from 'node:fs';
import path from 'node:path';
import readline from 'node:readline/promises';
import { fileURLToPath } from 'node:url';
import { runChannelMain } from './channel.js';
import { startDaemon } from './daemon.js';
import { writeMail } from './dispatch.js';
import { createHostStore } from './hosts.js';
import { runListenMain } from './listen.js';
import { runLocalMcpMain } from './local-mcp.js';
import { hashPassphrase } from './oauth.js';
import { NOTIFY_MAILBOX_SLUG } from './outbox.js';
import { defaultMailDir, defaultStateDir, loadConfig } from './paths.js';
import { startSatellite } from './satellite.js';
import { runSmoke } from './smoke.js';

const PKG = JSON.parse(fs.readFileSync(path.join(path.dirname(fileURLToPath(import.meta.url)), '../package.json'), 'utf8'));

export const HELP_TEXT = `agent-bridge-mcp v${PKG.version}
Real-time multi-agent MCP bridge: connect live local coding agents, claude.ai web/mobile,
Claude Code Routines (/fire webhooks), Slack, and multi-machine satellites.

Usage:
  agent-bridge-mcp <command> [options]

Commands:
  init                      Guided setup (.env + passphrase + connector instructions)
  start                     Start the bridge daemon (local.sock, channel.sock, optional HTTP/OAuth & webhook)
  mcp                       Run stdio MCP client adapter (add to Claude Code / Cursor / Antigravity)
  channel                   Run Claude Code --channels stdio server for live terminal pushes
  listen                    Zero-token background event listener (exits 0 with JSON on push/mail)
  notify <message>          Push a durable notification (and fire configured Routine/generic webhook)
  satellite                 Run satellite daemon on a secondary machine (connects out to hub)
  add-host <name>           Register a satellite host and print its one-time token
  remove-host <name>        Revoke a satellite host token
  set-passphrase            Set/rotate the OAuth 2.1 owner consent passphrase
  smoke                     Verify a running bridge's sockets, subscribe/cancel, and /healthz

Common options:
  --env-file <path>         Load configuration from a .env file (default: ./.env if present)
  --state-dir <path>        Override state directory (default: ~/.local/state/agent-bridge)
  --mail-dir <path>         Override mailbox directory (default: ~/.agent-bridge/mail)
  --public-url <url>        Enable HTTP MCP + OAuth 2.1 at this public HTTPS origin
  --port <n>                Local HTTP listen port (default: 3210)
  --allow-all-ips           Disable Anthropic CIDR IP gate on /mcp (e.g. non-Claude OAuth clients)
  --version, -v             Print version
  --help, -h                Show this help
`;

function parseFlags(argv) {
    const flags = {};
    const positional = [];
    for (let i = 0; i < argv.length; i += 1) {
        const a = argv[i];
        if (!a.startsWith('--') || a === '--') {
            positional.push(...(a === '--' ? argv.slice(i + 1) : [a]));
            if (a === '--') break;
            continue;
        }
        const eq = a.indexOf('=');
        if (eq !== -1) {
            flags[a.slice(2, eq)] = a.slice(eq + 1);
            continue;
        }
        const key = a.slice(2);
        const next = argv[i + 1];
        if (next === undefined || next.startsWith('--')) {
            flags[key] = true;
        } else {
            flags[key] = next;
            i += 1;
        }
    }
    return { flags, positional };
}

async function promptSecret(promptText) {
    if (!process.stdin.isTTY) {
        const chunks = [];
        for await (const c of process.stdin) chunks.push(c);
        return Buffer.concat(chunks).toString('utf8').trim();
    }
    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
    try {
        return (await rl.question(promptText)).trim();
    } finally {
        rl.close();
    }
}

async function cmdSetPassphrase(stateDir, passphraseArg = null) {
    fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
    const pass = passphraseArg || await promptSecret('Enter new owner passphrase (min 8 chars): ');
    const hashed = hashPassphrase(pass);
    const outPath = path.join(stateDir, 'passphrase');
    fs.writeFileSync(outPath, `${hashed}\n`, { mode: 0o600 });
    fs.chmodSync(outPath, 0o600);
    console.log(`Owner passphrase saved (0600) at ${outPath}`);
}

async function cmdInit(flags) {
    const stateDir = flags['state-dir'] ? path.resolve(flags['state-dir']) : defaultStateDir();
    fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
    const envTarget = path.resolve(flags['env-file'] || '.env');
    if (!fs.existsSync(envTarget)) {
        const example = path.join(path.dirname(fileURLToPath(import.meta.url)), '../.env.example');
        fs.copyFileSync(example, envTarget);
        fs.chmodSync(envTarget, 0o600);
        console.log(`Created ${envTarget} (0600) from .env.example`);
    } else {
        console.log(`Kept existing ${envTarget}`);
    }
    console.log([
        '',
        'Next steps:',
        '  1. Edit .env with your workspace roots (and optional AGENT_BRIDGE_PUBLIC_URL / AGENT_BRIDGE_WEBHOOK_URL).',
        '  2. If using claude.ai remote OAuth 2.1: npx -y github:aattaran/agent-bridge-mcp set-passphrase',
        '  3. Start the bridge daemon:            npx -y github:aattaran/agent-bridge-mcp start',
        '  4. Register local MCP in Claude Code:  claude mcp add agent-bridge -- npx -y github:aattaran/agent-bridge-mcp mcp',
        '  5. Run live self-check:                npx -y github:aattaran/agent-bridge-mcp smoke',
    ].join('\n'));
}

export async function runCli(argv = process.argv.slice(2)) {
    const [cmd, ...rest] = argv;
    if (!cmd || cmd === '--help' || cmd === '-h' || cmd === 'help') {
        process.stdout.write(HELP_TEXT);
        return;
    }
    if (cmd === '--version' || cmd === '-v' || cmd === 'version') {
        process.stdout.write(`${PKG.version}\n`);
        return;
    }

    if (cmd === 'listen') {
        await runListenMain(rest);
        return;
    }
    if (cmd === 'channel') {
        await runChannelMain();
        return;
    }

    const { flags, positional } = parseFlags(rest);
    const envFile = flags['env-file']
        ? path.resolve(flags['env-file'])
        : (fs.existsSync(path.resolve('.env')) ? path.resolve('.env') : null);
    const cfg = loadConfig({ envFile });
    const stateDir = flags['state-dir'] ? path.resolve(flags['state-dir']) : defaultStateDir(cfg);
    const mailDir = flags['mail-dir'] ? path.resolve(flags['mail-dir']) : defaultMailDir(cfg);

    if (cmd === 'mcp') {
        await runLocalMcpMain({ stateDir });
        return;
    }
    if (cmd === 'init') {
        await cmdInit(flags);
        return;
    }
    if (cmd === 'set-passphrase') {
        await cmdSetPassphrase(stateDir, typeof flags.passphrase === 'string' ? flags.passphrase : null);
        return;
    }
    if (cmd === 'add-host') {
        const name = positional[0];
        if (!name) throw new Error('Usage: agent-bridge-mcp add-host <name>');
        fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
        const store = createHostStore({ file: path.join(stateDir, 'hosts.json'), hubHost: cfg.AGENT_BRIDGE_HOST_NAME });
        const token = store.addHost(name);
        console.log(`Satellite host "${name}" added. One-time token:\n${token}`);
        return;
    }
    if (cmd === 'remove-host') {
        const name = positional[0];
        if (!name) throw new Error('Usage: agent-bridge-mcp remove-host <name>');
        const store = createHostStore({ file: path.join(stateDir, 'hosts.json'), hubHost: cfg.AGENT_BRIDGE_HOST_NAME });
        const removed = store.removeHost(name);
        console.log(removed ? `Removed host "${name}".` : `Host "${name}" was not registered.`);
        return;
    }
    if (cmd === 'notify') {
        const body = positional.join(' ').trim();
        if (!body) throw new Error('Usage: agent-bridge-mcp notify [--from <agent>] [--subject <subj>] "<message>"');
        const from = typeof flags.from === 'string' ? flags.from : path.basename(process.cwd());
        const subject = typeof flags.subject === 'string' ? flags.subject : '';
        const file = writeMail({ mailRoot: mailDir, to: NOTIFY_MAILBOX_SLUG, from, subject, body });
        console.log(`Queued notification: ${file}`);
        return;
    }
    if (cmd === 'smoke') {
        const port = flags.port ? Number(flags.port) : (cfg.AGENT_BRIDGE_PUBLIC_URL ? Number(cfg.AGENT_BRIDGE_PORT || 3210) : null);
        const res = await runSmoke({ stateDir, httpPort: port });
        if (!res.ok) process.exitCode = 1;
        return;
    }
    if (cmd === 'satellite') {
        await startSatellite({
            hubUrl: flags['hub-url'] || cfg.AGENT_BRIDGE_HUB_URL,
            token: flags.token || cfg.AGENT_BRIDGE_HOST_TOKEN,
            workspaceRoots: flags.workspaces || cfg.AGENT_BRIDGE_WORKSPACE_ROOTS,
            stateDir,
            mailDir,
        });
        return;
    }
    if (cmd === 'start') {
        const daemon = await startDaemon({
            ...cfg,
            stateDir,
            mailDir,
            ...(flags['public-url'] ? { publicUrl: flags['public-url'] } : {}),
            ...(flags.port ? { port: Number(flags.port) } : {}),
            ...(flags.workspaces ? { AGENT_BRIDGE_WORKSPACE_ROOTS: flags.workspaces } : {}),
            ...(flags['allow-all-ips'] ? { allowedCidrs: [] } : {}),
        });
        const shutdown = async () => {
            await daemon.close();
            process.exit(0);
        };
        process.once('SIGINT', shutdown);
        process.once('SIGTERM', shutdown);
        return;
    }

    throw new Error(`Unknown command: ${cmd}. Run \`agent-bridge-mcp --help\`.`);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    runCli().catch((err) => {
        console.error(`[agent-bridge] error: ${err.message}`);
        process.exit(1);
    });
}
