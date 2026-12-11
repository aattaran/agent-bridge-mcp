// Claude Code --channels stdio MCP server (`agent-bridge-mcp channel`).
// When launched under --channels or --dangerously-load-development-channels naming server:agent-bridge,
// dials the bridge's channel socket, pushes incoming bridge messages directly into Claude's active context,
// and exposes `reply` and `send_to_listener` tools.

import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import { channelSocketPath } from './paths.js';

const SERVER_NAME = 'agent-bridge';
const CHANNEL_FLAGS = ['--dangerously-load-development-channels', '--channels'];
const ENTRY = `server:${SERVER_NAME}`;
const PLUGIN_ENTRY_RE = /^plugin:[^@\s]+@[^@\s]+$/;
const PLUGIN_PREFIX = 'plugin:agent-bridge-channel@';
const MAIL_TIMEOUT_MS = 15_000;

const INSTRUCTIONS = [
    'Messages from your local agent-bridge arrive as a <channel> tag with a conversation_id.',
    'Do what the message asks in this workspace, then answer with the reply tool, passing the conversation_id from the tag.',
    'Your reply text is delivered to the sender verbatim, so make it a concise answer.',
    'To message another local agent listening on the bridge by its slug, use the send_to_listener tool.',
].join(' ');

export function channelEntry(env = process.env) {
    const named = env.AGENT_BRIDGE_CHANNEL_ENTRY;
    if (named === undefined) return ENTRY;
    if (!PLUGIN_ENTRY_RE.test(named)) {
        throw new Error(`AGENT_BRIDGE_CHANNEL_ENTRY must be plugin:<name>@<marketplace>, got ${JSON.stringify(named)}`);
    }
    return named;
}

function channelEntries(argv) {
    const named = [];
    for (let i = 0; i < argv.length; i += 1) {
        const arg = argv[i];
        const flag = CHANNEL_FLAGS.find((f) => arg.startsWith(`${f}=`));
        if (flag) named.push(arg.slice(flag.length + 1));
        if (!CHANNEL_FLAGS.includes(arg)) continue;
        for (let j = i + 1; j < argv.length && !argv[j].startsWith('-'); j += 1) named.push(argv[j]);
    }
    return named;
}

export function launchedAsChannel(argv, entry = ENTRY) {
    const named = channelEntries(argv);
    if (!named.includes(entry)) return false;
    return !(entry === ENTRY && named.some((e) => e.startsWith(PLUGIN_PREFIX)));
}

export function tokenizeWinCmdLine(cmdLine) {
    const args = [];
    let i = 0;
    while (i < cmdLine.length) {
        while (i < cmdLine.length && (cmdLine[i] === ' ' || cmdLine[i] === '\t')) i += 1;
        if (i >= cmdLine.length) break;
        let arg = '';
        if (cmdLine[i] === '"') {
            i += 1;
            while (i < cmdLine.length && cmdLine[i] !== '"') arg += cmdLine[i++];
            if (i < cmdLine.length) i += 1;
        } else {
            while (i < cmdLine.length && cmdLine[i] !== ' ' && cmdLine[i] !== '\t') arg += cmdLine[i++];
        }
        args.push(arg);
    }
    return args;
}

export function parentArgv(ppid, { platform = process.platform } = {}) {
    if (platform === 'win32') {
        try {
            const pid = Number(ppid);
            if (!Number.isFinite(pid) || pid <= 0) return [];
            const cmdLine = execFileSync('powershell.exe', [
                '-NoProfile', '-Command',
                `(Get-CimInstance Win32_Process -Filter "ProcessId=${pid}").CommandLine`,
            ], { encoding: 'utf8', timeout: 10_000, windowsHide: true }).trim();
            return cmdLine ? tokenizeWinCmdLine(cmdLine) : [];
        } catch {
            return [];
        }
    }
    try {
        return fs.readFileSync(`/proc/${ppid}/cmdline`, 'utf8').split('\0').filter(Boolean);
    } catch {
        return [];
    }
}

export function createChannel({
    argv,
    entry = ENTRY,
    cwd,
    pid,
    socketPath = channelSocketPath(),
    retryMs = [1000, 2000, 5000, 10000, 30000],
    replyTimeoutMs = 10_000,
}) {
    const flagged = launchedAsChannel(argv, entry);
    const server = new Server(
        { name: SERVER_NAME, version: '0.1.0' },
        flagged ? { capabilities: { experimental: { 'claude/channel': {} }, tools: {} }, instructions: INSTRUCTIONS } : { capabilities: {} },
    );
    let sock = null;
    let connected = false;
    let stopped = false;
    let attempt = 0;
    let retryTimer = null;
    let nextReply = 1;
    const pendingReplies = new Map();

    function send(msg) {
        sock.write(`${JSON.stringify(msg)}\n`);
    }

    async function onLine(line) {
        let msg;
        try {
            msg = JSON.parse(line);
        } catch {
            return;
        }
        if (msg.type === 'push') {
            await server.notification({
                method: 'notifications/claude/channel',
                params: { content: String(msg.content), meta: { conversation_id: String(msg.conversation_id) } },
            });
            if (connected) send({ type: 'ack', id: msg.id });
        } else if (msg.type === 'reply_result' || msg.type === 'send_listener_result') {
            pendingReplies.get(msg.id)?.(msg);
        }
    }

    function connect() {
        if (stopped) return;
        sock = net.createConnection(socketPath);
        let buf = '';
        sock.setEncoding('utf8');
        sock.on('connect', () => {
            connected = true;
            attempt = 0;
            send({ type: 'register', pid, cwd });
        });
        sock.on('data', (chunk) => {
            buf += chunk;
            let i;
            while ((i = buf.indexOf('\n')) !== -1) {
                const line = buf.slice(0, i);
                buf = buf.slice(i + 1);
                onLine(line).catch(() => {});
            }
        });
        sock.on('error', () => {});
        sock.on('close', () => {
            connected = false;
            for (const resolve of pendingReplies.values()) resolve({ ok: false, error: 'the bridge connection closed before it answered' });
            pendingReplies.clear();
            if (stopped) return;
            retryTimer = setTimeout(connect, retryMs[Math.min(attempt++, retryMs.length - 1)]);
        });
    }

    function failure(text) {
        return { isError: true, content: [{ type: 'text', text }] };
    }

    if (flagged) {
        server.setRequestHandler(ListToolsRequestSchema, async () => ({
            tools: [
                {
                    name: 'reply',
                    description: 'Answer a message that arrived through agent-bridge. Pass the conversation_id from its <channel> tag.',
                    inputSchema: {
                        type: 'object',
                        properties: {
                            conversation_id: { type: 'string', description: 'The conversation_id attribute of the <channel> tag you are answering' },
                            text: { type: 'string', description: 'Your answer, delivered to the sender verbatim' },
                        },
                        required: ['conversation_id', 'text'],
                    },
                },
                {
                    name: 'send_to_listener',
                    description: 'Send a message to a local agent listening on agent-bridge by its registered slug. Pushes in real time if listening, otherwise drops into its mailbox.',
                    inputSchema: {
                        type: 'object',
                        properties: {
                            target: { type: 'string', description: 'Listener agent slug, e.g. "my-repo" or "cursor-app"' },
                            message: { type: 'string', description: 'Message text to send to the listener agent' },
                            wait_seconds: { type: 'integer', minimum: 0, maximum: 25, description: 'Seconds to wait for a real-time reply when listening (default 25, max 25)' },
                        },
                        required: ['target', 'message'],
                    },
                },
            ],
        }));

        server.setRequestHandler(CallToolRequestSchema, async (req) => {
            if (req.params.name === 'reply') {
                const { conversation_id: conversationId, text } = req.params.arguments ?? {};
                if (typeof conversationId !== 'string' || typeof text !== 'string' || !text.trim()) {
                    return failure('reply needs a conversation_id string and non-empty text.');
                }
                if (!connected) return failure('The agent bridge is offline, so the reply was not delivered. Try again shortly.');
                const id = `r${nextReply++}`;
                const result = await new Promise((resolve) => {
                    const timer = setTimeout(() => resolve({ ok: false, error: `no answer from the bridge within ${replyTimeoutMs} ms` }), replyTimeoutMs);
                    pendingReplies.set(id, (r) => { clearTimeout(timer); resolve(r); });
                    send({ type: 'reply', id, conversation_id: conversationId, text });
                });
                pendingReplies.delete(id);
                return result.ok ? { content: [{ type: 'text', text: 'sent' }] } : failure(`Reply not delivered: ${result.error}`);
            }
            if (req.params.name === 'send_to_listener') {
                const { target, message, wait_seconds: waitSeconds } = req.params.arguments ?? {};
                if (typeof target !== 'string' || !target.trim() || typeof message !== 'string' || !message.trim()) {
                    return failure('send_to_listener needs non-empty target and message strings.');
                }
                const waitSec = waitSeconds === undefined ? 25 : waitSeconds;
                if (!Number.isInteger(waitSec) || waitSec < 0 || waitSec > 25) {
                    return failure('wait_seconds must be an integer 0..25.');
                }
                if (!connected) return failure('The agent bridge is offline, so the message was not delivered. Try again shortly.');
                const id = `r${nextReply++}`;
                const timeoutMs = waitSec * 1000 + MAIL_TIMEOUT_MS + replyTimeoutMs;
                const result = await new Promise((resolve) => {
                    const timer = setTimeout(() => resolve({ ok: false, error: `no answer from the bridge within ${timeoutMs} ms` }), timeoutMs);
                    pendingReplies.set(id, (r) => { clearTimeout(timer); resolve(r); });
                    send({ type: 'send_listener', id, target, message, wait_seconds: waitSec });
                });
                pendingReplies.delete(id);
                return result.ok
                    ? { content: [{ type: 'text', text: JSON.stringify(result.result, null, 2) }] }
                    : failure(`Message not delivered: ${result.error}`);
            }
            throw new Error(`unknown tool ${req.params.name}`);
        });
    }

    return {
        flagged,
        server,
        async start(transport = new StdioServerTransport()) {
            await server.connect(transport);
            if (flagged) connect();
        },
        close() {
            stopped = true;
            clearTimeout(retryTimer);
            sock?.destroy();
            return server.close();
        },
    };
}

export async function runChannelMain() {
    const ch = createChannel({
        argv: parentArgv(process.ppid),
        entry: channelEntry(process.env),
        cwd: process.cwd(),
        pid: process.ppid,
        socketPath: channelSocketPath(),
    });
    await ch.start();
}
