// Zero-token real-time wake-up listener (`agent-bridge-mcp listen`).
// Holds ONE continuous wait/subscribe connection on local.sock, polls the local agent mailbox,
// and exits 0 with a single JSON event on stdout when a real-time push or unread mail arrives.

import fs from 'node:fs';
import path from 'node:path';
import { WORKSPACE_SLUG_RE } from './dispatch.js';
import { subscribeLocalBridge } from './local-mcp.js';
import { defaultMailDir, defaultStateDir, localSocketPath, localTokenPath } from './paths.js';

const SESSION_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{3,127}$/;
const MIN_MAIL_POLL_MS = 50;
const MAX_MAIL_POLL_MS = 60_000;
const DEFAULT_MAIL_POLL_MS = 1_000;
const DEFAULT_MAX_BRIDGE_ERRORS = 5;
const DEFAULT_RETRY_DELAY_MS = 2_000;
const DEFAULT_MAIL_MAX_BYTES = 16 * 1024;

export function slugForWorkspace(cwd) {
    const raw = path.basename(path.resolve(cwd)).trim().toLowerCase().replace(/\s+/g, '-');
    if (!WORKSPACE_SLUG_RE.test(raw)) {
        throw new Error(`Workspace directory "${cwd}" does not produce a valid slug ("${raw}")`);
    }
    return raw;
}

export function listUnreadMail(mailDirs, { maxBytes = DEFAULT_MAIL_MAX_BYTES } = {}) {
    const seenDirs = new Set();
    const found = [];

    for (const dir of mailDirs) {
        const resolved = path.resolve(dir);
        if (seenDirs.has(resolved)) continue;
        seenDirs.add(resolved);

        let entries;
        try {
            entries = fs.readdirSync(resolved, { withFileTypes: true });
        } catch (err) {
            if (err.code === 'ENOENT') continue;
            throw err;
        }

        for (const entry of entries) {
            if (!entry.isFile() || entry.name.startsWith('.') || !entry.name.endsWith('.md')) continue;
            const fullPath = path.join(resolved, entry.name);
            let raw;
            try {
                raw = fs.readFileSync(fullPath);
            } catch (err) {
                if (err.code === 'ENOENT') continue;
                throw err;
            }
            const truncated = raw.length > maxBytes;
            const content = (truncated ? raw.subarray(0, maxBytes) : raw).toString('utf8');
            found.push({
                mailbox: path.basename(resolved),
                name: entry.name,
                path: fullPath,
                content,
                ...(truncated ? { truncated: true } : {}),
            });
        }
    }

    found.sort((a, b) => a.name.localeCompare(b.name) || a.path.localeCompare(b.path));
    return found;
}

export function parseListenArgs(argv, env = process.env, cwd = process.cwd()) {
    let agent = null;
    let sessionId = env.AGENT_BRIDGE_SESSION_ID || env.ANTIGRAVITY_CONVERSATION_ID || null;
    let stateDir = defaultStateDir(env);
    let mailDir = defaultMailDir(env);
    let socketPath = null;
    let mailPollMs = DEFAULT_MAIL_POLL_MS;

    const requireValue = (flag, i) => {
        if (i + 1 >= argv.length || !argv[i + 1]) throw new Error(`Missing value for ${flag}`);
        return argv[i + 1];
    };

    for (let i = 0; i < argv.length; i += 1) {
        const arg = argv[i];
        switch (arg) {
            case '--agent':
                agent = requireValue(arg, i).trim().toLowerCase();
                i += 1;
                break;
            case '--session-id':
            case '--conversation-id':
                sessionId = requireValue(arg, i).trim();
                i += 1;
                break;
            case '--state-dir':
                stateDir = path.resolve(requireValue(arg, i));
                i += 1;
                break;
            case '--mail-dir':
                mailDir = path.resolve(requireValue(arg, i));
                i += 1;
                break;
            case '--socket':
                socketPath = path.resolve(requireValue(arg, i));
                i += 1;
                break;
            case '--mail-poll-ms': {
                const raw = requireValue(arg, i);
                if (!/^\d+$/.test(raw)) throw new Error(`--mail-poll-ms must be an integer ${MIN_MAIL_POLL_MS}..${MAX_MAIL_POLL_MS}`);
                mailPollMs = Number.parseInt(raw, 10);
                i += 1;
                break;
            }
            default:
                throw new Error(`Unknown listen argument: ${arg}`);
        }
    }

    if (!agent) agent = slugForWorkspace(cwd);
    if (!WORKSPACE_SLUG_RE.test(agent)) throw new Error(`Invalid --agent slug: "${agent}"`);
    if (sessionId && !SESSION_ID_RE.test(sessionId)) {
        throw new Error('session-id must be 4-128 alphanumeric/._- characters');
    }
    if (!Number.isInteger(mailPollMs) || mailPollMs < MIN_MAIL_POLL_MS || mailPollMs > MAX_MAIL_POLL_MS) {
        throw new Error(`--mail-poll-ms must be an integer ${MIN_MAIL_POLL_MS}..${MAX_MAIL_POLL_MS}`);
    }
    const resolvedSocket = socketPath || localSocketPath(stateDir);
    return {
        agent,
        sessionId,
        mailDirs: [path.join(mailDir, agent)],
        socketPath: resolvedSocket,
        tokenPath: localTokenPath(resolvedSocket, stateDir),
        mailPollMs,
    };
}

function sleepAbortable(ms, signal) {
    return new Promise((resolve) => {
        if (signal?.aborted) return resolve();
        let done = false;
        const finish = () => {
            if (done) return;
            done = true;
            clearTimeout(timer);
            signal?.removeEventListener('abort', finish);
            resolve();
        };
        const timer = setTimeout(finish, ms);
        signal?.addEventListener('abort', finish, { once: true });
    });
}

export async function waitForEvent({
    agent,
    sessionId = null,
    mailDirs = [],
    socketPath = localSocketPath(),
    tokenPath = localTokenPath(socketPath),
    mailPollMs = DEFAULT_MAIL_POLL_MS,
    maxBridgeErrors = DEFAULT_MAX_BRIDGE_ERRORS,
    retryDelayMs = DEFAULT_RETRY_DELAY_MS,
    maxBytes = DEFAULT_MAIL_MAX_BYTES,
    signal = null,
    subscribeBridgeImpl = subscribeLocalBridge,
}) {
    if (!WORKSPACE_SLUG_RE.test(agent || '')) throw new Error(`Invalid agent slug: "${agent}"`);
    if (sessionId && !SESSION_ID_RE.test(sessionId)) throw new Error(`Invalid sessionId: "${sessionId}"`);
    if (signal?.aborted) throw new Error('waitForEvent aborted');

    let consecutiveErrors = 0;

    while (!signal?.aborted) {
        const unread = listUnreadMail(mailDirs, { maxBytes });
        if (unread.length > 0) {
            return { event: 'mailbox', agent, ...(sessionId ? { session_id: sessionId } : {}), files: unread };
        }

        const sub = subscribeBridgeImpl({
            socketPath,
            tokenPath,
            agent,
            sessionId,
            onSubscribed: () => { consecutiveErrors = 0; },
        });

        let pollTimer = null;
        let mailCheckErr = null;
        const stopPolling = () => {
            if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
        };
        if (mailDirs.length > 0) {
            pollTimer = setInterval(() => {
                try {
                    if (listUnreadMail(mailDirs, { maxBytes }).length > 0) {
                        stopPolling();
                        sub.cancel();
                    }
                } catch (err) {
                    mailCheckErr = err;
                    stopPolling();
                    sub.cancel();
                }
            }, mailPollMs);
        }

        const onOuterAbort = () => {
            stopPolling();
            sub.cancel();
        };
        signal?.addEventListener('abort', onOuterAbort, { once: true });
        if (signal?.aborted) onOuterAbort();

        let result;
        try {
            result = await sub.promise;
        } catch (err) {
            stopPolling();
            signal?.removeEventListener('abort', onOuterAbort);
            if (mailCheckErr) throw mailCheckErr;
            if (signal?.aborted) throw new Error('waitForEvent aborted');
            if (err?.fatal) throw err;
            consecutiveErrors += 1;
            if (consecutiveErrors >= maxBridgeErrors) {
                throw new Error(`Bridge unreachable after ${consecutiveErrors} attempt(s): ${err.message}`);
            }
            await sleepAbortable(retryDelayMs, signal);
            continue;
        } finally {
            stopPolling();
            signal?.removeEventListener('abort', onOuterAbort);
        }

        if (!result || typeof result !== 'object' || typeof result.status !== 'string') {
            throw new Error('wait/subscribe returned unexpected payload shape');
        }
        if (result.status === 'message') {
            return { event: 'bridge_message', agent, ...(sessionId ? { session_id: sessionId } : {}), message: result };
        }
        if (result.status === 'cancelled') {
            consecutiveErrors = 0;
            if (mailCheckErr) throw mailCheckErr;
            if (signal?.aborted) throw new Error('waitForEvent aborted');
            const files = listUnreadMail(mailDirs, { maxBytes });
            if (files.length > 0) {
                return { event: 'mailbox', agent, ...(sessionId ? { session_id: sessionId } : {}), files };
            }
            continue;
        }
        throw new Error(`Unexpected wait/subscribe status: "${result.status}"`);
    }

    throw new Error('waitForEvent aborted');
}

export async function runListenMain(argv = process.argv.slice(2)) {
    const opts = parseListenArgs(argv);
    const controller = new AbortController();
    let exitSignal = null;
    const onSignal = (sig) => {
        exitSignal = sig;
        controller.abort();
    };
    process.once('SIGINT', onSignal);
    process.once('SIGTERM', onSignal);
    try {
        const result = await waitForEvent({
            agent: opts.agent,
            sessionId: opts.sessionId,
            mailDirs: opts.mailDirs,
            socketPath: opts.socketPath,
            tokenPath: opts.tokenPath,
            mailPollMs: opts.mailPollMs,
            signal: controller.signal,
        });
        process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
    } catch (err) {
        if (exitSignal) {
            process.exitCode = exitSignal === 'SIGINT' ? 130 : 143;
            return;
        }
        process.stderr.write(`[agent-bridge listen] error: ${err.message}\n`);
        process.exitCode = 1;
    } finally {
        process.off('SIGINT', onSignal);
        process.off('SIGTERM', onSignal);
    }
}
