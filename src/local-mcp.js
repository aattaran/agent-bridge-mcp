// Local bridge socket server & stdio MCP adapter for local IDE/CLI agents (`agent-bridge-mcp mcp`).
//   - createLocalSocketServer(): runs inside the daemon on an owner-only Unix socket / named pipe (0600)
//     with a per-start owner-only token (0600), delegating tools/list and tools/call to buildBridgeServer()
//     plus wait/subscribe persistent push channels with in-band cancel.
//   - createLocalMcpServer(): stdio MCP server that dials local.sock and fails loudly if offline.

import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import { z } from 'zod';
import { WORKSPACE_SLUG_RE } from './dispatch.js';
import { buildBridgeServer } from './mcp-server.js';
import { defaultStateDir, localSocketPath, localTokenPath } from './paths.js';

const MAX_LINE_BYTES = 256 * 1024;
const MAX_MESSAGE_CHARS = 20_000;
const MAX_WAIT_SECONDS = 25;
const HEADER_TIMEOUT_MS = 5_000;
const DEFAULT_REQUEST_TIMEOUT_MS = 60_000;
const DEFAULT_CANCEL_TIMEOUT_MS = 5_000;
const SUPPORTED_METHODS = new Set(['tools/list', 'tools/call', 'wait/subscribe']);
const SESSION_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{3,127}$/;

function isPlainObject(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function tokensMatch(provided, expected) {
    if (typeof provided !== 'string' || typeof expected !== 'string') return false;
    const a = Buffer.from(provided, 'utf8');
    const b = Buffer.from(expected, 'utf8');
    return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function writeOwnerFile(file, content) {
    fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
    const tmp = `${file}.tmp-${process.pid}-${crypto.randomBytes(4).toString('hex')}`;
    fs.writeFileSync(tmp, content, { mode: 0o600 });
    fs.chmodSync(tmp, 0o600);
    fs.renameSync(tmp, file);
}

function probe(socketPath) {
    return new Promise((resolve) => {
        const s = net.createConnection(socketPath);
        s.on('connect', () => { s.destroy(); resolve(true); });
        s.on('error', () => resolve(false));
    });
}

function replyAndClose(sock, payload) {
    return new Promise((resolve) => {
        if (sock.destroyed || !sock.writable) return resolve(false);
        let settled = false;
        const finishWrite = (ok) => {
            if (settled) return;
            settled = true;
            sock.off('error', onErr);
            sock.off('close', onClose);
            resolve(ok);
        };
        const onErr = () => finishWrite(false);
        const onClose = () => finishWrite(false);
        sock.once('error', onErr);
        sock.once('close', onClose);
        sock.write(`${JSON.stringify(payload)}\n`, 'utf8', (err) => {
            if (err) return finishWrite(false);
            sock.end();
            finishWrite(true);
        });
    });
}

function unlinkIfPresent(file) {
    if (String(file).startsWith('\\\\.\\pipe\\')) return null;
    try {
        fs.unlinkSync(file);
        return null;
    } catch (err) {
        if (err.code === 'ENOENT') return null;
        return err;
    }
}

export function createLocalSocketServer({
    socketPath = localSocketPath(),
    tokenPath = localTokenPath(socketPath),
    dispatcher,
    store,
    audit = () => {},
    onRouteReply = null,
    outbox = null,
    peekQueued = null,
    ackQueued = null,
}) {
    const activeSockets = new Set();
    const waiters = new Map(); // slug -> Set<{ sock, sessionId, deliver }>
    const inFlightQueued = new Set();
    const repliedRouteIds = new Set();
    let server = null;
    let token = null;
    let bound = false;

    function isLive(waiter) {
        return !waiter.sock.destroyed && waiter.sock.writable;
    }

    function listWaiters() {
        const slugs = [];
        for (const [slug, set] of waiters) {
            for (const w of set) {
                if (isLive(w)) {
                    slugs.push(slug);
                    break;
                }
            }
        }
        return slugs.sort();
    }

    function removeWaiter(slug, waiter) {
        const set = waiters.get(slug);
        if (!set) return;
        set.delete(waiter);
        if (!set.size) waiters.delete(slug);
    }

    function waitForMessage(slug, waitSeconds, sock, setFlushNotifier, sessionId, cancelSignal = null, onRegistered = null) {
        if (sock.destroyed || !sock.writable) return Promise.resolve({ status: 'empty', agent: slug });
        if (sessionId && peekQueued) {
            const queued = peekQueued(sessionId);
            if (queued) {
                const flightKey = `${sessionId}:${queued.message_id}`;
                if (!inFlightQueued.has(flightKey)) {
                    inFlightQueued.add(flightKey);
                    setFlushNotifier((flushed) => {
                        inFlightQueued.delete(flightKey);
                        if (flushed) {
                            ackQueued?.(sessionId, queued.message_id);
                            if (queued.mcp_conversation_id && !repliedRouteIds.has(queued.message_id)) {
                                const conv = store.get(queued.mcp_conversation_id);
                                if (conv && conv.status !== 'failed') {
                                    store.update(queued.mcp_conversation_id, {
                                        status: 'working',
                                        note: `Delivered queued message to live \`${queued.slug}\` listener.`,
                                        waitingOn: null,
                                    });
                                }
                            }
                        }
                    });
                    return Promise.resolve({
                        status: 'message',
                        ...(queued.event_type ? { event_type: queued.event_type } : {}),
                        ...(queued.reply_conversation_id ? { conversation_id: queued.reply_conversation_id } : {}),
                        message_id: queued.message_id,
                        from: queued.from,
                        text: queued.text,
                        sent_at: queued.sent_at,
                    });
                }
            }
        }
        if (waitSeconds !== null && waitSeconds <= 0) return Promise.resolve({ status: 'empty', agent: slug });
        if (cancelSignal?.aborted) return Promise.resolve({ status: 'cancelled', agent: slug });
        return new Promise((resolve) => {
            let settled = false;
            let timer = null;
            const done = (result) => {
                if (settled) return;
                settled = true;
                if (timer) clearTimeout(timer);
                cancelSignal?.removeEventListener('abort', onCancel);
                sock.off('close', onClose);
                removeWaiter(slug, waiter);
                resolve(result);
            };
            const onClose = () => done({ status: 'disconnected', agent: slug });
            const onCancel = () => done({ status: 'cancelled', agent: slug });
            const waiter = {
                sock,
                sessionId,
                deliver: (payload) => new Promise((resolveDelivery) => {
                    if (settled || sock.destroyed || !sock.writable) return resolveDelivery(false);
                    setFlushNotifier(resolveDelivery);
                    done({ status: 'message', ...payload });
                }),
            };
            const set = waiters.get(slug) || new Set();
            set.add(waiter);
            waiters.set(slug, set);
            if (waitSeconds !== null) {
                timer = setTimeout(() => done({ status: 'empty', agent: slug }), waitSeconds * 1000);
            }
            cancelSignal?.addEventListener('abort', onCancel, { once: true });
            sock.once('close', onClose);
            onRegistered?.();
        });
    }

    async function pushToListener(slug, makePayload) {
        const set = waiters.get(slug);
        if (!set) return false;
        for (const waiter of [...set]) {
            if (!isLive(waiter)) {
                removeWaiter(slug, waiter);
                continue;
            }
            const payload = makePayload();
            removeWaiter(slug, waiter);
            const flushed = await waiter.deliver(payload);
            if (flushed) return true;
        }
        return false;
    }

    function holds(waiter, sessionId) {
        return Boolean(sessionId) && waiter.sessionId === sessionId;
    }

    function sessionWaiter(sessionId) {
        for (const [slug, set] of waiters) {
            for (const w of set) {
                if (holds(w, sessionId) && isLive(w)) return slug;
            }
        }
        return null;
    }

    async function pushToSession(sessionId, makePayload) {
        for (const [slug, set] of [...waiters]) {
            for (const waiter of [...set]) {
                if (!holds(waiter, sessionId)) continue;
                if (!isLive(waiter)) {
                    removeWaiter(slug, waiter);
                    continue;
                }
                const payload = makePayload();
                removeWaiter(slug, waiter);
                const flushed = await waiter.deliver(payload);
                if (flushed) return true;
            }
        }
        return false;
    }

    function registerLocalTools(mcpServer, sock, setFlushNotifier) {
        mcpServer.registerTool(
            'wait_for_message',
            {
                title: 'Wait for Real-Time Bridge Message',
                description: `Register as a live local listener for an agent slug and long-poll up to ${MAX_WAIT_SECONDS}s for a real-time message.`,
                inputSchema: {
                    agent: z.string().regex(WORKSPACE_SLUG_RE, 'agent must be a valid slug'),
                    wait_seconds: z.number().int().min(0).max(MAX_WAIT_SECONDS).default(MAX_WAIT_SECONDS),
                    session_id: z.string().regex(SESSION_ID_RE, 'session_id must be 4-128 alphanumeric/._- chars').optional(),
                },
                annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
            },
            async ({ agent, wait_seconds, session_id }) => {
                const result = await waitForMessage(agent, wait_seconds, sock, setFlushNotifier, session_id);
                audit({ tool: 'wait_for_message', clientId: 'local', agent, status: result.status });
                return { content: [{ type: 'text', text: JSON.stringify(result, null, 2) }] };
            },
        );

        mcpServer.registerTool(
            'reply_to_message',
            {
                title: 'Reply to Bridge Message',
                description: 'Send a real-time reply to a message received via wait_for_message or `agent-bridge-mcp listen`.',
                inputSchema: {
                    message_id: z.string().min(1),
                    text: z.string().max(MAX_MESSAGE_CHARS).refine((s) => s.trim().length > 0, 'reply text must be non-empty'),
                },
                annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
            },
            async ({ message_id, text }) => {
                const conv = store.get(message_id);
                if (conv && conv.direction === 'to_listener') {
                    if (conv.status === 'answered') {
                        return { isError: true, content: [{ type: 'text', text: `Message ${message_id} was already answered.` }] };
                    }
                    store.addReply(message_id, { from: conv.workspace, text, ok: true });
                    audit({ tool: 'reply_to_message', clientId: 'local', message_id, agent: conv.workspace, chars: text.length });
                    return { content: [{ type: 'text', text: JSON.stringify({ status: 'sent', message_id }, null, 2) }] };
                }
                if (onRouteReply) {
                    const res = await onRouteReply({ messageId: message_id, text });
                    if (res?.ok) {
                        if (repliedRouteIds.size >= 500) repliedRouteIds.delete(repliedRouteIds.values().next().value);
                        repliedRouteIds.add(message_id);
                        audit({ tool: 'reply_to_message', clientId: 'local', message_id, agent: res.slug, chars: text.length });
                        return { content: [{ type: 'text', text: JSON.stringify({ status: 'sent', message_id }, null, 2) }] };
                    }
                    return { isError: true, content: [{ type: 'text', text: res?.error || `Unknown message_id ${message_id}.` }] };
                }
                return { isError: true, content: [{ type: 'text', text: `Unknown message_id ${message_id}.` }] };
            },
        );
    }

    async function handleLine(sock, line, registerControlHandler = null) {
        let msg;
        try {
            msg = JSON.parse(line);
        } catch {
            return replyAndClose(sock, { ok: false, error: 'malformed request' });
        }
        if (!isPlainObject(msg)) return replyAndClose(sock, { ok: false, error: 'malformed request' });
        if (!tokensMatch(msg.token, token)) {
            audit({ event: 'local_rejected', reason: 'unauthorized' });
            return replyAndClose(sock, { ok: false, error: 'unauthorized' });
        }
        if (!SUPPORTED_METHODS.has(msg.method)) {
            return replyAndClose(sock, { ok: false, error: `unsupported method: ${String(msg.method)}` });
        }
        if (msg.method === 'wait/subscribe') {
            const p = msg.params;
            if (!isPlainObject(p) || typeof p.agent !== 'string' || !WORKSPACE_SLUG_RE.test(p.agent)) {
                return replyAndClose(sock, { ok: false, error: 'invalid agent' });
            }
            const sid = p.session_id ?? p.conversation_id;
            if (sid !== undefined && (typeof sid !== 'string' || !SESSION_ID_RE.test(sid))) {
                return replyAndClose(sock, { ok: false, error: 'invalid session_id' });
            }
            let notifyFlushed = null;
            const setFlushNotifier = (fn) => { notifyFlushed = fn; };
            const cancelController = new AbortController();
            registerControlHandler?.((ctrlLine) => {
                let ctrl;
                try {
                    ctrl = JSON.parse(ctrlLine);
                } catch {
                    sock.destroy();
                    return;
                }
                if (isPlainObject(ctrl) && ctrl.action === 'cancel') cancelController.abort();
                else sock.destroy();
            });
            const onRegistered = () => {
                if (!sock.destroyed && sock.writable) {
                    sock.write(`${JSON.stringify({ ok: true, event: 'subscribed', agent: p.agent })}\n`);
                }
            };
            try {
                const result = await waitForMessage(p.agent, null, sock, setFlushNotifier, sid, cancelController.signal, onRegistered);
                audit({ tool: 'wait_subscribe', clientId: 'local', agent: p.agent, status: result.status });
                const written = await replyAndClose(sock, { ok: true, result });
                notifyFlushed?.(written);
            } catch (err) {
                audit({ event: 'local_error', method: msg.method, message: err.message });
                await replyAndClose(sock, { ok: false, error: err.message });
                notifyFlushed?.(false);
            }
            return;
        }
        if (msg.method === 'tools/call') {
            const p = msg.params;
            if (!isPlainObject(p) || typeof p.name !== 'string' || !p.name || (p.arguments !== undefined && !isPlainObject(p.arguments))) {
                return replyAndClose(sock, { ok: false, error: 'invalid params' });
            }
        }
        let depth = 0;
        if (msg.depth !== undefined) {
            if (typeof msg.depth !== 'number' || !Number.isInteger(msg.depth) || msg.depth < 0) {
                return replyAndClose(sock, { ok: false, error: 'invalid depth' });
            }
            depth = msg.depth;
        }

        let notifyFlushed = null;
        const setFlushNotifier = (fn) => { notifyFlushed = fn; };
        const mcpServer = buildBridgeServer({
            dispatcher,
            store,
            audit,
            clientId: 'local',
            via: 'local MCP bridge',
            outbox,
            depth,
        });
        registerLocalTools(mcpServer, sock, setFlushNotifier);
        const [serverTransport, clientTransport] = InMemoryTransport.createLinkedPair();
        const mcpClient = new Client({ name: 'agent-bridge-local-socket', version: '0.1.0' });
        const onSocketClose = () => { mcpServer.close().catch(() => {}); };
        sock.once('close', onSocketClose);
        try {
            await Promise.all([mcpServer.connect(serverTransport), mcpClient.connect(clientTransport)]);
            const result = msg.method === 'tools/list'
                ? await mcpClient.listTools()
                : await mcpClient.callTool({ name: msg.params.name, arguments: msg.params.arguments ?? {} });
            const written = await replyAndClose(sock, { ok: true, result });
            notifyFlushed?.(written);
        } catch (err) {
            audit({ event: 'local_error', method: msg.method, message: err.message });
            await replyAndClose(sock, { ok: false, error: err.message });
            notifyFlushed?.(false);
        } finally {
            sock.off('close', onSocketClose);
            for (const target of [mcpClient, mcpServer]) {
                try { await target.close(); } catch { /* ignore close race */ }
            }
        }
    }

    function accept(sock) {
        activeSockets.add(sock);
        let chunks = [];
        let totalBytes = 0;
        let handled = false;
        let onControlLine = null;
        let controlBuf = Buffer.alloc(0);

        const feedControl = (buf) => {
            if (!onControlLine || !buf.length) return;
            controlBuf = controlBuf.length ? Buffer.concat([controlBuf, buf]) : buf;
            if (controlBuf.length > MAX_LINE_BYTES) {
                controlBuf = Buffer.alloc(0);
                sock.destroy();
                return;
            }
            while (true) {
                const nl = controlBuf.indexOf(0x0a);
                if (nl === -1) break;
                const ctrlLine = controlBuf.subarray(0, nl).toString('utf8');
                controlBuf = controlBuf.subarray(nl + 1);
                onControlLine(ctrlLine);
            }
        };

        sock.setTimeout(HEADER_TIMEOUT_MS, () => {
            if (handled) return;
            handled = true;
            replyAndClose(sock, { ok: false, error: 'request timeout' });
        });
        sock.on('data', (chunk) => {
            if (handled) {
                feedControl(chunk);
                return;
            }
            totalBytes += chunk.length;
            if (totalBytes > MAX_LINE_BYTES) {
                handled = true;
                sock.setTimeout(0);
                replyAndClose(sock, { ok: false, error: 'request too large' });
                return;
            }
            const nl = chunk.indexOf(0x0a);
            if (nl === -1) {
                chunks.push(chunk);
                return;
            }
            handled = true;
            sock.setTimeout(0);
            chunks.push(chunk.subarray(0, nl));
            const rest = chunk.subarray(nl + 1);
            const line = Buffer.concat(chunks).toString('utf8');
            chunks = [];
            handleLine(sock, line, (fn) => {
                onControlLine = fn;
                feedControl(rest);
            }).catch((err) => replyAndClose(sock, { ok: false, error: err.message }));
        });
        sock.on('end', () => {
            if (handled) return;
            handled = true;
            sock.setTimeout(0);
            replyAndClose(sock, { ok: false, error: 'malformed request' });
        });
        sock.on('error', () => {});
        sock.on('close', () => activeSockets.delete(sock));
    }

    function close() {
        for (const sock of activeSockets) sock.destroy();
        activeSockets.clear();
        const finish = (closeErr) => {
            const errors = closeErr ? [closeErr] : [];
            if (bound) {
                bound = false;
                for (const file of [socketPath, tokenPath]) {
                    const err = unlinkIfPresent(file);
                    if (err) errors.push(err);
                }
            }
            if (errors.length) return Promise.reject(errors[0]);
            return Promise.resolve();
        };
        if (!server) return finish(null);
        const s = server;
        server = null;
        return new Promise((resolve, reject) => s.close((err) => finish(err).then(resolve, reject)));
    }

    return {
        socketPath,
        tokenPath,
        async listen() {
            const isPipe = String(socketPath).startsWith('\\\\.\\pipe\\');
            if (!isPipe) {
                fs.mkdirSync(path.dirname(socketPath), { recursive: true, mode: 0o700 });
                let st = null;
                try { st = fs.lstatSync(socketPath); } catch (err) { if (err.code !== 'ENOENT') throw err; }
                if (st) {
                    if (!st.isSocket()) throw new Error(`${socketPath} exists and is not a socket`);
                    if (await probe(socketPath)) throw new Error(`a local bridge is already serving ${socketPath}`);
                    fs.unlinkSync(socketPath);
                }
            }
            token = crypto.randomBytes(32).toString('hex');
            server = net.createServer(accept);
            await new Promise((resolve, reject) => {
                server.once('error', reject);
                server.listen(socketPath, resolve);
            });
            bound = true;
            try {
                if (!isPipe) fs.chmodSync(socketPath, 0o600);
                writeOwnerFile(tokenPath, `${token}\n`);
            } catch (err) {
                await close();
                throw err;
            }
        },
        close,
        pushToListener,
        pushToSession,
        sessionWaiter,
        listWaiters,
    };
}

export async function routeToListener({ from, target, message, waitSeconds = MAX_WAIT_SECONDS, dispatcher, store, pushToListener, audit = () => {} }) {
    if (typeof target !== 'string' || !WORKSPACE_SLUG_RE.test(target)) {
        return { ok: false, error: `Invalid listener slug: ${String(target).slice(0, 60)}` };
    }
    if (typeof message !== 'string' || !message.trim() || message.length > MAX_MESSAGE_CHARS) {
        return { ok: false, error: `message must be 1..${MAX_MESSAGE_CHARS} non-empty characters` };
    }
    if (!Number.isInteger(waitSeconds) || waitSeconds < 0 || waitSeconds > MAX_WAIT_SECONDS) {
        return { ok: false, error: `wait_seconds must be an integer 0..${MAX_WAIT_SECONDS}` };
    }

    let conv = null;
    const makePayload = () => {
        if (!conv) {
            conv = store.create(target);
            store.update(conv.id, { status: 'working', waitingOn: 'listener', direction: 'to_listener', from });
        }
        return { message_id: conv.id, from, text: message, sent_at: new Date().toISOString() };
    };
    const pushed = await pushToListener(target, makePayload);
    if (pushed) {
        audit({ tool: 'send_to_listener', from, target, message_id: conv.id, route: 'pushed', chars: message.length });
        await store.waitFor(conv.id, 0, waitSeconds);
        const updated = store.get(conv.id);
        if (updated?.replies?.length > 0) {
            return { ok: true, result: { route: 'answered', message_id: conv.id, target, reply: updated.replies[0].text } };
        }
        return {
            ok: true,
            result: { route: 'pushed', message_id: conv.id, target, note: 'Delivered to listening agent in real time; no reply within wait_seconds.' },
        };
    }
    if (conv) store.update(conv.id, { status: 'failed', error: 'waiter disconnected before flush', waitingOn: null });

    dispatcher.sendMail({ to: target, from, subject: `from ${from}`, body: message });
    audit({ tool: 'send_to_listener', from, target, route: 'mailbox', chars: message.length });
    return { ok: true, result: { route: 'mailbox', target, note: 'Delivered to agent mailbox (offline).' } };
}

export function callLocalBridge({
    socketPath = localSocketPath(),
    tokenPath = localTokenPath(socketPath),
    method,
    params,
    depth = 0,
    timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
    signal = null,
}) {
    if (signal?.aborted) return Promise.reject(new Error('Local bridge request cancelled'));
    let token;
    try {
        token = fs.readFileSync(tokenPath, 'utf8').trim();
    } catch (err) {
        return Promise.reject(new Error(`Cannot read local bridge token at ${tokenPath} (${err.code || err.message}) — is \`agent-bridge-mcp start\` running?`));
    }
    if (!token) {
        return Promise.reject(new Error(`Local bridge token at ${tokenPath} is empty — is \`agent-bridge-mcp start\` running?`));
    }
    return new Promise((resolve, reject) => {
        const sock = net.createConnection(socketPath);
        let settled = false;
        let buf = '';
        const cleanupSignal = () => signal?.removeEventListener('abort', onAbort);
        const fail = (err) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            cleanupSignal();
            sock.destroy();
            reject(err);
        };
        const succeed = (value) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            cleanupSignal();
            sock.destroy();
            resolve(value);
        };
        const onAbort = () => fail(new Error('Local bridge request cancelled'));
        signal?.addEventListener('abort', onAbort, { once: true });
        const timer = setTimeout(() => fail(new Error(`Local bridge timed out after ${timeoutMs} ms`)), timeoutMs);
        sock.setEncoding('utf8');
        sock.on('error', (err) => fail(new Error(`Cannot reach local bridge at ${socketPath} (${err.code || err.message}) — is \`agent-bridge-mcp start\` running?`)));
        sock.on('connect', () => {
            sock.write(`${JSON.stringify({ token, method, ...(params !== undefined ? { params } : {}), ...(depth > 0 ? { depth } : {}) })}\n`);
        });
        sock.on('data', (chunk) => {
            buf += chunk;
            const nl = buf.indexOf('\n');
            if (nl === -1) return;
            const line = buf.slice(0, nl);
            let resp;
            try { resp = JSON.parse(line); } catch { return fail(new Error('Local bridge returned malformed JSON')); }
            if (!resp?.ok) return fail(new Error(resp?.error || 'Local bridge rejected request'));
            succeed(resp.result);
        });
        sock.on('close', () => {
            if (!settled) fail(new Error('Local bridge closed the connection before answering'));
        });
    });
}

export function subscribeLocalBridge({
    socketPath = localSocketPath(),
    tokenPath = localTokenPath(socketPath),
    agent,
    sessionId = null,
    cancelTimeoutMs = DEFAULT_CANCEL_TIMEOUT_MS,
    onSubscribed = () => {},
}) {
    let token;
    try {
        token = fs.readFileSync(tokenPath, 'utf8').trim();
    } catch (err) {
        return {
            promise: Promise.reject(new Error(`Cannot read local bridge token at ${tokenPath} (${err.code || err.message}) — is \`agent-bridge-mcp start\` running?`)),
            cancel: () => {},
        };
    }
    if (!token) {
        return {
            promise: Promise.reject(new Error(`Local bridge token at ${tokenPath} is empty — is \`agent-bridge-mcp start\` running?`)),
            cancel: () => {},
        };
    }

    let settled = false;
    let sentSubscribe = false;
    let cancelling = false;
    let cancelTimer = null;
    let buf = '';
    const sock = net.createConnection(socketPath);

    let resolvePromise;
    let rejectPromise;
    const promise = new Promise((resolve, reject) => {
        resolvePromise = resolve;
        rejectPromise = reject;
    });

    const fail = (err) => {
        if (settled) return;
        settled = true;
        if (cancelTimer) clearTimeout(cancelTimer);
        sock.destroy();
        rejectPromise(err);
    };
    const succeed = (value) => {
        if (settled) return;
        settled = true;
        if (cancelTimer) clearTimeout(cancelTimer);
        sock.destroy();
        resolvePromise(value);
    };

    sock.setEncoding('utf8');
    sock.on('error', (err) => {
        if (cancelling && (err.code === 'EPIPE' || err.code === 'ECONNRESET')) return;
        fail(new Error(`Cannot reach local bridge at ${socketPath} (${err.code || err.message}) — is \`agent-bridge-mcp start\` running?`));
    });
    sock.on('connect', () => {
        if (settled) return;
        sentSubscribe = true;
        const params = { agent, ...(sessionId ? { session_id: sessionId } : {}) };
        sock.write(`${JSON.stringify({ token, method: 'wait/subscribe', params })}\n`);
    });
    sock.on('data', (chunk) => {
        buf += chunk;
        while (!settled) {
            const nl = buf.indexOf('\n');
            if (nl === -1) return;
            const line = buf.slice(0, nl);
            buf = buf.slice(nl + 1);
            let resp;
            try { resp = JSON.parse(line); } catch { return fail(new Error('Local bridge returned malformed JSON')); }
            if (resp?.ok && resp.event === 'subscribed') {
                onSubscribed();
                continue;
            }
            if (!resp?.ok) {
                const err = new Error(resp?.error || 'Local bridge rejected request');
                if (resp?.error !== 'unauthorized') err.fatal = true;
                return fail(err);
            }
            return succeed(resp.result);
        }
    });
    sock.on('close', () => {
        if (!settled) fail(new Error('Local bridge closed the connection before answering'));
    });

    const cancel = () => {
        if (settled || cancelling) return;
        cancelling = true;
        if (!sentSubscribe) {
            succeed({ status: 'cancelled', agent });
            return;
        }
        cancelTimer = setTimeout(() => fail(new Error(`Local bridge cancel timed out after ${cancelTimeoutMs} ms`)), cancelTimeoutMs);
        if (!sock.destroyed && sock.writable) {
            sock.write('{"action":"cancel"}\n', (err) => {
                if (err && err.code !== 'EPIPE' && err.code !== 'ECONNRESET') {
                    fail(new Error(`Local bridge cancel write failed (${err.code || err.message})`));
                }
            });
        }
    };

    return { promise, cancel };
}

export function createLocalMcpServer({
    stateDir = defaultStateDir(),
    socketPath = localSocketPath(stateDir),
    tokenPath = localTokenPath(socketPath, stateDir),
    timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
    depth = 0,
} = {}) {
    const server = new Server(
        { name: 'agent-bridge-mcp', version: '0.1.0' },
        { capabilities: { tools: {} } },
    );
    server.setRequestHandler(ListToolsRequestSchema, async (_req, extra) => {
        const result = await callLocalBridge({ socketPath, tokenPath, method: 'tools/list', depth, timeoutMs, signal: extra?.signal });
        return { tools: result.tools };
    });
    server.setRequestHandler(CallToolRequestSchema, async (req, extra) => {
        try {
            return await callLocalBridge({
                socketPath,
                tokenPath,
                method: 'tools/call',
                params: { name: req.params.name, arguments: req.params.arguments ?? {} },
                depth,
                timeoutMs,
                signal: extra?.signal,
            });
        } catch (err) {
            return { isError: true, content: [{ type: 'text', text: err.message }] };
        }
    });
    return server;
}

export async function runLocalMcpMain(opts = {}) {
    const server = createLocalMcpServer(opts);
    await server.connect(new StdioServerTransport());
}
