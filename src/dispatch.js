// Transport-agnostic dispatcher for agent-bridge-mcp.
// Routes messages to live local listeners, live Claude Code --channels sessions, workspace mailboxes,
// or headless `claude -p` wakes (stripping API keys so subscriptions are never silently bypassed).

import { execFile } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { loadState, saveState } from './state-file.js';

export const RELAY_SLUG = 'bridge-relay';
export const WORKSPACE_SLUG_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
export const OFFLINE_POLICIES = new Set(['queue', 'claude']);
export const WAKE_TIMEOUT_MS = 30 * 60 * 1000;
const MAX_CONCURRENT_WAKES = 2;
const MAX_MAILED_SUBJECTS = 200;
const MAX_CONVERSATIONS = 200;
const MAX_QUEUED_LISTENER = 50;

const CLAUDE_WAKE_ARGS = ['--output-format', 'json', '--setting-sources', 'project,local', '--permission-mode', 'auto', '--permission-prompts', 'none'];
const CHILD_ENV_DROP = /^(.*_API_KEY|GOOGLE_APPLICATION_CREDENTIALS|CLAUDECODE|CLAUDE_CODE_.*|SLACK_.*|AGENT_BRIDGE_.*)$/;

export function parseMail(raw) {
    const content = String(raw || '').replace(/\r\n/g, '\n');
    const from = /^- from: (.+)$/m.exec(content)?.[1]?.trim() || 'unknown';
    const subject = /^- subject: (.+)$/m.exec(content)?.[1]?.trim() || '';
    const split = content.indexOf('\n\n');
    const forwardTo = /^- forward-to: (.+)$/m.exec(split === -1 ? '' : content.slice(0, split))?.[1]?.trim() || null;
    const body = (split === -1 ? content : content.slice(split + 2)).trim();
    return { from, subject, body, forwardTo };
}

function threadOf(subject) {
    return String(subject || '').replace(/^(re:\s*)+/i, '').trim();
}

export function slugFor(name) {
    return path.basename(String(name || '').trim()).toLowerCase().replace(/\s+/g, '-');
}

export function writeMail({ mailRoot, to, from = RELAY_SLUG, subject = '', body, forwardTo = null }) {
    if (!WORKSPACE_SLUG_RE.test(to)) {
        throw new Error(`Invalid mailbox recipient slug: ${JSON.stringify(to)}`);
    }
    if (typeof body !== 'string' || !body.trim()) {
        throw new Error('Mail body must be a non-empty string');
    }
    const dir = path.join(mailRoot, to);
    fs.mkdirSync(path.join(dir, 'read'), { recursive: true, mode: 0o700 });
    const stamp = new Date().toISOString().replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z');
    const safeFrom = String(from || 'unknown').replace(/[^a-zA-Z0-9._@-]/g, '_');
    const id = crypto.randomBytes(3).toString('hex');
    const filename = `${stamp}-from-${safeFrom}-${id}.md`;
    const headers = [
        `- from: ${from}`,
        `- to: ${to}`,
        ...(subject ? [`- subject: ${subject}`] : []),
        ...(forwardTo ? [`- forward-to: ${forwardTo}`] : []),
    ];
    const content = `${headers.join('\n')}\n\n${body.trim()}\n`;
    const filePath = path.join(dir, filename);
    const tmp = `${filePath}.tmp-${process.pid}-${id}`;
    fs.writeFileSync(tmp, content, { mode: 0o600 });
    fs.renameSync(tmp, filePath);
    return filePath;
}

function workspaceDirs(roots) {
    const dirs = [];
    for (const root of roots) {
        if (!fs.existsSync(root)) continue;
        for (const entry of fs.readdirSync(root, { withFileTypes: true })) {
            if (entry.isDirectory() && !entry.name.startsWith('.')) {
                dirs.push(path.join(root, entry.name));
            }
        }
    }
    return dirs;
}

export function findWorkspaceDir(slug, roots) {
    return workspaceDirs(roots).find((dir) => slugFor(dir) === slug) ?? null;
}

function pidAlive(pid) {
    try {
        process.kill(pid, 0);
        return true;
    } catch (err) {
        return err.code === 'EPERM';
    }
}

export function within(cwd, dir, p = path) {
    const rel = p.relative(dir, cwd);
    return rel === '' || (rel.split(p.sep)[0] !== '..' && !p.isAbsolute(rel));
}

export function liveSessionsIn(dir, sessionsDir) {
    if (!sessionsDir || !fs.existsSync(sessionsDir)) return [];
    const live = [];
    for (const f of fs.readdirSync(sessionsDir).filter((n) => n.endsWith('.json'))) {
        let s;
        try {
            s = JSON.parse(fs.readFileSync(path.join(sessionsDir, f), 'utf8'));
        } catch {
            continue;
        }
        if (s.kind !== 'interactive' || !s.cwd || !pidAlive(s.pid)) continue;
        if (within(s.cwd, dir)) live.push(s);
    }
    return live;
}

export function childEnv(env = process.env, p = path) {
    const out = Object.fromEntries(Object.entries(env).filter(([k]) => !CHILD_ENV_DROP.test(k)));
    const pathKey = Object.keys(out).find((k) => k.toUpperCase() === 'PATH') ?? 'PATH';
    out[pathKey] = [p.dirname(process.execPath), out[pathKey]].filter(Boolean).join(p.delimiter);
    return out;
}

export function wakePrompt({ slug, body, via }) {
    return [
        `A message for the "${slug}" workspace arrived through agent-bridge (${via}).`,
        '',
        body,
        '',
        'Do what it asks in this workspace. Your final response is returned to the sender verbatim,',
        'so end with a concise answer.',
    ].join('\n');
}

export function runClaude({ cwd, prompt, resumeId, claudeBin = 'claude' }) {
    return new Promise((resolve) => {
        const args = ['-p', prompt, ...CLAUDE_WAKE_ARGS, ...(resumeId ? ['--resume', resumeId] : [])];
        execFile(claudeBin, args, { cwd, env: childEnv(), timeout: WAKE_TIMEOUT_MS, maxBuffer: 20 * 1024 * 1024 }, (err, stdout, stderr) => {
            let d;
            try {
                d = JSON.parse(stdout);
            } catch {
                const why = err?.killed ? `timed out after ${WAKE_TIMEOUT_MS / 60000} min` : `exit ${err?.code ?? '?'}`;
                resolve({ ok: false, text: `${why}: ${String(stderr).trim().slice(-800) || '(no output)'}` });
                return;
            }
            resolve({ ok: !d.is_error, text: String(d.result ?? ''), sessionId: d.session_id });
        });
    });
}

function createLimiter(limit) {
    let running = 0;
    const waiting = [];
    return async (fn) => {
        if (running >= limit) await new Promise((r) => waiting.push(r));
        running += 1;
        try {
            return await fn();
        } finally {
            running -= 1;
            waiting.shift()?.();
        }
    };
}

export function createDispatcher({
    mailRoot,
    workspaceRoots = [],
    sessionsDir = null,
    wake = runClaude,
    listeners = null,
    channelRegistry = null,
    stateFile = null,
}) {
    const outbox = path.join(mailRoot, RELAY_SLUG);
    const outboxRead = path.join(outbox, 'read');
    fs.mkdirSync(outboxRead, { recursive: true, mode: 0o700 });

    const saved = stateFile ? loadState(stateFile) : null;
    const lastOrigin = new Map(saved?.version >= 1 ? (saved.lastOrigin ?? []) : []);
    const originBySubject = new Map(saved?.originBySubject ?? []);
    const conversations = new Map(saved?.conversations ?? []);
    const queuedListeners = new Map(saved?.queuedListeners ?? []); // sessionId -> [{ message_id, from, text, sent_at, slug, mcp_conversation_id? }]
    const previousWakes = [...(saved?.runningWakes ?? [])];
    const runningWakes = new Map();
    const wakeInProgress = new Set();
    const limitWake = createLimiter(MAX_CONCURRENT_WAKES);

    function capSet(map, max, key, value) {
        map.delete(key);
        if (map.size >= max) map.delete(map.keys().next().value);
        map.set(key, value);
    }

    function persist() {
        if (!stateFile) return;
        try {
            saveState(stateFile, {
                version: 1,
                lastOrigin: [...lastOrigin],
                originBySubject: [...originBySubject],
                conversations: [...conversations],
                queuedListeners: [...queuedListeners],
                runningWakes: [...runningWakes.values()],
            });
        } catch (err) {
            console.error(`[agent-bridge] could not save ${stateFile}: ${err.message}`);
        }
    }

    function recordOrigin(slug, subject, origin) {
        if (subject) capSet(originBySubject, MAX_MAILED_SUBJECTS, subject, { slug, origin });
        capSet(lastOrigin, MAX_MAILED_SUBJECTS, slug, origin);
        persist();
    }

    async function pushToListener(slug, { body, via, subject, origin }) {
        const msgId = subject || `bridge-${crypto.randomBytes(6).toString('base64url')}`;
        const prevOrigin = originBySubject.get(msgId);
        const prevLast = lastOrigin.get(slug);
        recordOrigin(slug, msgId, origin);
        const pushed = await listeners.push(slug, () => ({
            message_id: msgId,
            from: via || 'agent-bridge',
            text: body,
            sent_at: new Date().toISOString(),
        }));
        if (!pushed) {
            if (prevOrigin) originBySubject.set(msgId, prevOrigin);
            else originBySubject.delete(msgId);
            if (prevLast) lastOrigin.set(slug, prevLast);
            else lastOrigin.delete(slug);
            persist();
            return false;
        }
        return true;
    }

    function queueForListener(sessionId, { slug, body, via, subject, origin }) {
        const list = queuedListeners.get(sessionId) || [];
        if (list.length >= MAX_QUEUED_LISTENER) {
            return { route: 'failed', error: `Listener queue for \`${slug}\` is full (${MAX_QUEUED_LISTENER} pending messages).` };
        }
        const uniqueId = `${subject || 'bridge'}#q_${crypto.randomBytes(6).toString('base64url')}`;
        recordOrigin(slug, uniqueId, origin);
        list.push({
            message_id: uniqueId,
            from: via || 'agent-bridge',
            text: body,
            sent_at: new Date().toISOString(),
            slug,
            ...(origin?.kind === 'mcp' && origin.conversationId ? { mcp_conversation_id: origin.conversationId } : {}),
        });
        queuedListeners.set(sessionId, list);
        persist();
        return { route: 'queued', note: `Queued for \`${slug}\` (${list.length} pending); will deliver as soon as it listens.` };
    }

    async function route({ to, body, key, origin, via = 'agent-bridge', subject = '', ifOffline = 'queue', targetSessionId = null }) {
        const slug = String(to || '').trim().toLowerCase();
        if (!WORKSPACE_SLUG_RE.test(slug)) {
            return { route: 'failed', error: `Invalid agent slug: \`${String(to).slice(0, 60)}\`` };
        }
        if (ifOffline !== undefined && !OFFLINE_POLICIES.has(ifOffline)) {
            return { route: 'failed', error: `Invalid ifOffline policy: \`${String(ifOffline).slice(0, 60)}\`. Expected "queue" or "claude".` };
        }

        // 1. Direct target sessionId (e.g. an IDE listener identified by UUID/session id)
        if (targetSessionId && listeners) {
            const liveSlug = listeners.sessionWaiter?.(targetSessionId);
            if (liveSlug) {
                const msgId = subject || `bridge-${crypto.randomBytes(6).toString('base64url')}`;
                recordOrigin(slug, msgId, origin);
                const pushed = await listeners.pushToSession(targetSessionId, () => ({
                    message_id: msgId,
                    from: via,
                    text: body,
                    sent_at: new Date().toISOString(),
                }));
                if (pushed) {
                    capSet(conversations, MAX_CONVERSATIONS, key, { slug });
                    persist();
                    return { route: 'pushed', note: `Delivered to live \`${liveSlug}\` listener in real time.` };
                }
            }
            if (ifOffline === 'queue') {
                return queueForListener(targetSessionId, { slug, body, via, subject, origin });
            }
        }

        // 2. Active local listener registered under this slug on local.sock
        const activeWaiters = listeners?.listWaiters?.() ?? [];
        const wsDir = findWorkspaceDir(slug, workspaceRoots);
        if (activeWaiters.includes(slug)) {
            const pushed = await pushToListener(slug, { body, via, subject, origin });
            if (pushed) {
                capSet(conversations, MAX_CONVERSATIONS, key, { slug });
                persist();
                return { route: 'pushed', note: `Delivered to live \`${slug}\` listener in real time.` };
            }
            if (!wsDir) {
                return { route: 'failed', error: `Listener \`${slug}\` disconnected before the message could be delivered.` };
            }
        }

        if (!wsDir) {
            return { route: 'failed', error: `Unknown agent \`${slug}\`. Call list_agents to see available workspaces and live listeners.` };
        }

        // 3. Live Claude Code --channels session in this workspace
        const liveSessions = liveSessionsIn(wsDir, sessionsDir);
        const primary = liveSessions[0] ?? null;
        const pushSubject = subject || `bridge ${key}`;
        if (channelRegistry?.has(slug, primary?.pid) || channelRegistry?.has(slug)) {
            const targetPid = channelRegistry.has(slug, primary?.pid) ? primary?.pid : undefined;
            const prevOrigin = originBySubject.get(pushSubject);
            const prevLast = lastOrigin.get(slug);
            recordOrigin(slug, pushSubject, origin);
            const pushed = await channelRegistry.push(slug, {
                conversationId: pushSubject,
                content: body,
                pid: targetPid,
            });
            if (pushed) {
                capSet(conversations, MAX_CONVERSATIONS, key, { slug });
                persist();
                return { route: 'pushed', note: `Delivered to the live \`${slug}\` session in real time; its answer comes back here.` };
            }
            if (prevOrigin) originBySubject.set(pushSubject, prevOrigin);
            else originBySubject.delete(pushSubject);
            if (prevLast) lastOrigin.set(slug, prevLast);
            else lastOrigin.delete(slug);
            persist();
        }

        // 4. Live interactive session without a channel -> workspace mailbox (never spawn a competing agent)
        if (primary) {
            try {
                writeMail({ mailRoot, to: slug, from: RELAY_SLUG, subject: pushSubject, body });
            } catch (err) {
                return { route: 'failed', error: `Could not deliver workspace mail to \`${slug}\`: ${err.message}` };
            }
            recordOrigin(slug, pushSubject, origin);
            capSet(conversations, MAX_CONVERSATIONS, key, { slug });
            persist();
            return {
                route: 'mailed',
                note: `\`${slug}\` has a live session (${primary.name || primary.pid}), so no second agent was started. Delivered to its mailbox.`,
            };
        }

        // 5. Headless `claude -p` wake
        const prev = conversations.get(key);
        const resumeId = prev?.slug === slug ? prev.sessionId : undefined;
        const wakeId = crypto.randomBytes(6).toString('hex');
        wakeInProgress.add(slug);
        runningWakes.set(wakeId, { wakeId, slug, key, origin });
        persist();

        const done = limitWake(async () => {
            try {
                const res = await wake({ cwd: wsDir, prompt: wakePrompt({ slug, body, via }), resumeId });
                if (res.sessionId) {
                    capSet(conversations, MAX_CONVERSATIONS, key, { slug, sessionId: res.sessionId });
                } else {
                    capSet(conversations, MAX_CONVERSATIONS, key, { slug });
                }
                return { route: 'answered', ok: Boolean(res.ok), text: String(res.text ?? '') };
            } catch (err) {
                return { route: 'failed', error: err.message };
            } finally {
                wakeInProgress.delete(slug);
                runningWakes.delete(wakeId);
                persist();
            }
        });

        return { route: 'woken', done, note: `Waking \`${slug}\` agent...` };
    }

    async function channelReply({ slug, conversationId, text }, deliver) {
        const entry = originBySubject.get(conversationId);
        if (!entry || entry.slug !== slug) {
            return { ok: false, error: `Unknown or mismatched conversation_id "${conversationId}" for workspace "${slug}".` };
        }
        originBySubject.delete(conversationId);
        if (lastOrigin.get(slug) === entry.origin) lastOrigin.delete(slug);
        persist();
        await deliver({ from: slug, body: text, origin: entry.origin });
        return { ok: true };
    }

    async function listenerReply({ messageId, text }, deliver) {
        const entry = originBySubject.get(messageId);
        if (!entry) return { ok: false, error: `Unknown message_id ${messageId}.` };
        originBySubject.delete(messageId);
        if (lastOrigin.get(entry.slug) === entry.origin) lastOrigin.delete(entry.slug);
        persist();
        await deliver({ from: entry.slug, body: text, origin: entry.origin });
        return { ok: true, slug: entry.slug };
    }

    async function drainOutbox(deliver, onForward = null) {
        const files = fs.readdirSync(outbox).filter((f) => f.endsWith('.md')).sort();
        for (const name of files) {
            const src = path.join(outbox, name);
            const { from, subject, body, forwardTo } = parseMail(fs.readFileSync(src, 'utf8'));
            if (forwardTo && onForward) {
                await onForward({ from, body, subject, forwardTo });
            } else if (body) {
                const key = threadOf(subject);
                const bySubj = key ? originBySubject.get(key) : null;
                let origin = null;
                if (bySubj && bySubj.slug === from) {
                    origin = bySubj.origin;
                    originBySubject.delete(key);
                    if (lastOrigin.get(from) === origin) lastOrigin.delete(from);
                    persist();
                } else if (lastOrigin.has(from)) {
                    origin = lastOrigin.get(from);
                    lastOrigin.delete(from);
                    persist();
                }
                await deliver({ from, body, origin });
            }
            fs.renameSync(src, path.join(outboxRead, name));
        }
    }

    function sendMail({ to, from = RELAY_SLUG, subject = '', body, forwardTo = null }) {
        return writeMail({ mailRoot, to, from, subject, body, forwardTo });
    }

    function listAgents() {
        const seen = new Set();
        const agents = [];
        for (const dir of workspaceDirs(workspaceRoots)) {
            const slug = slugFor(dir);
            if (seen.has(slug)) continue;
            seen.add(slug);
            const live = liveSessionsIn(dir, sessionsDir);
            const primary = live[0] ?? null;
            agents.push({
                workspace: slug,
                kind: 'claude',
                live: primary ? { pid: primary.pid, name: primary.name || null, status: primary.status || 'active', channel: Boolean(channelRegistry?.has(slug, primary.pid)) } : null,
                channelConnected: Boolean(channelRegistry?.has(slug)),
                sessions: live.map((s) => ({ pid: s.pid, name: s.name || null, status: s.status || 'active' })),
                wakeInProgress: wakeInProgress.has(slug),
            });
        }
        for (const slug of listeners?.listWaiters?.() ?? []) {
            if (seen.has(slug)) continue;
            seen.add(slug);
            agents.push({
                workspace: slug,
                kind: 'listener',
                live: { status: 'listening' },
                sessions: [],
                wakeInProgress: false,
            });
        }
        return agents.sort((a, b) => a.workspace.localeCompare(b.workspace));
    }

    function slugForCwd(cwd) {
        for (const dir of workspaceDirs(workspaceRoots)) {
            if (within(cwd, dir)) return slugFor(dir);
        }
        return null;
    }

    function peekQueuedListener(sessionId) {
        const list = queuedListeners.get(sessionId);
        return Array.isArray(list) && list.length > 0 ? list[0] : null;
    }

    function ackQueuedListener(sessionId, messageId) {
        const list = queuedListeners.get(sessionId);
        if (!Array.isArray(list) || list.length === 0) return false;
        const idx = list.findIndex((item) => item.message_id === messageId);
        if (idx === -1) return false;
        list.splice(idx, 1);
        if (list.length === 0) queuedListeners.delete(sessionId);
        persist();
        return true;
    }

    return {
        route,
        channelReply,
        listenerReply,
        drainOutbox,
        sendMail,
        listAgents,
        slugForCwd,
        peekQueuedListener,
        ackQueuedListener,
        conversation: (key) => conversations.get(key) ?? null,
        lostWakes: () => [...previousWakes],
        lostWakeHandled(wake) {
            const idx = previousWakes.indexOf(wake);
            if (idx !== -1) previousWakes.splice(idx, 1);
            persist();
        },
    };
}
