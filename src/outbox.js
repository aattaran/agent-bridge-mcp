// Durable notification outbox + real-time push webhooks (Claude Code Routine `/fire` or generic JSON webhooks).
// Always keeps `outbox.json` as the durable zero-loss fallback so no notification is ever dropped on webhook failure.

import fs from 'node:fs';
import path from 'node:path';
import { parseMail } from './dispatch.js';
import { loadState, saveState } from './state-file.js';

export const NOTIFY_MAILBOX_SLUG = 'notifications';
export const CLAUDE_ROUTINE_BETA_HEADER = 'experimental-cc-routine-2026-04-01';
export const CLAUDE_ROUTINE_ANTHROPIC_VERSION = '2023-06-01';
export const CLAUDE_ROUTINE_URL_RE = /^https:\/\/api\.anthropic\.com\/v1\/claude_code\/routines\/[A-Za-z0-9_-]+\/fire$/;
export const WEBHOOK_PRESETS = new Set(['claude-routine', 'generic']);

const MAX_NOTIFICATION_CHARS = 20_000;
const MAX_WEBHOOK_TEXT_CHARS = 18_000;
const MAX_PENDING_WEBHOOK = 200;
const DEFAULT_COALESCE_MS = 2_000;
const DEFAULT_TIMEOUT_MS = 10_000;
const DEFAULT_MAX_ATTEMPTS = 3;
const DEFAULT_RETRY_BASE_MS = 1_000;
const DEFAULT_MAX_RETRY_AFTER_MS = 60_000;

function clipBody(body) {
    return body.length > MAX_NOTIFICATION_CHARS ? `${body.slice(0, MAX_NOTIFICATION_CHARS)}\n…(truncated)` : body;
}

export function createNotificationOutbox({ stateFile = null, maxItems = 200, now = Date.now } = {}) {
    const saved = stateFile ? loadState(stateFile) : null;
    let items = Array.isArray(saved?.items) ? saved.items.slice(-maxItems) : [];
    let ackedId = Number.isInteger(saved?.ackedId) && saved.ackedId >= 0 ? saved.ackedId : 0;
    const maxItemId = items.reduce((m, it) => (Number.isInteger(it?.id) && it.id > m ? it.id : m), 0);
    const savedNext = Number.isInteger(saved?.nextId) && saved.nextId >= 1 ? saved.nextId : 1;
    let nextId = Math.max(savedNext, ackedId + 1, maxItemId + 1);
    const pushListeners = new Set();

    function onPush(fn) {
        pushListeners.add(fn);
        return () => pushListeners.delete(fn);
    }

    function unreadCount() {
        return items.filter((item) => item.id > ackedId).length;
    }

    function push({ from, subject = '', body }) {
        if (typeof body !== 'string' || !body.trim()) {
            throw new Error('notification body must be a non-empty string');
        }
        let retained = items;
        if (retained.length >= maxItems) {
            const needToDrop = retained.length - maxItems + 1;
            let dropped = 0;
            retained = retained.filter((item) => {
                if (dropped < needToDrop && item.id <= ackedId) {
                    dropped += 1;
                    return false;
                }
                return true;
            });
            if (retained.length >= maxItems) {
                throw new Error(`Notification outbox is full (${maxItems} unread notifications); acknowledge existing notifications before adding more.`);
            }
        }
        const entry = {
            id: nextId,
            from: String(from || 'unknown'),
            subject: String(subject || ''),
            body: clipBody(body),
            at: new Date(now()).toISOString(),
        };
        const nextItems = [...retained, entry];
        if (stateFile) saveState(stateFile, { version: 1, nextId: nextId + 1, ackedId, items: nextItems });
        nextId += 1;
        items = nextItems;
        for (const fn of [...pushListeners]) fn(entry);
        return entry;
    }

    function list({ after = 0, limit = 50, includeAcked = false } = {}) {
        const floor = includeAcked ? after : Math.max(after, ackedId);
        const safeLimit = Number.isInteger(limit) && limit > 0 ? limit : 0;
        const notifications = safeLimit === 0 ? [] : items.filter((item) => item.id > floor).slice(0, safeLimit);
        const latestId = items.at(-1)?.id ?? ackedId;
        return { notifications, unreadCount: unreadCount(), ackedId, latestId };
    }

    function ack(upToId) {
        if (!Number.isInteger(upToId) || upToId < 0) {
            throw new Error('upToId must be a non-negative integer');
        }
        const clamped = Math.min(upToId, nextId - 1);
        const nextAcked = Math.max(ackedId, clamped);
        if (nextAcked !== ackedId) {
            if (stateFile) saveState(stateFile, { version: 1, nextId, ackedId: nextAcked, items });
            ackedId = nextAcked;
        }
        return { ackedId, unreadCount: unreadCount() };
    }

    return { push, unreadCount, list, ack, onPush };
}

export function ensureNotificationMailbox(mailRoot, slug = NOTIFY_MAILBOX_SLUG) {
    const dir = path.join(mailRoot, slug);
    const readDir = path.join(dir, 'read');
    fs.mkdirSync(readDir, { recursive: true, mode: 0o700 });
    return { dir, readDir };
}

export function drainNotificationMailbox({ mailRoot, outbox, slug = NOTIFY_MAILBOX_SLUG }) {
    const { dir, readDir } = ensureNotificationMailbox(mailRoot, slug);
    const files = fs.readdirSync(dir).filter((f) => f.endsWith('.md')).sort();
    let drained = 0;
    for (const name of files) {
        const src = path.join(dir, name);
        const { from, subject, body } = parseMail(fs.readFileSync(src, 'utf8'));
        if (body) {
            outbox.push({ from, subject, body });
            drained += 1;
        }
        fs.renameSync(src, path.join(readDir, name));
    }
    return drained;
}

function isAllowedGenericUrl(raw) {
    let parsed;
    try {
        parsed = new URL(raw);
    } catch {
        return false;
    }
    if (parsed.protocol === 'https:') return true;
    if (parsed.protocol === 'http:' && (parsed.hostname === '127.0.0.1' || parsed.hostname === 'localhost' || parsed.hostname === '::1')) {
        return true;
    }
    return false;
}

// Validates webhook config at startup; fails closed on typos or half-configured credentials. Never leaks token in errors.
export function parseWebhookConfig(cfg = {}) {
    const url = typeof cfg.AGENT_BRIDGE_WEBHOOK_URL === 'string' ? cfg.AGENT_BRIDGE_WEBHOOK_URL.trim() : '';
    const token = typeof cfg.AGENT_BRIDGE_WEBHOOK_TOKEN === 'string' ? cfg.AGENT_BRIDGE_WEBHOOK_TOKEN.trim() : '';
    const rawPreset = typeof cfg.AGENT_BRIDGE_WEBHOOK_PRESET === 'string' ? cfg.AGENT_BRIDGE_WEBHOOK_PRESET.trim().toLowerCase() : '';

    if (!url && !token) return null;
    if (!url) {
        throw new Error('AGENT_BRIDGE_WEBHOOK_URL is required when AGENT_BRIDGE_WEBHOOK_TOKEN is set.');
    }

    const preset = rawPreset || (CLAUDE_ROUTINE_URL_RE.test(url) ? 'claude-routine' : 'generic');
    if (!WEBHOOK_PRESETS.has(preset)) {
        throw new Error(`AGENT_BRIDGE_WEBHOOK_PRESET must be "claude-routine" or "generic", got ${JSON.stringify(rawPreset)}.`);
    }
    if (preset === 'claude-routine') {
        if (!token) {
            throw new Error('AGENT_BRIDGE_WEBHOOK_TOKEN is required when AGENT_BRIDGE_WEBHOOK_PRESET is "claude-routine".');
        }
        if (!CLAUDE_ROUTINE_URL_RE.test(url)) {
            throw new Error('AGENT_BRIDGE_WEBHOOK_URL must match https://api.anthropic.com/v1/claude_code/routines/<trigger_id>/fire for preset "claude-routine".');
        }
    } else if (!isAllowedGenericUrl(url)) {
        throw new Error('AGENT_BRIDGE_WEBHOOK_URL must be an https:// URL (or http://localhost / http://127.0.0.1 for local testing).');
    }
    if (token && /\s/.test(token)) {
        throw new Error('AGENT_BRIDGE_WEBHOOK_TOKEN must not contain whitespace.');
    }
    return { preset, url, token: token || null };
}

function parseRetryAfterMs(headerVal, maxMs) {
    if (!headerVal) return null;
    const trimmed = String(headerVal).trim();
    if (/^\d+$/.test(trimmed)) return Math.max(0, Math.min(Number(trimmed) * 1000, maxMs));
    const parsedDate = Date.parse(trimmed);
    if (Number.isFinite(parsedDate)) return Math.max(0, Math.min(parsedDate - Date.now(), maxMs));
    return null;
}

function formatWebhookBatch(batch, droppedCount = 0) {
    const parts = [];
    if (droppedCount > 0) {
        parts.push(`[note: ${droppedCount} earlier notification(s) omitted from this burst; call get_notifications to read all unread items]`);
    }
    for (const item of batch) {
        const header = item.subject ? `[#${item.id}] ${item.from} (${item.subject})` : `[#${item.id}] ${item.from}`;
        parts.push(`${header}: ${item.body}`);
    }
    const raw = parts.join('\n\n');
    if (raw.length <= MAX_WEBHOOK_TEXT_CHARS) return raw;
    return `${raw.slice(0, MAX_WEBHOOK_TEXT_CHARS)}\n…(truncated; call get_notifications to read full body)`;
}

export function createNotificationWebhook({
    preset,
    url,
    token = null,
    audit = () => {},
    coalesceMs = DEFAULT_COALESCE_MS,
    timeoutMs = DEFAULT_TIMEOUT_MS,
    maxAttempts = DEFAULT_MAX_ATTEMPTS,
    retryBaseMs = DEFAULT_RETRY_BASE_MS,
    maxRetryAfterMs = DEFAULT_MAX_RETRY_AFTER_MS,
    fetchImpl = fetch,
    sleep = (ms) => new Promise((r) => { const t = setTimeout(r, ms); t.unref?.(); }),
} = {}) {
    const validated = parseWebhookConfig({
        AGENT_BRIDGE_WEBHOOK_PRESET: preset,
        AGENT_BRIDGE_WEBHOOK_URL: url,
        AGENT_BRIDGE_WEBHOOK_TOKEN: token || '',
    });
    if (!validated) throw new Error('createNotificationWebhook requires a valid webhook url.');

    const pending = [];
    let droppedCount = 0;
    let timer = null;
    let inFlight = null;

    function safeAudit(event) {
        try {
            audit(event);
        } catch (err) {
            console.error(`[agent-bridge] webhook: audit write failed: ${err.message}`);
        }
    }

    function buildRequest(batch, batchDropped) {
        const text = formatWebhookBatch(batch, batchDropped);
        const headers = { 'Content-Type': 'application/json' };
        if (validated.token) headers.Authorization = `Bearer ${validated.token}`;
        if (validated.preset === 'claude-routine') {
            headers['anthropic-beta'] = CLAUDE_ROUTINE_BETA_HEADER;
            headers['anthropic-version'] = CLAUDE_ROUTINE_ANTHROPIC_VERSION;
            return { headers, body: JSON.stringify({ text }) };
        }
        return {
            headers,
            body: JSON.stringify({
                event: 'agent_bridge_notification',
                ids: batch.map((i) => i.id),
                text,
                notifications: batch,
                ...(batchDropped > 0 ? { omitted: batchDropped } : {}),
            }),
        };
    }

    async function postBatch(batch, batchDropped) {
        const ids = batch.map((item) => item.id);
        const { headers, body } = buildRequest(batch, batchDropped);
        const totalAttempts = Math.max(1, maxAttempts);

        for (let attempt = 1; attempt <= totalAttempts; attempt += 1) {
            let res;
            try {
                res = await fetchImpl(validated.url, {
                    method: 'POST',
                    headers,
                    body,
                    signal: AbortSignal.timeout(timeoutMs),
                });
            } catch (err) {
                if (attempt === totalAttempts) {
                    console.error(`[agent-bridge] webhook: request error for ids=[${ids.join(',')}] after ${attempt} attempts: ${err.message} (notifications remain in outbox.json)`);
                    safeAudit({ event: 'webhook_failed', preset: validated.preset, ids, error: err.message, attempts: attempt });
                    return { ok: false, error: err.message, attempts: attempt, ids };
                }
                const delayMs = Math.min(retryBaseMs * (2 ** (attempt - 1)), maxRetryAfterMs);
                await sleep(delayMs);
                continue;
            }
            if (res.ok) {
                let sessionId = null;
                try {
                    const rawBody = await res.text();
                    if (rawBody) sessionId = JSON.parse(rawBody)?.claude_code_session_id ?? null;
                } catch (err) {
                    console.error(`[agent-bridge] webhook: could not parse 2xx body for ids=[${ids.join(',')}]: ${err.message}`);
                }
                safeAudit({ event: 'webhook_sent', preset: validated.preset, ids, status: res.status, attempts: attempt, ...(sessionId ? { sessionId } : {}) });
                console.log(`[agent-bridge] webhook(${validated.preset}): fired ids=[${ids.join(',')}] status=${res.status}${sessionId ? ` session=${sessionId}` : ''}`);
                return { ok: true, status: res.status, attempts: attempt, sessionId, ids };
            }
            const retryable = res.status === 429 || res.status >= 500;
            if (!retryable || attempt === totalAttempts) {
                console.error(`[agent-bridge] webhook: failed ids=[${ids.join(',')}] status=${res.status} attempt=${attempt}/${totalAttempts} (notifications remain in outbox.json)`);
                safeAudit({ event: 'webhook_failed', preset: validated.preset, ids, status: res.status, attempts: attempt });
                return { ok: false, status: res.status, attempts: attempt, ids };
            }
            const retryAfter = parseRetryAfterMs(res.headers?.get?.('retry-after'), maxRetryAfterMs);
            const delayMs = retryAfter ?? Math.min(retryBaseMs * (2 ** (attempt - 1)), maxRetryAfterMs);
            await sleep(delayMs);
        }
    }

    function scheduleFlush() {
        if (timer || inFlight || pending.length === 0) return;
        timer = setTimeout(() => {
            timer = null;
            const batch = pending.splice(0, pending.length);
            const batchDropped = droppedCount;
            droppedCount = 0;
            inFlight = postBatch(batch, batchDropped)
                .finally(() => {
                    inFlight = null;
                    if (pending.length > 0) scheduleFlush();
                });
        }, coalesceMs);
        timer.unref?.();
    }

    function enqueue(entry) {
        if (!entry || typeof entry !== 'object' || !Number.isInteger(entry.id) || typeof entry.body !== 'string') {
            throw new Error('webhook enqueue requires a valid notification entry with integer id and string body');
        }
        if (pending.length >= MAX_PENDING_WEBHOOK) {
            pending.shift();
            droppedCount += 1;
            console.error(`[agent-bridge] webhook: pending burst reached ${MAX_PENDING_WEBHOOK}; coalescing oldest item (remains durable in outbox.json)`);
        }
        pending.push(entry);
        scheduleFlush();
        return true;
    }

    return { preset: validated.preset, enqueue };
}
