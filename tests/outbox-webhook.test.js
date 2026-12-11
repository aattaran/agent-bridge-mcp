import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { writeMail } from '../src/dispatch.js';
import {
    CLAUDE_ROUTINE_ANTHROPIC_VERSION,
    CLAUDE_ROUTINE_BETA_HEADER,
    createNotificationOutbox,
    createNotificationWebhook,
    drainNotificationMailbox,
    NOTIFY_MAILBOX_SLUG,
    parseWebhookConfig,
} from '../src/outbox.js';

function tmpDir() {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'ab-outbox-'));
}

test('outbox persists monotonic notifications, preserves unread at cap, and clamps ack', () => {
    const dir = tmpDir();
    try {
        const stateFile = path.join(dir, 'outbox.json');
        const outbox = createNotificationOutbox({ stateFile, maxItems: 3 });
        const a = outbox.push({ from: 'repo-a', subject: 'done', body: 'first' });
        const b = outbox.push({ from: 'repo-b', body: 'second' });
        const c = outbox.push({ from: 'repo-c', body: 'third' });
        assert.deepEqual([a.id, b.id, c.id], [1, 2, 3]);
        assert.equal(outbox.unreadCount(), 3);

        // Full of unread items -> refuses loudly instead of dropping unread
        assert.throws(() => outbox.push({ from: 'repo-d', body: 'fourth' }), /full/i);

        // Ack clamps to latest id so future notifications are never swallowed
        const acked = outbox.ack(999);
        assert.deepEqual(acked, { ackedId: 3, unreadCount: 0 });

        const d = outbox.push({ from: 'repo-d', body: 'fourth' });
        assert.equal(d.id, 4);
        assert.equal(outbox.unreadCount(), 1);

        // Reloads from owner-only 0600 stateFile
        if (process.platform !== 'win32') {
            assert.equal(fs.statSync(stateFile).mode & 0o777, 0o600);
        }
        const reloaded = createNotificationOutbox({ stateFile, maxItems: 3 });
        assert.equal(reloaded.unreadCount(), 1);
        assert.equal(reloaded.list().notifications[0].body, 'fourth');
    } finally {
        fs.rmSync(dir, { recursive: true, force: true });
    }
});

test('drainNotificationMailbox drains sorted markdown files into outbox and moves to read/', () => {
    const dir = tmpDir();
    try {
        const outbox = createNotificationOutbox();
        writeMail({ mailRoot: dir, to: NOTIFY_MAILBOX_SLUG, from: 'worker-1', subject: 'build', body: 'tests green' });
        const drained = drainNotificationMailbox({ mailRoot: dir, outbox });
        assert.equal(drained, 1);
        assert.equal(outbox.unreadCount(), 1);
        assert.equal(outbox.list().notifications[0].from, 'worker-1');
        assert.equal(fs.readdirSync(path.join(dir, NOTIFY_MAILBOX_SLUG, 'read')).length, 1);
    } finally {
        fs.rmSync(dir, { recursive: true, force: true });
    }
});

test('parseWebhookConfig supports claude-routine and generic presets and fails closed without leaking tokens', () => {
    assert.equal(parseWebhookConfig({}), null);

    const routineUrl = 'https://api.anthropic.com/v1/claude_code/routines/trig_abc123/fire';
    const r = parseWebhookConfig({
        AGENT_BRIDGE_WEBHOOK_URL: routineUrl,
        AGENT_BRIDGE_WEBHOOK_TOKEN: 'secret-token-xyz',
    });
    assert.deepEqual(r, { preset: 'claude-routine', url: routineUrl, token: 'secret-token-xyz' });

    const g = parseWebhookConfig({
        AGENT_BRIDGE_WEBHOOK_URL: 'https://hooks.example.com/notify',
        AGENT_BRIDGE_WEBHOOK_TOKEN: 'tok-123',
    });
    assert.deepEqual(g, { preset: 'generic', url: 'https://hooks.example.com/notify', token: 'tok-123' });

    // Missing token for claude-routine fails closed
    assert.throws(() => parseWebhookConfig({ AGENT_BRIDGE_WEBHOOK_URL: routineUrl }), /AGENT_BRIDGE_WEBHOOK_TOKEN/);

    // Whitespace token never echoed in error message
    assert.throws(
        () => parseWebhookConfig({ AGENT_BRIDGE_WEBHOOK_URL: routineUrl, AGENT_BRIDGE_WEBHOOK_TOKEN: 'bad secret token' }),
        (err) => !err.message.includes('bad secret token'),
    );

    // Non-HTTPS non-loopback generic URL refused
    assert.throws(() => parseWebhookConfig({ AGENT_BRIDGE_WEBHOOK_URL: 'http://evil.example.com/hook' }), /https:\/\//);
});

test('claude-routine webhook coalesces bursts, sends exact Anthropic headers, retries 429/5xx/network, and isolates audit throws', async () => {
    const routineUrl = 'https://api.anthropic.com/v1/claude_code/routines/trig_test99/fire';
    const calls = [];
    const sleeps = [];
    let attempt = 0;

    const webhook = createNotificationWebhook({
        preset: 'claude-routine',
        url: routineUrl,
        token: 'sk-ant-test-secret',
        coalesceMs: 15,
        retryBaseMs: 10,
        maxRetryAfterMs: 500,
        audit: () => { throw new Error('disk full'); },
        sleep: async (ms) => { sleeps.push(ms); },
        fetchImpl: async (url, init) => {
            attempt += 1;
            calls.push({ url, headers: init.headers, body: JSON.parse(init.body) });
            if (attempt === 1) {
                return { ok: false, status: 429, headers: new Headers({ 'retry-after': '120' }), text: async () => '' };
            }
            if (attempt === 2) {
                throw new Error('ECONNRESET');
            }
            return {
                ok: true,
                status: 200,
                headers: new Headers(),
                text: async () => JSON.stringify({ claude_code_session_id: 'cse_test123' }),
            };
        },
    });

    // Synchronous validation rejects malformed entry immediately
    assert.throws(() => webhook.enqueue(null), /valid notification entry/);

    webhook.enqueue({ id: 1, from: 'repo-a', subject: 'ci', body: 'first msg' });
    webhook.enqueue({ id: 2, from: 'repo-b', subject: '', body: 'second msg' });

    await new Promise((r) => setTimeout(r, 80));

    // Coalesced into 1 logical batch, retried twice (429 + network error) -> succeeded on attempt 3, NOT retried on audit throw
    assert.equal(calls.length, 3);
    assert.equal(calls[0].url, routineUrl);
    assert.equal(calls[0].headers.Authorization, 'Bearer sk-ant-test-secret');
    assert.equal(calls[0].headers['anthropic-beta'], CLAUDE_ROUTINE_BETA_HEADER);
    assert.equal(calls[0].headers['anthropic-version'], CLAUDE_ROUTINE_ANTHROPIC_VERSION);
    assert.match(calls[0].body.text, /\[#1\] repo-a \(ci\): first msg/);
    assert.match(calls[0].body.text, /\[#2\] repo-b: second msg/);
    assert.equal(sleeps[0], 500); // Retry-After: 120s capped to maxRetryAfterMs (500ms)
});

test('generic webhook fails fast on 401 without retries and posts structured JSON payload', async () => {
    const calls = [];
    const audits = [];
    const webhook = createNotificationWebhook({
        preset: 'generic',
        url: 'http://127.0.0.1:9999/hook',
        token: 'generic-secret',
        coalesceMs: 10,
        audit: (e) => audits.push(e),
        fetchImpl: async (url, init) => {
            calls.push({ url, headers: init.headers, body: JSON.parse(init.body) });
            return { ok: false, status: 401, headers: new Headers(), text: async () => 'unauthorized' };
        },
    });

    webhook.enqueue({ id: 7, from: 'builder', subject: 'alert', body: 'check logs' });
    await new Promise((r) => setTimeout(r, 50));

    assert.equal(calls.length, 1);
    assert.equal(calls[0].headers['anthropic-beta'], undefined);
    assert.equal(calls[0].body.event, 'agent_bridge_notification');
    assert.deepEqual(calls[0].body.ids, [7]);
    assert.equal(audits[0].event, 'webhook_failed');
    assert.equal(audits[0].status, 401);
});
