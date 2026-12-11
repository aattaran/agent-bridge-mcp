import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { startDaemon } from '../src/daemon.js';
import { writeMail } from '../src/dispatch.js';
import { waitForEvent } from '../src/listen.js';
import { callLocalBridge } from '../src/local-mcp.js';
import { NOTIFY_MAILBOX_SLUG } from '../src/outbox.js';
import { localSocketPath, localTokenPath } from '../src/paths.js';

const CLI = path.join(path.dirname(fileURLToPath(import.meta.url)), '../src/cli.js');

function tmpDir() {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'ab-cli-'));
}

test('CLI --help, --version, set-passphrase, add-host/remove-host, and notify work cleanly', () => {
    const dir = tmpDir();
    const stateDir = path.join(dir, 'state');
    const mailDir = path.join(dir, 'mail');
    try {
        const help = execFileSync(process.execPath, [CLI, '--help'], { encoding: 'utf8' });
        assert.match(help, /agent-bridge-mcp/);
        assert.match(help, /notify/);

        const version = execFileSync(process.execPath, [CLI, '--version'], { encoding: 'utf8' }).trim();
        assert.match(version, /^\d+\.\d+\.\d+$/);

        execFileSync(process.execPath, [CLI, 'set-passphrase', '--state-dir', stateDir, '--passphrase', 'super-secret-pass'], { encoding: 'utf8' });
        assert.ok(fs.existsSync(path.join(stateDir, 'passphrase')));

        const addOut = execFileSync(process.execPath, [CLI, 'add-host', 'laptop', '--state-dir', stateDir], { encoding: 'utf8' });
        assert.match(addOut, /Satellite host "laptop" added/);

        const remOut = execFileSync(process.execPath, [CLI, 'remove-host', 'laptop', '--state-dir', stateDir], { encoding: 'utf8' });
        assert.match(remOut, /Removed host "laptop"/);

        const notifyOut = execFileSync(process.execPath, [CLI, 'notify', '--mail-dir', mailDir, '--from', 'builder', '--subject', 'ci', 'all tests green'], { encoding: 'utf8' });
        assert.match(notifyOut, /Queued notification:/);
        const queued = fs.readdirSync(path.join(mailDir, NOTIFY_MAILBOX_SLUG)).filter((f) => f.endsWith('.md'));
        assert.equal(queued.length, 1);
    } finally {
        fs.rmSync(dir, { recursive: true, force: true });
    }
});

test('waitForEvent wakes immediately on real-time bridge push and on unread mailbox arrival', async () => {
    const dir = tmpDir();
    const stateDir = path.join(dir, 'state');
    const mailDir = path.join(dir, 'mail');
    const daemon = await startDaemon({
        stateDir,
        mailDir,
        sessionsDir: path.join(dir, 'sessions'),
        workspaceRoots: [],
        pollIntervalMs: 5000,
    });
    const sock = localSocketPath(stateDir);
    const tok = localTokenPath(sock, stateDir);

    try {
        // 1. Live push wakeup
        const waitPromise = waitForEvent({
            agent: 'custom-worker',
            sessionId: 'sess-custom-01',
            mailDirs: [path.join(mailDir, 'custom-worker')],
            socketPath: sock,
            tokenPath: tok,
            mailPollMs: 100,
        });
        await new Promise((r) => setTimeout(r, 40));
        await callLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            method: 'tools/call',
            params: { name: 'send_to_agent', arguments: { workspace: 'custom-worker', message: 'WAKE-NOW' } },
        });
        const ev = await waitPromise;
        assert.equal(ev.event, 'bridge_message');
        assert.equal(ev.message.text, 'WAKE-NOW');

        // 2. Mailbox arrival cancels subscribe in-band and returns mailbox event
        const mailWait = waitForEvent({
            agent: 'custom-worker',
            sessionId: 'sess-custom-01',
            mailDirs: [path.join(mailDir, 'custom-worker')],
            socketPath: sock,
            tokenPath: tok,
            mailPollMs: 60,
        });
        await new Promise((r) => setTimeout(r, 40));
        writeMail({ mailRoot: mailDir, to: 'custom-worker', from: 'other', body: 'MAIL-WAKE' });
        const mailEv = await mailWait;
        assert.equal(mailEv.event, 'mailbox');
        assert.equal(mailEv.files.length, 1);
        assert.match(mailEv.files[0].content, /MAIL-WAKE/);
    } finally {
        await daemon.close();
        fs.rmSync(dir, { recursive: true, force: true });
    }
});
