import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { launchedAsChannel, tokenizeWinCmdLine } from '../src/channel.js';
import { childEnv, createDispatcher, parseMail, writeMail } from '../src/dispatch.js';
import { createHostHub } from '../src/host-hub.js';
import { createHostStore } from '../src/hosts.js';
import { createSatellite, isElevated, refuseElevated } from '../src/satellite.js';
import { parseSlackCommand, toSlack } from '../src/slack.js';

function tmpDir() {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'ab-sat-'));
}

test('childEnv strips all API keys, Slack tokens, and bridge secrets', () => {
    const clean = childEnv({
        PATH: '/usr/bin',
        HOME: '/home/tester',
        ANTHROPIC_API_KEY: 'sk-ant-nope',
        OPENAI_API_KEY: 'sk-openai-nope',
        GEMINI_API_KEY: 'AIza-nope',
        GOOGLE_APPLICATION_CREDENTIALS: '/tmp/gcp.json',
        SLACK_BOT_TOKEN: 'xoxb-nope',
        AGENT_BRIDGE_WEBHOOK_TOKEN: 'secret-nope',
        CLAUDE_CODE_ENTRYPOINT: 'cli',
        KEEP_ME: 'yes',
    });
    assert.equal(clean.KEEP_ME, 'yes');
    assert.equal(clean.ANTHROPIC_API_KEY, undefined);
    assert.equal(clean.OPENAI_API_KEY, undefined);
    assert.equal(clean.GEMINI_API_KEY, undefined);
    assert.equal(clean.GOOGLE_APPLICATION_CREDENTIALS, undefined);
    assert.equal(clean.SLACK_BOT_TOKEN, undefined);
    assert.equal(clean.AGENT_BRIDGE_WEBHOOK_TOKEN, undefined);
    assert.equal(clean.CLAUDE_CODE_ENTRYPOINT, undefined);
});

test('writeMail and parseMail round-trip cleanly with forward-to headers', () => {
    const dir = tmpDir();
    try {
        const file = writeMail({
            mailRoot: dir,
            to: 'my-app',
            from: 'ci-bot',
            subject: 'deploy ready',
            forwardTo: 'my-app@laptop',
            body: 'Line 1\nLine 2',
        });
        const parsed = parseMail(fs.readFileSync(file, 'utf8'));
        assert.equal(parsed.from, 'ci-bot');
        assert.equal(parsed.subject, 'deploy ready');
        assert.equal(parsed.forwardTo, 'my-app@laptop');
        assert.equal(parsed.body, 'Line 1\nLine 2');
    } finally {
        fs.rmSync(dir, { recursive: true, force: true });
    }
});

test('createHostStore hashes tokens and refuses hub name collisions', () => {
    const dir = tmpDir();
    try {
        const file = path.join(dir, 'hosts.json');
        const store = createHostStore({ file, hubHost: 'pc' });
        assert.throws(() => store.addHost('pc'), /hub's own name/);
        const token = store.addHost('laptop');
        assert.equal(store.verify(token), 'laptop');
        assert.equal(store.verify('wrong-token'), null);
        // Raw token never written to hosts.json
        assert.ok(!fs.readFileSync(file, 'utf8').includes(token));
        assert.equal(store.removeHost('laptop'), true);
        assert.equal(store.verify(token), null);
    } finally {
        fs.rmSync(dir, { recursive: true, force: true });
    }
});

test('hostHub + satellite execute a remote workspace wake end-to-end', async () => {
    const dir = tmpDir();
    try {
        const wsRoot = path.join(dir, 'laptop-workspaces');
        fs.mkdirSync(path.join(wsRoot, 'web-app'), { recursive: true });
        const local = createDispatcher({ mailRoot: path.join(dir, 'hub-mail'), workspaceRoots: [] });
        const delivered = [];
        const hub = createHostHub({
            local,
            deliver: async (msg) => delivered.push(msg),
            isHost: (h) => h === 'laptop',
            stateFile: path.join(dir, 'hub.json'),
        });

        const satDispatcher = createDispatcher({
            mailRoot: path.join(dir, 'sat-mail'),
            workspaceRoots: [wsRoot],
            wake: async ({ prompt }) => ({ ok: true, text: `SAT-OK: ${prompt.includes('check build')}`, sessionId: 's1' }),
        });

        const sat = createSatellite({
            hubUrl: 'https://hub.example.com',
            token: 'tok',
            dispatcher: satDispatcher,
            stateFile: path.join(dir, 'sat.json'),
            waitSeconds: 0,
            fetchImpl: async (_url, init) => {
                const payload = JSON.parse(init.body);
                const resp = await hub.sync('laptop', payload, 0);
                return { ok: true, status: 200, json: async () => resp };
            },
        });

        // Initial sync advertises web-app@laptop
        await sat.syncOnce();
        assert.ok(hub.listAgents().some((a) => a.workspace === 'web-app@laptop'));

        // Route message to web-app@laptop
        const routed = await hub.route({
            to: 'web-app@laptop',
            body: 'check build',
            key: 'mcp:c_1',
            origin: { kind: 'mcp', conversationId: 'c_1' },
            via: 'test',
            subject: 'mcp c_1',
        });
        assert.equal(routed.route, 'woken');

        // Satellite picks up job, executes wake, and next sync reports result
        await sat.syncOnce();
        await new Promise((r) => setTimeout(r, 30));
        await sat.syncOnce();

        const outcome = await routed.done;
        assert.equal(outcome.route, 'answered');
        assert.equal(outcome.ok, true);
        assert.equal(outcome.text, 'SAT-OK: true');
    } finally {
        fs.rmSync(dir, { recursive: true, force: true });
    }
});

test('channel argv detection, Windows elevation check, and Slack sanitization work cleanly', () => {
    assert.equal(launchedAsChannel(['claude', '--channels', 'server:agent-bridge']), true);
    assert.equal(launchedAsChannel(['claude', '--dangerously-load-development-channels=server:agent-bridge']), true);
    assert.equal(launchedAsChannel(['claude', '--channels', 'plugin:agent-bridge-channel@my-mkt', '--dangerously-load-development-channels', 'server:agent-bridge']), false);
    assert.deepEqual(tokenizeWinCmdLine('"C:\\Program Files\\claude.exe" --channels server:agent-bridge'), ['C:\\Program Files\\claude.exe', '--channels', 'server:agent-bridge']);

    assert.equal(isElevated('Mandatory Label\\Medium Mandatory Level  Label  S-1-16-8192'), false);
    assert.equal(isElevated('Mandatory Label\\High Mandatory Level    Label  S-1-16-12288'), true);
    assert.throws(
        () => refuseElevated({ platform: 'win32', systemRoot: process.env.SystemRoot || 'C:\\Windows', whoami: () => 'S-1-16-12288' }),
        /Refusing to run elevated/,
    );

    assert.deepEqual(parseSlackCommand('my-app@laptop: run tests'), { to: 'my-app@laptop', body: 'run tests' });
    assert.equal(toSlack('**bold** <!channel>'), '*bold* &lt;!channel>');
});
