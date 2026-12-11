import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { startDaemon } from '../src/daemon.js';
import { callLocalBridge, subscribeLocalBridge } from '../src/local-mcp.js';
import { localSocketPath, localTokenPath } from '../src/paths.js';
import { runSmoke } from '../src/smoke.js';

function tmpDir() {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'ab-mesh-'));
}

test('full local daemon E2E: tools/list annotations, subscribe push, reply_to_message, idempotency, wait_events, and smoke', async () => {
    const dir = tmpDir();
    const stateDir = path.join(dir, 'state');
    const mailDir = path.join(dir, 'mail');
    const wsRoot = path.join(dir, 'workspaces');
    fs.mkdirSync(path.join(wsRoot, 'demo-app'), { recursive: true });

    const daemon = await startDaemon({
        stateDir,
        mailDir,
        sessionsDir: path.join(dir, 'sessions'),
        workspaceRoots: [wsRoot],
        pollIntervalMs: 5000,
    });

    const sock = localSocketPath(stateDir);
    const tok = localTokenPath(sock, stateDir);

    try {
        // 1. tools/list returns all 9 annotated tools
        const listRes = await callLocalBridge({ socketPath: sock, tokenPath: tok, method: 'tools/list' });
        const names = listRes.tools.map((t) => t.name).sort();
        assert.deepEqual(names, [
            'ack_notifications',
            'get_notifications',
            'get_reply',
            'list_agents',
            'list_conversations',
            'reply_to_message',
            'send_to_agent',
            'wait_events',
            'wait_for_message',
        ]);
        for (const t of listRes.tools) {
            assert.equal(typeof t.annotations?.readOnlyHint, 'boolean', `missing annotations on ${t.name}`);
        }

        // 2. Subscribe a live local listener ("ide-worker")
        let subscribed = false;
        const sub = subscribeLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            agent: 'ide-worker',
            sessionId: 'sess-worker-01',
            onSubscribed: () => { subscribed = true; },
        });
        await new Promise((r) => setTimeout(r, 40));
        assert.equal(subscribed, true);

        // 3. list_agents shows both workspace demo-app and live listener ide-worker
        const agentsCall = await callLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            method: 'tools/call',
            params: { name: 'list_agents', arguments: {} },
        });
        const agentsData = JSON.parse(agentsCall.content[0].text);
        assert.ok(agentsData.agents.some((a) => a.workspace === 'demo-app' && a.kind === 'claude'));
        assert.ok(agentsData.agents.some((a) => a.workspace === 'ide-worker' && a.kind === 'listener'));

        // 4. send_to_agent with idempotency_key pushes to ide-worker in real time
        const sendCall = await callLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            method: 'tools/call',
            params: {
                name: 'send_to_agent',
                arguments: {
                    workspace: 'ide-worker',
                    message: 'PING-MESH',
                    idempotency_key: 'idem-001',
                    reply_to_session_id: 'sess-caller-99',
                },
            },
        });
        const sent = JSON.parse(sendCall.content[0].text);
        assert.equal(sent.status, 'working');

        // Retrying with same idempotency_key deduplicates without double-sending
        const dupCall = await callLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            method: 'tools/call',
            params: {
                name: 'send_to_agent',
                arguments: { workspace: 'ide-worker', message: 'PING-MESH', idempotency_key: 'idem-001' },
            },
        });
        const dup = JSON.parse(dupCall.content[0].text);
        assert.equal(dup.deduplicated, true);
        assert.equal(dup.conversation_id, sent.conversation_id);

        // Listener received the push in real time
        const pushedMsg = await sub.promise;
        assert.equal(pushedMsg.status, 'message');
        assert.equal(pushedMsg.text, 'PING-MESH');

        // 5. Start wait_events before reply arrives; reply wakes wait_events immediately
        const waitPromise = callLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            method: 'tools/call',
            params: {
                name: 'wait_events',
                arguments: {
                    conversations: [{ conversation_id: sent.conversation_id, after: 0 }],
                    after_notification_id: 0,
                    wait_seconds: 5,
                },
            },
        });

        await new Promise((r) => setTimeout(r, 30));
        const replyCall = await callLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            method: 'tools/call',
            params: {
                name: 'reply_to_message',
                arguments: { message_id: pushedMsg.message_id, text: 'PONG-MESH' },
            },
        });
        assert.equal(JSON.parse(replyCall.content[0].text).status, 'sent');

        const waited = JSON.parse((await waitPromise).content[0].text);
        assert.equal(waited.timed_out, false);
        assert.equal(waited.updates.length, 1);
        assert.equal(waited.updates[0].replies[0].text, 'PONG-MESH');

        // 6. list_conversations shows the answered thread
        const convsCall = await callLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            method: 'tools/call',
            params: { name: 'list_conversations', arguments: { status: 'answered' } },
        });
        const convs = JSON.parse(convsCall.content[0].text);
        assert.equal(convs.conversations.length, 1);
        assert.equal(convs.conversations[0].conversation_id, sent.conversation_id);

        // 7. Built-in smoke check passes cleanly
        const smoke = await runSmoke({ stateDir });
        assert.equal(smoke.ok, true);
        assert.equal(smoke.total, 2);
    } finally {
        await daemon.close();
        fs.rmSync(dir, { recursive: true, force: true });
    }
});
