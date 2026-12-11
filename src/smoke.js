// Built-in end-to-end live health & socket smoke test (`agent-bridge-mcp smoke`).

import crypto from 'node:crypto';
import fs from 'node:fs';
import { callLocalBridge, subscribeLocalBridge } from './local-mcp.js';
import { defaultStateDir, localSocketPath, localTokenPath } from './paths.js';

export async function runSmoke({ stateDir = defaultStateDir(), httpPort = null } = {}) {
    const results = [];
    const check = async (name, fn) => {
        try {
            const detail = await fn();
            results.push({ ok: true, name, detail });
            console.log(`PASS  ${name}${detail ? ` — ${detail}` : ''}`);
        } catch (err) {
            results.push({ ok: false, name, error: err.message });
            console.log(`FAIL  ${name} — ${err.message}`);
        }
    };

    const sock = localSocketPath(stateDir);
    const tok = localTokenPath(sock, stateDir);

    await check('local socket permissions (0600) and list_agents', async () => {
        if (process.platform !== 'win32') {
            const mode = fs.statSync(sock).mode & 0o777;
            if (mode !== 0o600) throw new Error(`expected mode 0600 on ${sock}, got 0${mode.toString(8)}`);
        }
        const res = await callLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            method: 'tools/call',
            params: { name: 'list_agents', arguments: {} },
        });
        const parsed = JSON.parse(res.content?.[0]?.text || '{}');
        if (!Array.isArray(parsed.agents)) throw new Error('list_agents did not return an agents array');
        return `${parsed.agents.length} agent(s)`;
    });

    await check('local socket wait/subscribe registers and cancels in-band', async () => {
        const slug = `smoke-${crypto.randomBytes(3).toString('hex')}`;
        let sawSubscribed = false;
        const sub = subscribeLocalBridge({
            socketPath: sock,
            tokenPath: tok,
            agent: slug,
            onSubscribed: () => {
                sawSubscribed = true;
                sub.cancel();
            },
        });
        const result = await sub.promise;
        if (!sawSubscribed) throw new Error('did not receive subscribed ack');
        if (result?.status !== 'cancelled') throw new Error(`expected cancelled, got ${JSON.stringify(result)}`);
        return 'subscribed + cancelled cleanly';
    });

    if (httpPort) {
        await check(`local /healthz 200 on 127.0.0.1:${httpPort}`, async () => {
            const res = await fetch(`http://127.0.0.1:${httpPort}/healthz`);
            if (res.status !== 200) throw new Error(`HTTP ${res.status}`);
            const body = await res.json();
            if (!body.ok) throw new Error('ok !== true');
            return `webhook=${body.webhook}, channels=${body.channels}`;
        });

        await check('local /healthz refuses CF-Connecting-IP with 403', async () => {
            const res = await fetch(`http://127.0.0.1:${httpPort}/healthz`, {
                headers: { 'CF-Connecting-IP': '1.2.3.4' },
            });
            if (res.status !== 403) throw new Error(`expected 403, got HTTP ${res.status}`);
            return '403 confirmed';
        });
    }

    const failed = results.filter((r) => !r.ok);
    return { ok: failed.length === 0, total: results.length, failed: failed.length, results };
}
