import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { createBridgeMcpApp, createConversationStore, ipAllowed } from '../src/mcp-server.js';
import { createOAuthProvider, hashPassphrase, verifyPassphrase } from '../src/oauth.js';

function tmpDir() {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'ab-oauth-'));
}

test('passphrase hashing uses scrypt and timing-safe verification', () => {
    const hashed = hashPassphrase('correct-horse-battery');
    assert.ok(hashed.startsWith('scrypt$'));
    assert.equal(verifyPassphrase('correct-horse-battery', hashed), true);
    assert.equal(verifyPassphrase('wrong-passphrase', hashed), false);
    assert.throws(() => hashPassphrase('short'), /at least 8/);
});

test('ipAllowed checks CIDR membership accurately', () => {
    assert.equal(ipAllowed('160.79.104.55', ['160.79.104.0/21']), true);
    assert.equal(ipAllowed('1.2.3.4', ['160.79.104.0/21']), false);
    assert.equal(ipAllowed(null, ['160.79.104.0/21']), false);
    assert.equal(ipAllowed('1.2.3.4', []), true);
});

test('OAuth 2.1 + PKCE full consent flow, refresh rotation, and /healthz CF-Connecting-IP guard', async () => {
    const dir = tmpDir();
    let server = null;
    try {
        fs.writeFileSync(path.join(dir, 'passphrase'), `${hashPassphrase('owner-pass-1234')}\n`, { mode: 0o600 });
        const store = createConversationStore();
        const dispatcher = { listAgents: () => [], route: async () => ({ route: 'failed', error: 'unused' }) };
        const publicUrl = 'https://bridge.example.com';
        const provider = createOAuthProvider({ stateDir: dir, resourceUrl: new URL('/mcp', publicUrl) });
        const app = createBridgeMcpApp({
            dispatcher,
            store,
            provider,
            publicUrl,
            allowedCidrs: ['160.79.104.0/21'],
            healthCheck: () => ({ channels: 0, webhook: false }),
        });

        server = await new Promise((resolve) => {
            const s = app.listen(0, '127.0.0.1', () => resolve(s));
        });
        const base = `http://127.0.0.1:${server.address().port}`;

        // /healthz local 200, public (CF-Connecting-IP) 403
        const hLocal = await fetch(`${base}/healthz`);
        assert.equal(hLocal.status, 200);
        assert.equal((await hLocal.json()).ok, true);

        const hPublic = await fetch(`${base}/healthz`, { headers: { 'CF-Connecting-IP': '160.79.104.10' } });
        assert.equal(hPublic.status, 403);

        // /mcp refuses non-allowlisted IP
        const mcpBadIp = await fetch(`${base}/mcp`, {
            method: 'POST',
            headers: { 'CF-Connecting-IP': '8.8.8.8', 'Content-Type': 'application/json' },
            body: '{}',
        });
        assert.equal(mcpBadIp.status, 403);

        // Dynamic client registration
        const regRes = await fetch(`${base}/register`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                client_name: 'Test Claude',
                redirect_uris: ['https://claude.ai/api/mcp/auth_callback'],
                token_endpoint_auth_method: 'none',
            }),
        });
        assert.equal(regRes.status, 201);
        const client = await regRes.json();

        // PKCE S256 authorize -> consent page
        const verifier = crypto.randomBytes(32).toString('base64url');
        const challenge = crypto.createHash('sha256').update(verifier).digest('base64url');
        const authUrl = new URL('/authorize', base);
        authUrl.searchParams.set('response_type', 'code');
        authUrl.searchParams.set('client_id', client.client_id);
        authUrl.searchParams.set('redirect_uri', 'https://claude.ai/api/mcp/auth_callback');
        authUrl.searchParams.set('code_challenge', challenge);
        authUrl.searchParams.set('code_challenge_method', 'S256');
        authUrl.searchParams.set('state', 'st123');
        const authRes = await fetch(authUrl);
        assert.equal(authRes.status, 200);
        const html = await authRes.text();
        const id = /name="id" value="([^"]+)"/.exec(html)?.[1];
        assert.ok(id);

        // Wrong passphrase -> 401
        const badConsent = await fetch(`${base}/consent`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
            body: new URLSearchParams({ id, passphrase: 'wrong-password', action: 'allow' }),
            redirect: 'manual',
        });
        assert.equal(badConsent.status, 401);

        // Correct passphrase -> 302 with code
        const okConsent = await fetch(`${base}/consent`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
            body: new URLSearchParams({ id, passphrase: 'owner-pass-1234', action: 'allow' }),
            redirect: 'manual',
        });
        assert.equal(okConsent.status, 302);
        const redir = new URL(okConsent.headers.get('location'));
        const code = redir.searchParams.get('code');
        assert.ok(code);
        assert.equal(redir.searchParams.get('state'), 'st123');

        // Exchange code -> tokens
        const tokRes = await fetch(`${base}/token`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
            body: new URLSearchParams({
                grant_type: 'authorization_code',
                client_id: client.client_id,
                code,
                redirect_uri: 'https://claude.ai/api/mcp/auth_callback',
                code_verifier: verifier,
            }),
        });
        assert.equal(tokRes.status, 200);
        const tokens = await tokRes.json();
        assert.ok(tokens.access_token);
        assert.ok(tokens.refresh_token);

        // Verify access token
        const verified = await provider.verifyAccessToken(tokens.access_token);
        assert.equal(verified.clientId, client.client_id);

        // Refresh rotation invalidates old refresh token
        const refreshed = await provider.exchangeRefreshToken(client, tokens.refresh_token);
        assert.ok(refreshed.access_token);
        await assert.rejects(() => provider.exchangeRefreshToken(client, tokens.refresh_token), /invalid or expired/);
    } finally {
        if (server) await new Promise((r) => server.close(r));
        fs.rmSync(dir, { recursive: true, force: true });
    }
});
