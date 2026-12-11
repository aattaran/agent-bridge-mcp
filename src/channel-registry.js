// Bridge-side registry for live Claude Code --channels sessions over an owner-only Unix socket / named pipe.

import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';

export function createChannelRegistry({ socketPath, resolveSlug, onReply, onListenerMessage = null, ackTimeoutMs = 3000 }) {
    const bySlug = new Map(); // slug -> [conn], most recent registration last
    let nextPush = 1;
    let server = null;

    function write(sock, msg) {
        if (!sock.destroyed) sock.write(`${JSON.stringify(msg)}\n`);
    }

    function connFor(slug, pid) {
        const list = bySlug.get(slug) || [];
        if (pid === undefined) return list.at(-1);
        return list.findLast((c) => Number(c.pid) === Number(pid));
    }

    function unregister(conn) {
        if (!conn.slug) return;
        const list = (bySlug.get(conn.slug) || []).filter((c) => c !== conn);
        if (list.length) bySlug.set(conn.slug, list);
        else bySlug.delete(conn.slug);
        conn.slug = null;
    }

    async function handle(conn, msg) {
        if (msg.type === 'register') {
            const slug = resolveSlug(String(msg.cwd ?? ''));
            if (!slug) return conn.sock.end();
            unregister(conn);
            conn.slug = slug;
            conn.pid = msg.pid;
            bySlug.set(slug, [...(bySlug.get(slug) || []), conn]);
        } else if (msg.type === 'ack') {
            if (typeof msg.id === 'string') {
                const ack = conn.pendingAcks.get(msg.id);
                if (typeof ack === 'function') ack(true);
            }
        } else if (msg.type === 'reply') {
            if (!conn.slug) return write(conn.sock, { type: 'reply_result', id: msg.id, ok: false, error: 'this session is not registered with the bridge' });
            let verdict;
            try {
                verdict = await onReply({ slug: conn.slug, conversationId: String(msg.conversation_id), text: String(msg.text) });
            } catch (err) {
                verdict = { ok: false, error: err.message };
            }
            write(conn.sock, {
                type: 'reply_result',
                id: msg.id,
                ok: Boolean(verdict?.ok),
                ...(verdict?.ok ? {} : { error: verdict?.error || 'rejected' }),
            });
        } else if (msg.type === 'send_listener') {
            if (!conn.slug) return write(conn.sock, { type: 'send_listener_result', id: msg.id, ok: false, error: 'this session is not registered with the bridge' });
            if (!onListenerMessage) return write(conn.sock, { type: 'send_listener_result', id: msg.id, ok: false, error: 'local listener routing is not enabled on this bridge' });
            let verdict;
            try {
                verdict = await onListenerMessage({
                    from: conn.slug,
                    target: msg.target,
                    message: msg.message,
                    waitSeconds: msg.wait_seconds,
                });
            } catch (err) {
                verdict = { ok: false, error: err.message };
            }
            write(conn.sock, {
                type: 'send_listener_result',
                id: msg.id,
                ok: Boolean(verdict?.ok),
                ...(verdict?.ok ? { result: verdict.result } : { error: verdict?.error || 'rejected' }),
            });
        }
    }

    function accept(sock) {
        const conn = { sock, slug: null, pid: null, pendingAcks: new Map() };
        let buf = '';
        sock.setEncoding('utf8');
        sock.on('data', (chunk) => {
            buf += chunk;
            let i;
            while ((i = buf.indexOf('\n')) !== -1) {
                const line = buf.slice(0, i);
                buf = buf.slice(i + 1);
                let msg;
                try {
                    msg = JSON.parse(line);
                } catch {
                    continue;
                }
                handle(conn, msg).catch(() => {});
            }
        });
        sock.on('error', () => {});
        sock.on('close', () => {
            unregister(conn);
            for (const resolve of conn.pendingAcks.values()) resolve(false);
            conn.pendingAcks.clear();
        });
    }

    function probe() {
        return new Promise((resolve) => {
            const s = net.createConnection(socketPath);
            s.on('connect', () => { s.destroy(); resolve(true); });
            s.on('error', () => resolve(false));
        });
    }

    return {
        async listen() {
            const isPipe = String(socketPath).startsWith('\\\\.\\pipe\\');
            if (!isPipe) {
                fs.mkdirSync(path.dirname(socketPath), { recursive: true, mode: 0o700 });
                if (fs.existsSync(socketPath)) {
                    if (await probe()) throw new Error(`a channel registry is already serving ${socketPath}`);
                    fs.unlinkSync(socketPath);
                }
            }
            server = net.createServer(accept);
            await new Promise((resolve, reject) => {
                server.once('error', reject);
                server.listen(socketPath, resolve);
            });
            if (!isPipe) fs.chmodSync(socketPath, 0o600);
        },
        close() {
            for (const list of bySlug.values()) for (const conn of list) conn.sock.destroy();
            bySlug.clear();
            return new Promise((resolve) => (server ? server.close(() => resolve()) : resolve()));
        },
        has: (slug, pid) => Boolean(connFor(slug, pid)),
        size: () => [...bySlug.values()].reduce((n, list) => n + list.length, 0),
        push(slug, { conversationId, content, pid }) {
            const conn = connFor(slug, pid);
            if (!conn) return Promise.resolve(false);
            const id = `p${nextPush++}`;
            return new Promise((resolve) => {
                const timer = setTimeout(() => done(false), ackTimeoutMs);
                function done(acked) {
                    clearTimeout(timer);
                    conn.pendingAcks.delete(id);
                    resolve(acked);
                }
                conn.pendingAcks.set(id, done);
                write(conn.sock, { type: 'push', id, conversation_id: conversationId, content });
            });
        },
    };
}
