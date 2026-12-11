// Multi-machine satellite daemon (`agent-bridge-mcp satellite`).
// Dials out to a primary bridge's POST /hosts/sync so workspaces on secondary laptops/boxes
// are reachable as `<workspace>@<host>` with zero inbound ports.

import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { createChannelRegistry } from './channel-registry.js';
import { createDispatcher, runClaude } from './dispatch.js';
import { channelSocketPath, defaultMailDir, defaultSessionsDir, defaultStateDir, parseWorkspaceRoots } from './paths.js';
import { loadState, saveState } from './state-file.js';

const MAX_SEEN_JOBS = 500;
const MAX_SYNC_ITEMS = 100;
const LOST_ON_RESTART = 'The satellite machine restarted while its agent was working on this, so no answer will come. Send it again.';

export function resolveClaudeBin({ env = process.env, platform = process.platform, exists = fs.existsSync } = {}) {
    if (platform !== 'win32') return 'claude';
    const p = path.win32;
    const pathKey = Object.keys(env).find((k) => k.toUpperCase() === 'PATH');
    for (const dir of String(env[pathKey] ?? '').split(';').filter(Boolean)) {
        const direct = p.join(dir, 'claude.exe');
        if (exists(direct)) return direct;
        const behindShim = p.join(dir, 'node_modules', '@anthropic-ai', 'claude-code', 'bin', 'claude.exe');
        if (exists(p.join(dir, 'claude.cmd')) && exists(behindShim)) return behindShim;
    }
    throw new Error('claude.exe not found on PATH; refusing to invoke claude.cmd through a shell.');
}

export function isElevated(groups) {
    const level = /S-1-16-(\d+)/.exec(groups);
    if (!level) throw new Error('could not read integrity level from whoami /groups');
    return Number(level[1]) >= 12288;
}

export function refuseElevated({
    platform = process.platform,
    systemRoot = process.env.SystemRoot || 'C:\\Windows',
    whoami = () => execFileSync(path.win32.join(systemRoot, 'System32', 'whoami.exe'), ['/groups'], { encoding: 'utf8', timeout: 10_000 }),
} = {}) {
    if (platform === 'win32' && isElevated(whoami())) {
        throw new Error('Refusing to run elevated: woken agents would run as Administrator. Start from a standard non-admin user session.');
    }
}

export function createSatellite({ hubUrl, token, dispatcher, stateFile = null, waitSeconds = 10, fetchImpl = fetch, channelQueue = null }) {
    const saved = stateFile ? loadState(stateFile) : null;
    const seen = new Set(saved?.seen ?? []);
    const out = {
        acks: saved?.out?.acks ?? [],
        results: saved?.out?.results ?? [],
        replies: saved?.out?.replies ?? [],
        forwards: saved?.out?.forwards ?? [],
        unprompted: saved?.out?.unprompted ?? [],
    };
    let lostReported = false;
    let stopped = false;

    function persist() {
        if (!stateFile) return;
        try {
            saveState(stateFile, { version: 1, seen: [...seen], out });
        } catch (err) {
            console.error(`[agent-bridge satellite] could not save ${stateFile}: ${err.message}`);
        }
    }

    async function runJob(job) {
        let outcome;
        try {
            const r = await dispatcher.route({
                to: job.to,
                body: job.body,
                key: `bridge:${job.key}`,
                via: job.via,
                subject: job.subject,
                ...(job.ifOffline ? { ifOffline: job.ifOffline } : {}),
                origin: { kind: 'hub', originId: job.originId, jobId: job.jobId },
            });
            outcome = r.route === 'woken' ? await r.done : r;
        } catch (err) {
            outcome = { route: 'failed', error: `satellite: ${err.message}` };
        }
        out.results.push({ jobId: job.jobId, outcome });
        persist();
    }

    function reportLostWakes() {
        for (const wake of dispatcher.lostWakes()) {
            if (wake.origin?.kind === 'hub' && wake.origin.jobId) {
                out.results.push({ jobId: wake.origin.jobId, outcome: { route: 'failed', error: LOST_ON_RESTART } });
            }
            persist();
            dispatcher.lostWakeHandled(wake);
        }
    }

    async function syncOnce() {
        if (!lostReported) {
            lostReported = true;
            reportLostWakes();
        }
        await dispatcher.drainOutbox(
            async ({ from, body, origin }) => {
                if (origin?.kind !== 'hub') {
                    out.unprompted.push({ from, body: String(body ?? '') });
                    persist();
                    return;
                }
                const replyId = crypto.createHash('sha256').update(`${origin.originId}\0${from}\0${body}`).digest('hex').slice(0, 32);
                out.replies.push({ originId: origin.originId, from, body, replyId });
                persist();
            },
            async ({ from, body, subject, forwardTo }) => {
                out.forwards.push({ from, body, subject, forwardTo });
                persist();
            },
        );
        for (const reply of (channelQueue ?? []).splice(0)) {
            if (reply.origin?.kind === 'hub') {
                const replyId = crypto.createHash('sha256').update(`${reply.origin.originId}\0${reply.from}\0${reply.body}`).digest('hex').slice(0, 32);
                out.replies.push({ originId: reply.origin.originId, from: reply.from, body: reply.body, replyId });
            } else {
                out.unprompted.push({ from: reply.from, body: String(reply.body ?? '') });
            }
            persist();
        }

        const batch = {
            acks: out.acks.slice(0, MAX_SYNC_ITEMS),
            results: out.results.slice(0, MAX_SYNC_ITEMS),
            replies: out.replies.slice(0, MAX_SYNC_ITEMS),
            forwards: out.forwards.slice(0, MAX_SYNC_ITEMS),
            unprompted: out.unprompted.slice(0, MAX_SYNC_ITEMS),
        };
        const res = await fetchImpl(new URL('/hosts/sync', hubUrl), {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
            body: JSON.stringify({ ...batch, agents: dispatcher.listAgents(), waitSeconds }),
        });
        if (!res.ok) throw new Error(`hub answered HTTP ${res.status}`);
        const { jobs = [], forwards = [] } = await res.json();
        out.acks.splice(0, batch.acks.length);
        out.results.splice(0, batch.results.length);
        out.replies.splice(0, batch.replies.length);
        out.forwards.splice(0, batch.forwards.length);
        out.unprompted.splice(0, batch.unprompted.length);

        for (const fwd of forwards) {
            try {
                dispatcher.sendMail({ to: fwd.to, from: fwd.from, subject: fwd.subject || '', body: fwd.body });
            } catch (err) {
                console.error(`[agent-bridge satellite] forward to ${fwd.to}: ${err.message}`);
            }
        }
        for (const job of jobs) {
            out.acks.push(job.jobId);
            if (seen.has(job.jobId)) continue;
            seen.add(job.jobId);
            if (seen.size > MAX_SEEN_JOBS) seen.delete(seen.values().next().value);
            persist();
            runJob(job);
        }
        persist();
    }

    return {
        syncOnce,
        async run({ retryMs = [1000, 5000, 15000, 30000] } = {}) {
            let attempt = 0;
            while (!stopped) {
                try {
                    await syncOnce();
                    attempt = 0;
                } catch (err) {
                    console.error(`[agent-bridge satellite] sync failed (${err.message}); retrying`);
                    await new Promise((r) => setTimeout(r, retryMs[Math.min(attempt++, retryMs.length - 1)]));
                }
            }
        },
        stop() {
            stopped = true;
        },
    };
}

export async function startSatellite({ hubUrl, token, workspaceRoots, stateDir = defaultStateDir(), mailDir = defaultMailDir(), sessionsDir = defaultSessionsDir() }) {
    refuseElevated();
    if (!hubUrl || !token) throw new Error('Satellite requires --hub-url (or AGENT_BRIDGE_HUB_URL) and --token (or AGENT_BRIDGE_HOST_TOKEN).');
    fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
    const claudeBin = resolveClaudeBin();
    const roots = Array.isArray(workspaceRoots) ? workspaceRoots : parseWorkspaceRoots(workspaceRoots);
    const channelQueue = [];
    let dispatcher = null;
    const channelRegistry = createChannelRegistry({
        socketPath: channelSocketPath(stateDir),
        resolveSlug: (cwd) => dispatcher.slugForCwd(cwd),
        onReply: (reply) => dispatcher.channelReply(reply, (r) => channelQueue.push(r)),
    });
    dispatcher = createDispatcher({
        mailRoot: mailDir,
        workspaceRoots: roots,
        sessionsDir,
        wake: (opts) => runClaude({ ...opts, claudeBin }),
        stateFile: path.join(stateDir, 'satellite-dispatch.json'),
        channelRegistry,
    });
    const satellite = createSatellite({
        hubUrl,
        token,
        dispatcher,
        stateFile: path.join(stateDir, 'satellite.json'),
        channelQueue,
    });
    await channelRegistry.listen();
    console.log(`[agent-bridge satellite] serving ${roots.join(', ')} -> ${hubUrl}`);
    await satellite.run();
}
