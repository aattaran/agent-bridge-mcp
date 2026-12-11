// Multi-machine host hub: lets remote satellite machines serve `<workspace>@<host>` through this bridge.

import crypto from 'node:crypto';
import { OFFLINE_POLICIES, WORKSPACE_SLUG_RE } from './dispatch.js';
import { DEFAULT_HUB_HOST } from './hosts.js';
import { loadState, saveState } from './state-file.js';

const MAX_ORIGINS = 200;
const MAX_SEEN_REPLIES = 500;
const OUTCOME_ROUTES = new Set(['answered', 'mailed', 'pushed', 'queued', 'failed']);

const newId = () => crypto.randomBytes(12).toString('base64url');

function cleanOutcome(o) {
    if (!o || !OUTCOME_ROUTES.has(o.route)) return { route: 'failed', error: 'the satellite sent an unrecognized outcome' };
    if (o.route === 'answered') return { route: 'answered', ok: Boolean(o.ok), text: String(o.text ?? '') };
    if (o.route === 'failed') return { route: 'failed', error: String(o.error ?? 'failed on the satellite') };
    return { route: o.route, note: String(o.note ?? '') };
}

export function createHostHub({
    local,
    deliver,
    isHost,
    hubHost = DEFAULT_HUB_HOST,
    stateFile = null,
    now = Date.now,
    offlineAfterMs = 90_000,
    unackedFailMs = 10 * 60_000,
    resultTimeoutMs = 70 * 60_000,
}) {
    const saved = stateFile ? loadState(stateFile) : null;
    const jobs = new Map(saved?.jobs ?? []);
    const origins = new Map(saved?.origins ?? []);
    const remoteConversations = new Map(saved?.remoteConversations ?? []);
    const seenReplies = new Map(saved?.seenReplies ?? []);
    const pending = new Map();
    const waiters = new Map();
    const hostAgents = new Map();
    const forwardQueues = new Map();

    function persist() {
        if (!stateFile) return;
        try {
            saveState(stateFile, {
                version: 1,
                jobs: [...jobs],
                origins: [...origins],
                remoteConversations: [...remoteConversations],
                seenReplies: [...seenReplies],
            });
        } catch (err) {
            console.error(`[agent-bridge] could not save ${stateFile}: ${err.message}`);
        }
    }

    function capSet(map, max, key, value) {
        map.delete(key);
        if (map.size >= max) map.delete(map.keys().next().value);
        map.set(key, value);
    }

    function wakeWaiters(host) {
        for (const resolve of waiters.get(host) || []) resolve();
        waiters.delete(host);
    }

    async function finish(jobId, outcome) {
        const job = jobs.get(jobId);
        if (!job) return;
        jobs.delete(jobId);
        persist();
        const resolve = pending.get(jobId);
        pending.delete(jobId);
        if (resolve) return resolve(outcome);
        const origin = origins.get(job.originId)?.origin ?? null;
        const from = `${job.slug}@${job.host}`;
        if (outcome.route === 'answered') await deliver({ from, body: outcome.text, origin });
        else if (outcome.route === 'failed') await deliver({ from, body: `Not delivered: ${outcome.error}`, origin });
    }

    async function route(msg) {
        const at = String(msg.to).lastIndexOf('@');
        if (at === -1) return local.route(msg);
        const slug = msg.to.slice(0, at);
        const host = msg.to.slice(at + 1);
        if (!WORKSPACE_SLUG_RE.test(slug)) return { route: 'failed', error: `Not a workspace name: \`${slug.slice(0, 60)}\`` };
        if (msg.ifOffline !== undefined && !OFFLINE_POLICIES.has(msg.ifOffline)) {
            return { route: 'failed', error: `Invalid ifOffline policy: \`${String(msg.ifOffline).slice(0, 60)}\`. Expected "queue" or "claude".` };
        }
        if (!isHost(host)) return { route: 'failed', error: `No satellite host \`${host.slice(0, 40)}\`. Add one with \`npx -y github:aattaran/agent-bridge-mcp add-host ${host}\`.` };
        const jobId = newId();
        const originId = newId();
        capSet(origins, MAX_ORIGINS, originId, { host, slug, origin: msg.origin });
        capSet(remoteConversations, MAX_ORIGINS, msg.key, { slug: msg.to });
        jobs.set(jobId, {
            host,
            slug,
            originId,
            key: msg.key,
            body: msg.body,
            via: msg.via,
            subject: msg.subject,
            ...(msg.ifOffline ? { ifOffline: msg.ifOffline } : {}),
            queuedAt: now(),
            ackedAt: null,
        });
        const done = new Promise((resolve) => pending.set(jobId, resolve));
        persist();
        wakeWaiters(host);
        return { route: 'woken', done, note: `Sent to satellite host ${host}.` };
    }

    function queuedFor(host) {
        return [...jobs]
            .filter(([, j]) => j.host === host && !j.ackedAt)
            .map(([jobId, j]) => ({
                jobId,
                to: j.slug,
                body: j.body,
                key: j.key,
                originId: j.originId,
                via: j.via,
                subject: j.subject,
                ...(j.ifOffline ? { ifOffline: j.ifOffline } : {}),
            }));
    }

    function routeForward({ from, body, subject, forwardTo }) {
        const at = forwardTo.lastIndexOf('@');
        if (at === -1) return;
        const slug = forwardTo.slice(0, at);
        const fwdHost = forwardTo.slice(at + 1);
        if (isHost(fwdHost)) {
            const sender = WORKSPACE_SLUG_RE.test(from) ? `${from}@${hubHost}` : from;
            const queue = forwardQueues.get(fwdHost) || [];
            queue.push({ from: sender, body, subject, to: slug });
            forwardQueues.set(fwdHost, queue);
            wakeWaiters(fwdHost);
        } else {
            local.sendMail({ to: slug, from, subject, body });
        }
    }

    async function sync(host, { acks = [], results = [], replies = [], forwards: inForwards = [], unprompted: inUnprompted = [], agents } = {}, waitMs = 0) {
        if (Array.isArray(agents)) {
            hostAgents.set(host, {
                agents: agents.filter((a) => typeof a?.workspace === 'string' && WORKSPACE_SLUG_RE.test(a.workspace)),
                seenAt: now(),
            });
        } else {
            hostAgents.set(host, { agents: hostAgents.get(host)?.agents ?? [], seenAt: now() });
        }
        let changed = false;
        for (const jobId of acks) {
            const job = jobs.get(jobId);
            if (job?.host === host && !job.ackedAt) {
                job.ackedAt = now();
                changed = true;
            }
        }
        if (changed) persist();
        for (const { jobId, outcome } of results) {
            if (jobs.get(jobId)?.host === host) await finish(jobId, cleanOutcome(outcome));
        }
        for (const { originId, body, replyId } of replies) {
            const entry = origins.get(originId);
            if (entry?.host !== host) continue;
            if (replyId && seenReplies.has(replyId)) continue;
            await deliver({ from: `${entry.slug}@${host}`, body: String(body ?? ''), origin: entry.origin });
            if (replyId) {
                capSet(seenReplies, MAX_SEEN_REPLIES, String(replyId), host);
                persist();
            }
        }
        for (const fwd of inForwards) {
            try {
                const from = String(fwd.from ?? '');
                if (!WORKSPACE_SLUG_RE.test(from)) throw new Error(`refused: invalid sender \`${from.slice(0, 60)}\``);
                routeForward({ from: `${from}@${host}`, body: String(fwd.body ?? ''), subject: String(fwd.subject ?? ''), forwardTo: String(fwd.forwardTo ?? '') });
            } catch (err) {
                console.error(`[agent-bridge] forward from ${host}: ${err.message}`);
            }
        }
        for (const msg of inUnprompted) {
            try {
                await deliver({ from: `${String(msg.from ?? '')}@${host}`, body: String(msg.body ?? ''), origin: null });
            } catch (err) {
                console.error(`[agent-bridge] unprompted from ${host}: ${err.message}`);
            }
        }
        const outForwards = forwardQueues.get(host) || [];
        forwardQueues.delete(host);
        if (!queuedFor(host).length && !outForwards.length && waitMs > 0) {
            await new Promise((resolve) => {
                const set = waiters.get(host) || new Set();
                const done = () => { clearTimeout(timer); set.delete(done); resolve(); };
                const timer = setTimeout(done, waitMs);
                set.add(done);
                waiters.set(host, set);
            });
        }
        const freshForwards = forwardQueues.get(host) || [];
        forwardQueues.delete(host);
        const allForwards = [...outForwards, ...freshForwards];
        return { jobs: queuedFor(host), ...(allForwards.length ? { forwards: allForwards } : {}) };
    }

    function sweep() {
        const t = now();
        for (const [jobId, job] of [...jobs]) {
            if (!job.ackedAt && t - job.queuedAt > unackedFailMs) {
                finish(jobId, { route: 'failed', error: `${job.host} did not pick up job within ${Math.round(unackedFailMs / 60_000)} min (offline?)` });
            } else if (job.ackedAt && t - job.ackedAt > resultTimeoutMs) {
                finish(jobId, { route: 'failed', error: `no answer from ${job.host} within ${Math.round(resultTimeoutMs / 60_000)} min` });
            }
        }
    }

    function listAgents() {
        const remote = [];
        for (const [host, { agents, seenAt }] of hostAgents) {
            const online = now() - seenAt <= offlineAfterMs;
            for (const a of agents) {
                remote.push(online
                    ? { workspace: `${a.workspace}@${host}`, kind: a.kind || 'claude', live: a.live ?? null, sessions: Array.isArray(a.sessions) ? a.sessions : [], wakeInProgress: Boolean(a.wakeInProgress) }
                    : { workspace: `${a.workspace}@${host}`, kind: a.kind || 'claude', live: null, sessions: [], wakeInProgress: false, offline: true });
            }
        }
        return [...local.listAgents(), ...remote];
    }

    return {
        route,
        sync,
        sweep,
        forward: routeForward,
        listAgents,
        conversation: (key) => local.conversation(key) ?? remoteConversations.get(key) ?? null,
    };
}
