// Unified agent-bridge-mcp daemon (`agent-bridge-mcp start`).
// Wires: local.sock (MCP + wait/subscribe), channel.sock (Claude Code --channels),
// notification outbox + push webhooks (Claude Code Routine /fire or generic),
// optional Streamable HTTP MCP + OAuth 2.1 + multi-machine /hosts/sync, and optional Slack Socket Mode.

import fs from 'node:fs';
import path from 'node:path';
import { createChannelRegistry } from './channel-registry.js';
import { createDispatcher } from './dispatch.js';
import { createHostHub } from './host-hub.js';
import { createHostStore, DEFAULT_HUB_HOST } from './hosts.js';
import { createLocalSocketServer, routeToListener } from './local-mcp.js';
import { ANTHROPIC_OUTBOUND_CIDRS, createConversationStore, startBridgeMcp } from './mcp-server.js';
import {
    createNotificationOutbox,
    createNotificationWebhook,
    drainNotificationMailbox,
    ensureNotificationMailbox,
    parseWebhookConfig,
} from './outbox.js';
import {
    channelSocketPath,
    defaultMailDir,
    defaultSessionsDir,
    defaultStateDir,
    localSocketPath,
    localTokenPath,
    parseWorkspaceRoots,
} from './paths.js';
import { startOptionalSlack } from './slack.js';
import { createAuditLogger } from './state-file.js';

export async function startDaemon(cfg = {}) {
    const stateDir = cfg.stateDir || defaultStateDir(cfg);
    const mailDir = cfg.mailDir || defaultMailDir(cfg);
    const sessionsDir = cfg.sessionsDir || defaultSessionsDir(cfg);
    const workspaceRoots = Array.isArray(cfg.workspaceRoots)
        ? cfg.workspaceRoots
        : parseWorkspaceRoots(cfg.AGENT_BRIDGE_WORKSPACE_ROOTS);
    const hubHost = cfg.AGENT_BRIDGE_HOST_NAME || DEFAULT_HUB_HOST;
    const publicUrl = cfg.publicUrl ?? cfg.AGENT_BRIDGE_PUBLIC_URL ?? null;
    const port = Number(cfg.port ?? cfg.AGENT_BRIDGE_PORT ?? 3210);
    const allowedCidrs = cfg.allowedCidrs !== undefined
        ? cfg.allowedCidrs
        : (cfg.AGENT_BRIDGE_ALLOW_ALL_IPS === '1' ? [] : ANTHROPIC_OUTBOUND_CIDRS);

    const webhookCfg = parseWebhookConfig(cfg);
    fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
    fs.mkdirSync(mailDir, { recursive: true, mode: 0o700 });

    const audit = createAuditLogger(path.join(stateDir, 'audit.log'));
    const outbox = createNotificationOutbox({ stateFile: path.join(stateDir, 'outbox.json') });
    const webhook = webhookCfg
        ? createNotificationWebhook({ preset: webhookCfg.preset, url: webhookCfg.url, token: webhookCfg.token, audit })
        : null;
    if (webhook) {
        outbox.onPush((entry) => webhook.enqueue(entry));
        console.log(`[agent-bridge] webhook: enabled (${webhook.preset})`);
    } else {
        console.log('[agent-bridge] webhook: off (AGENT_BRIDGE_WEBHOOK_URL not set)');
    }
    ensureNotificationMailbox(mailDir);

    let localServer = null;
    let slackHandle = null;

    const store = createConversationStore({
        stateFile: path.join(stateDir, 'conversations.json'),
        onReply: async ({ conversationId, messageId, replyToSessionId, from, text, at }) => {
            if (!localServer || !replyToSessionId) return;
            const payload = {
                event_type: 'reply',
                conversation_id: conversationId,
                message_id: messageId,
                from,
                text,
                sent_at: at,
            };
            const pushed = await localServer.pushToSession(replyToSessionId, () => payload);
            if (pushed) store.ackReplyWake(replyToSessionId, messageId);
        },
    });

    const deliver = async (reply) => {
        if (reply.origin?.kind === 'mcp') {
            store.addReply(reply.origin.conversationId, { from: reply.from, text: reply.body });
            return;
        }
        if (slackHandle) {
            await slackHandle.relay.postMailReply(reply);
            return;
        }
        outbox.push({ from: reply.from, subject: 'agent reply', body: reply.body });
    };

    let dispatcher = null;
    const channelRegistry = createChannelRegistry({
        socketPath: channelSocketPath(stateDir),
        resolveSlug: (cwd) => dispatcher.slugForCwd(cwd),
        onReply: (reply) => dispatcher.channelReply(reply, deliver),
        onListenerMessage: (req) => routeToListener({
            ...req,
            dispatcher,
            store,
            pushToListener: localServer.pushToListener,
            audit,
        }),
    });

    dispatcher = createDispatcher({
        mailRoot: mailDir,
        workspaceRoots,
        sessionsDir,
        channelRegistry,
        listeners: {
            listWaiters: () => localServer.listWaiters(),
            push: (slug, makePayload) => localServer.pushToListener(slug, makePayload),
            sessionWaiter: (sid) => localServer.sessionWaiter(sid),
            pushToSession: (sid, makePayload) => localServer.pushToSession(sid, makePayload),
        },
        stateFile: path.join(stateDir, 'dispatch.json'),
    });

    const hostStore = createHostStore({ file: path.join(stateDir, 'hosts.json'), hubHost });
    const hub = createHostHub({
        local: dispatcher,
        deliver,
        isHost: (h) => hostStore.names().includes(h),
        hubHost,
        stateFile: path.join(stateDir, 'hub.json'),
    });

    const locSock = localSocketPath(stateDir);
    localServer = createLocalSocketServer({
        socketPath: locSock,
        tokenPath: localTokenPath(locSock, stateDir),
        dispatcher: hub,
        store,
        audit,
        onRouteReply: (req) => dispatcher.listenerReply(req, deliver),
        outbox,
        peekQueued: (sid) => store.peekPendingReplyWake(sid) ?? dispatcher.peekQueuedListener(sid),
        ackQueued: (sid, msgId) => {
            if (!store.ackReplyWake(sid, msgId)) dispatcher.ackQueuedListener(sid, msgId);
        },
    });

    const slackBot = cfg.SLACK_BOT_TOKEN;
    const slackApp = cfg.SLACK_APP_TOKEN;
    const slackChannel = cfg.SLACK_CHANNEL_ID;
    const slackUser = cfg.SLACK_AUTHORIZED_USER_ID;
    if (slackBot || slackApp || slackChannel || slackUser) {
        if (!slackBot || !slackApp || !slackChannel || !slackUser) {
            throw new Error('Slack relay requires SLACK_BOT_TOKEN, SLACK_APP_TOKEN, SLACK_CHANNEL_ID, and SLACK_AUTHORIZED_USER_ID together.');
        }
        slackHandle = await startOptionalSlack({
            botToken: slackBot,
            appToken: slackApp,
            channelId: slackChannel,
            authorizedUserId: slackUser,
            dispatcher: hub,
        });
        for (const wake of dispatcher.lostWakes()) {
            try {
                if (wake.origin?.kind === 'slack') await slackHandle.relay.postLostWake(wake);
                dispatcher.lostWakeHandled(wake);
            } catch (err) {
                console.error(`[agent-bridge] lost-wake notice failed: ${err.message}`);
            }
        }
    }

    let httpHandle = null;
    if (publicUrl) {
        httpHandle = await startBridgeMcp({
            dispatcher: hub,
            publicUrl,
            port,
            stateDir,
            allowedCidrs,
            hostSync: { verify: (t) => hostStore.verify(t), sync: (host, report, waitMs) => hub.sync(host, report, waitMs) },
            store,
            healthCheck: () => ({
                channels: channelRegistry.size(),
                localWaiters: localServer.listWaiters(),
                webhook: webhook ? webhook.preset : false,
                unreadNotifications: outbox.unreadCount(),
                uptimeSec: Math.floor(process.uptime()),
            }),
            outbox,
        });
    } else {
        console.log('[agent-bridge] http/oauth: off (pass --public-url or set AGENT_BRIDGE_PUBLIC_URL to enable)');
    }

    await channelRegistry.listen();
    console.log(`[agent-bridge] channels: ${channelSocketPath(stateDir)}`);
    await localServer.listen();
    console.log(`[agent-bridge] local: ${localServer.socketPath}`);

    const pollTimer = setInterval(() => {
        dispatcher.drainOutbox(deliver, (fwd) => hub.forward(fwd)).catch((err) => console.error('[agent-bridge] outbox:', err.message));
        try {
            drainNotificationMailbox({ mailRoot: mailDir, outbox });
        } catch (err) {
            console.error('[agent-bridge] notification mailbox:', err.message);
        }
    }, cfg.pollIntervalMs ?? 2000);
    pollTimer.unref?.();

    const sweepTimer = setInterval(() => hub.sweep(), 30_000);
    sweepTimer.unref?.();

    async function close() {
        clearInterval(pollTimer);
        clearInterval(sweepTimer);
        if (httpHandle) await httpHandle.close();
        if (slackHandle) await slackHandle.close();
        await localServer.close();
        await channelRegistry.close();
    }

    return { close, stateDir, mailDir, localServer, channelRegistry, store, outbox, hub, dispatcher };
}
