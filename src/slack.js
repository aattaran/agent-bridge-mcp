// Optional Slack Socket Mode relay for agent-bridge-mcp.
// Loaded lazily only when SLACK_BOT_TOKEN + SLACK_APP_TOKEN + SLACK_CHANNEL_ID + SLACK_AUTHORIZED_USER_ID are set.

const COMMAND_RE = /^([a-z0-9][a-z0-9._-]*(?:@[a-z0-9][a-z0-9-]*)?):\s*(\S[\s\S]*)$/i;
const SLACK_TEXT_LIMIT = 39_000;

export function decodeSlackText(text) {
    return String(text || '').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
}

export function parseSlackCommand(text) {
    const m = COMMAND_RE.exec(decodeSlackText(text).trim());
    return m ? { to: m[1].toLowerCase(), body: m[2].trim() } : null;
}

export function toSlack(text) {
    return String(text || '').replace(/<!/g, '&lt;!').replace(/\*\*(\S(?:[^*]*\S)?)\*\*/g, '*$1*');
}

function clip(text) {
    return text.length > SLACK_TEXT_LIMIT ? `${text.slice(0, SLACK_TEXT_LIMIT)}\n…(truncated)` : text;
}

export function createSlackRelay({ client, channelId, authorizedUserId, dispatcher }) {
    const inFlight = new Set();

    async function react(ts, name) {
        await client.reactions.add({ channel: channelId, timestamp: ts, name }).catch((err) => {
            if (err.data?.error !== 'already_reacted') throw err;
        });
    }

    async function post(threadTs, text) {
        await client.chat.postMessage({ channel: channelId, ...(threadTs ? { thread_ts: threadTs } : {}), text: clip(text) });
    }

    async function renderOutcome(outcome, { slug, rootTs, ts }) {
        if (outcome.route === 'answered') {
            await post(rootTs, outcome.ok ? `*from ${slug}* (woken)\n${toSlack(outcome.text)}` : `*${slug} wake failed* — ${outcome.text}`);
            await react(ts, outcome.ok ? 'white_check_mark' : 'x');
        } else if (outcome.route === 'mailed' || outcome.route === 'pushed' || outcome.route === 'queued') {
            if (outcome.note) await post(rootTs, outcome.note);
        } else {
            await react(ts, 'x');
            await post(rootTs, outcome.error);
        }
    }

    async function handleMessage(event) {
        if (event.channel !== channelId || event.subtype || event.bot_id) return 'ignored';
        if (event.user !== authorizedUserId) return 'unauthorized';
        const rootTs = event.thread_ts || event.ts;
        const known = event.thread_ts ? dispatcher.conversation(`slack:${event.thread_ts}`) : null;
        const cmd = known ? { to: known.slug, body: decodeSlackText(event.text || '').trim() } : parseSlackCommand(event.text);
        if (!cmd || !cmd.body) {
            await post(rootTs, 'Not delivered. Start your message with `<workspace>:`, e.g. `my-app: run the tests`.');
            return 'unparsed';
        }
        const where = { slug: cmd.to, rootTs, ts: event.ts };
        const result = await dispatcher.route({
            to: cmd.to,
            body: cmd.body,
            key: `slack:${rootTs}`,
            origin: { kind: 'slack', rootTs },
            via: 'Slack',
            subject: `slack ${channelId}/${rootTs}`,
        });
        if (result.route === 'failed') {
            await renderOutcome(result, where);
            return 'failed';
        }
        await react(event.ts, 'eyes');
        if (result.route === 'mailed' || result.route === 'pushed' || result.route === 'queued') {
            await renderOutcome(result, where);
            return 'delivered';
        }
        const shown = result.done
            .then((outcome) => renderOutcome(outcome, where))
            .catch((err) => console.error(`[agent-bridge] slack render ${cmd.to}:`, err.message));
        inFlight.add(shown);
        shown.finally(() => inFlight.delete(shown));
        return 'woken';
    }

    async function postMailReply({ from, body, origin }) {
        const rootTs = origin?.kind === 'slack' ? origin.rootTs : null;
        await post(rootTs, `*from ${from}*\n${toSlack(body)}`);
        if (rootTs) await react(rootTs, 'white_check_mark');
    }

    async function postLostWake({ slug, origin }) {
        const rootTs = origin?.kind === 'slack' ? origin.rootTs : null;
        await post(rootTs, `The bridge restarted before the \`${slug}\` agent could answer this, so no answer will come. Send it again.`);
        if (rootTs) await react(rootTs, 'x');
    }

    return { handleMessage, postMailReply, postLostWake, settled: () => Promise.all([...inFlight]) };
}

export async function startOptionalSlack({ botToken, appToken, channelId, authorizedUserId, dispatcher }) {
    let Bolt;
    try {
        Bolt = await import('@slack/bolt');
    } catch {
        throw new Error('Slack relay enabled but @slack/bolt is not installed. Run: npm install @slack/bolt');
    }
    const app = new Bolt.App({ token: botToken, appToken, socketMode: true });
    const relay = createSlackRelay({ client: app.client, channelId, authorizedUserId, dispatcher });
    app.message(async ({ message }) => {
        const outcome = await relay.handleMessage(message);
        console.log(`[agent-bridge] slack ${message.ts} ${outcome}`);
    });
    await app.start();
    console.log(`[agent-bridge] slack: listening on ${channelId}`);
    return { relay, close: () => app.stop() };
}
