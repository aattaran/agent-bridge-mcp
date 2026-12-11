// Shared paths and private .env file parser for agent-bridge-mcp.
// Secrets loaded from .env stay in a local config object and are never written into process.env.

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export function expandHome(p, home = os.homedir()) {
    if (typeof p !== 'string') return '';
    const trimmed = p.trim();
    if (trimmed === '~') return home;
    if (trimmed.startsWith('~/') || trimmed.startsWith('~\\')) {
        return path.join(home, trimmed.slice(2));
    }
    return trimmed;
}

export function defaultStateDir(env = process.env, home = os.homedir()) {
    if (env.AGENT_BRIDGE_STATE_DIR) return path.resolve(expandHome(env.AGENT_BRIDGE_STATE_DIR, home));
    return path.join(home, '.local', 'state', 'agent-bridge');
}

export function defaultMailDir(env = process.env, home = os.homedir()) {
    if (env.AGENT_BRIDGE_MAIL_DIR) return path.resolve(expandHome(env.AGENT_BRIDGE_MAIL_DIR, home));
    return path.join(home, '.agent-bridge', 'mail');
}

export function defaultSessionsDir(env = process.env, home = os.homedir()) {
    if (env.AGENT_BRIDGE_SESSIONS_DIR) return path.resolve(expandHome(env.AGENT_BRIDGE_SESSIONS_DIR, home));
    return path.join(home, '.claude', 'sessions');
}

export function localSocketPath(stateDir = defaultStateDir(), { platform = process.platform, user = os.userInfo().username } = {}) {
    if (platform === 'win32') return `\\\\.\\pipe\\agent-bridge-local-${user}`;
    return path.join(stateDir, 'local.sock');
}

export function localTokenPath(socketPath, stateDir = defaultStateDir()) {
    if (String(socketPath).startsWith('\\\\.\\pipe\\')) {
        return path.join(stateDir, 'local.token');
    }
    return path.join(path.dirname(socketPath), 'local.token');
}

export function channelSocketPath(stateDir = defaultStateDir(), { platform = process.platform, user = os.userInfo().username } = {}) {
    if (platform === 'win32') return `\\\\.\\pipe\\agent-bridge-channel-${user}`;
    return path.join(stateDir, 'channel.sock');
}

export function parseWorkspaceRoots(raw, home = os.homedir()) {
    if (!raw || typeof raw !== 'string') {
        return [path.join(home, 'workspaces')];
    }
    const sep = raw.includes(';') ? ';' : ',';
    const roots = raw
        .split(sep)
        .map((r) => expandHome(r, home))
        .filter(Boolean)
        .map((r) => path.resolve(r));
    return roots.length ? roots : [path.join(home, 'workspaces')];
}

// Lightweight .env parser (no external dotenv dependency, never mutates process.env).
export function parseEnvContent(text) {
    const out = {};
    for (const rawLine of String(text || '').split(/\r?\n/)) {
        const line = rawLine.trim();
        if (!line || line.startsWith('#')) continue;
        const eq = line.indexOf('=');
        if (eq <= 0) continue;
        const key = line.slice(0, eq).trim();
        if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) continue;
        let val = line.slice(eq + 1).trim();
        if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
            val = val.slice(1, -1);
        }
        out[key] = val;
    }
    return out;
}

export function loadConfig({ envFile = null, env = process.env, keys = null } = {}) {
    const fromFile = envFile && fs.existsSync(envFile)
        ? parseEnvContent(fs.readFileSync(envFile, 'utf8'))
        : {};
    const merged = { ...fromFile };
    const envKeys = keys || Object.keys(env);
    for (const k of envKeys) {
        if (env[k] !== undefined && env[k] !== '') merged[k] = env[k];
    }
    return merged;
}
