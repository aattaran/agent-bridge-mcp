// Satellite host token store (SHA-256 hashed, constant-time verification).

import crypto from 'node:crypto';
import { loadState, saveState } from './state-file.js';

export const HOST_NAME_RE = /^[a-z0-9][a-z0-9-]{0,31}$/;
export const DEFAULT_HUB_HOST = 'hub';

const sha256 = (value) => crypto.createHash('sha256').update(value).digest();

export function createHostStore({ file, hubHost = DEFAULT_HUB_HOST }) {
    const read = () => new Map(Object.entries(loadState(file)?.hosts ?? {}));

    function save(hosts) {
        saveState(file, { version: 1, hosts: Object.fromEntries(hosts) });
    }

    return {
        addHost(name) {
            if (!HOST_NAME_RE.test(String(name))) {
                throw new Error(`Invalid host name: ${JSON.stringify(name)} (lowercase letters, digits, hyphens)`);
            }
            if (name === hubHost) {
                throw new Error(`${hubHost} is this hub's own name; choose a different satellite name.`);
            }
            const hosts = read();
            if (hosts.has(name)) {
                throw new Error(`Host "${name}" already exists; remove it first to issue a new token.`);
            }
            const token = crypto.randomBytes(32).toString('base64url');
            hosts.set(name, { tokenSha256: sha256(token).toString('hex'), createdAt: new Date().toISOString() });
            save(hosts);
            return token;
        },
        removeHost(name) {
            const hosts = read();
            const existed = hosts.delete(name);
            save(hosts);
            return existed;
        },
        verify(token) {
            if (typeof token !== 'string' || !token) return null;
            const presented = sha256(token);
            let match = null;
            for (const [name, { tokenSha256 }] of read()) {
                if (crypto.timingSafeEqual(presented, Buffer.from(tokenSha256, 'hex')) && !match) match = name;
            }
            return match;
        },
        names: () => [...read().keys()],
    };
}
