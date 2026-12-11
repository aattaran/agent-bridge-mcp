// Atomic owner-only JSON state files and rotating NDJSON audit logs.

import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

export function saveState(file, data) {
    fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
    const tmp = `${file}.tmp-${process.pid}-${crypto.randomBytes(4).toString('hex')}`;
    fs.writeFileSync(tmp, JSON.stringify(data), { mode: 0o600 });
    fs.chmodSync(tmp, 0o600);
    fs.renameSync(tmp, file);
}

// Returns null when no state file exists yet. Corrupt JSON is preserved aside instead of crashing startup.
export function loadState(file) {
    if (!fs.existsSync(file)) return null;
    try {
        return JSON.parse(fs.readFileSync(file, 'utf8'));
    } catch (err) {
        const aside = `${file}.corrupt-${Date.now()}`;
        fs.renameSync(file, aside);
        console.error(`[agent-bridge] state file ${file} unreadable (${err.message}); set aside as ${aside}, starting empty`);
        return null;
    }
}

const DEFAULT_AUDIT_MAX_BYTES = 10 * 1024 * 1024;

// Owner-only NDJSON audit logger with single-backup rotation (`auditPath` -> `${auditPath}.1`).
export function createAuditLogger(auditPath, { maxBytes = DEFAULT_AUDIT_MAX_BYTES } = {}) {
    return (entry) => {
        fs.mkdirSync(path.dirname(auditPath), { recursive: true, mode: 0o700 });
        try {
            if (fs.statSync(auditPath).size >= maxBytes) fs.renameSync(auditPath, `${auditPath}.1`);
        } catch (err) {
            if (err.code !== 'ENOENT') throw err;
        }
        fs.appendFileSync(auditPath, `${JSON.stringify({ at: new Date().toISOString(), ...entry })}\n`, { mode: 0o600 });
    };
}
