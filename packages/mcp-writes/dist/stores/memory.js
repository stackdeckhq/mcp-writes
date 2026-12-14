import { snapshotJson, snapshotReceipt } from "../canonical.js";
import { WriteSafetyError } from "../errors.js";
import { duration, deadline, retention, timestamp } from "../time.js";
import { attemptRevision, compareStuckKeys, parseStuckCursor, parseStuckLimit, stuckCursor, stuckKey, validateReconcile } from "./sql-record.js";
function makeCompositeKey(key) {
    return JSON.stringify([key.scope, key.operation, key.idempotencyKey]);
}
function cloneRecord(value) {
    return structuredClone(value);
}
/**
 * In-memory atomic WriteStore for tests and single-process local MCP servers.
 * Not shared across processes or restarts.
 */
export function createMemoryStore(options = {}) {
    const capacity = options.maxEntries === undefined ? Infinity : duration(options.maxEntries, "maxEntries");
    const records = new Map();
    const completedTokens = new Map();
    function revisionFor(composite, record) {
        const token = record.status === "in_progress" ? record.claimToken : completedTokens.get(composite);
        return attemptRevision(record, token ?? null);
    }
    const store = {
        claim(input) {
            const composite = makeCompositeKey(input);
            const now = timestamp(input.nowMs ?? Date.now());
            const leaseExpiresAtMs = deadline(now, input.leaseMs, "leaseMs");
            let existing = records.get(composite);
            if (existing?.status === "succeeded" && !existing.replayUnavailable && now >= (existing.retainUntilMs ?? existing.expiresAtMs)) {
                completedTokens.delete(composite);
                existing = undefined;
            }
            if (!existing) {
                if (records.size >= capacity)
                    store.purgeExpired(now);
                if (records.size >= capacity) {
                    return Promise.reject(new WriteSafetyError("store_error", "Memory store is at capacity."));
                }
                records.set(composite, {
                    status: "in_progress",
                    claimToken: input.claimToken,
                    inputHash: input.inputHash,
                    createdAtMs: now,
                    leaseExpiresAtMs,
                });
                return Promise.resolve({ outcome: "claimed" });
            }
            if (existing.status === "succeeded") {
                return Promise.resolve({
                    outcome: "existing",
                    record: cloneRecord(existing), nowMs: now,
                });
            }
            return Promise.resolve({
                outcome: "in_progress",
                record: cloneRecord(existing), nowMs: now,
            });
        },
        complete(input) {
            const composite = makeCompositeKey(input);
            const existing = records.get(composite);
            const now = timestamp(input.nowMs ?? Date.now());
            const expiresAtMs = deadline(now, input.ttlMs, "ttlMs");
            const retainUntilMs = deadline(now, retention(input.ttlMs, input.spentKeyRetentionMs), "spentKeyRetentionMs");
            if (existing?.status === "succeeded") {
                return Promise.resolve({ updated: completedTokens.get(composite) === input.claimToken });
            }
            if (!existing ||
                existing.claimToken !== input.claimToken) {
                return Promise.resolve({ updated: false });
            }
            records.set(composite, {
                status: "succeeded",
                inputHash: existing.inputHash,
                receipt: input.replayUnavailable ? null : cloneRecord(snapshotReceipt(input.receipt)),
                ...(input.replayUnavailable ? { replayUnavailable: true } : {}),
                createdAtMs: existing.createdAtMs,
                completedAtMs: now,
                expiresAtMs,
                retainUntilMs,
            });
            completedTokens.set(composite, input.claimToken);
            return Promise.resolve({ updated: true });
        },
        extendLease(input) {
            const composite = makeCompositeKey(input);
            const existing = records.get(composite);
            const now = timestamp(input.nowMs ?? Date.now());
            const expires = deadline(now, input.leaseMs, "leaseMs");
            if (existing?.status !== "in_progress" || existing.claimToken !== input.claimToken || existing.leaseExpiresAtMs <= now) {
                return Promise.resolve(false);
            }
            existing.leaseExpiresAtMs = Math.max(existing.leaseExpiresAtMs, expires);
            return Promise.resolve(true);
        },
        release(input) {
            const composite = makeCompositeKey(input);
            const existing = records.get(composite);
            if (!existing ||
                existing.status !== "in_progress" ||
                existing.claimToken !== input.claimToken) {
                return Promise.resolve({ released: false });
            }
            records.delete(composite);
            return Promise.resolve({ released: true });
        },
        size() {
            return records.size;
        },
        peek(key) {
            const found = records.get(makeCompositeKey(key));
            return found ? cloneRecord(found) : undefined;
        },
        clear() {
            records.clear();
            completedTokens.clear();
        },
        purgeExpired(beforeMs) {
            timestamp(beforeMs, "beforeMs");
            let deleted = 0;
            for (const [key, record] of records) {
                if (record.status === "succeeded" && !record.replayUnavailable && (record.retainUntilMs ?? record.expiresAtMs) <= beforeMs) {
                    records.delete(key);
                    completedTokens.delete(key);
                    deleted += 1;
                }
            }
            return deleted;
        },
        listStuck(options = {}) {
            const now = timestamp(options.nowMs ?? Date.now());
            const limit = parseStuckLimit(options.limit);
            const after = parseStuckCursor(options.cursor);
            const found = [];
            for (const [composite, record] of records) {
                const [scope, operation, idempotencyKey] = JSON.parse(composite);
                if (options.scope !== undefined && scope !== options.scope)
                    continue;
                if (options.operation !== undefined && operation !== options.operation)
                    continue;
                const key = { scope, operation, idempotencyKey, createdAtMs: record.createdAtMs };
                const position = stuckKey(key);
                if (after !== undefined && compareStuckKeys(position, after) <= 0)
                    continue;
                if (record.status === "in_progress" && record.leaseExpiresAtMs <= now) {
                    found.push({
                        ...key, revision: revisionFor(composite, record), cursor: stuckCursor(position),
                        status: "in_progress", reason: "lease_expired",
                        inputHash: record.inputHash,
                        leaseExpiresAtMs: record.leaseExpiresAtMs,
                    });
                }
                else if (record.status === "succeeded" && record.replayUnavailable) {
                    found.push({
                        ...key, revision: revisionFor(composite, record), cursor: stuckCursor(position),
                        status: "succeeded", reason: "replay_unavailable",
                        inputHash: record.inputHash,
                        completedAtMs: record.completedAtMs,
                    });
                }
            }
            found.sort((a, b) => compareStuckKeys(stuckKey(a), stuckKey(b)));
            return Promise.resolve(found.slice(0, limit));
        },
        reconcile(input) {
            const { now, ttlMs, retainMs } = validateReconcile(input);
            const composite = makeCompositeKey(input);
            const existing = records.get(composite);
            if (!existing || existing.inputHash !== input.inputHash) {
                return Promise.resolve({ updated: false });
            }
            const isStuck = (existing.status === "in_progress" && existing.leaseExpiresAtMs <= now) ||
                (existing.status === "succeeded" && existing.replayUnavailable === true);
            if (!isStuck || revisionFor(composite, existing) !== input.revision)
                return Promise.resolve({ updated: false });
            if (input.action === "release") {
                records.delete(composite);
                completedTokens.delete(composite);
                return Promise.resolve({ updated: true });
            }
            const expiresAtMs = deadline(now, ttlMs, "ttlMs");
            const retainUntilMs = deadline(now, retainMs, "spentKeyRetentionMs");
            records.set(composite, {
                status: "succeeded",
                inputHash: existing.inputHash,
                receipt: cloneRecord(snapshotJson(input.receipt)),
                createdAtMs: existing.createdAtMs,
                completedAtMs: now,
                expiresAtMs,
                retainUntilMs,
            });
            completedTokens.delete(composite);
            return Promise.resolve({ updated: true });
        },
    };
    return store;
}
