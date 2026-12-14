import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { compareCodePoints, snapshotJson, snapshotReceipt } from "../canonical.js";
import { WriteSafetyError } from "../errors.js";
import { DEFAULT_TTL_MS, deadline, retention, timestamp } from "../time.js";
const DEFAULT_STUCK_LIMIT = 100;
const MAX_STUCK_LIMIT = 1_000;
const REVISION_PATTERN = /^rev1:[0-9a-f]{64}(?![\s\S])/;
export function stuckKey(row) {
    return [row.createdAtMs, row.scope, row.operation, row.idempotencyKey];
}
export function compareStuckKeys(a, b) {
    return a[0] - b[0] ||
        compareCodePoints(a[1], b[1]) ||
        compareCodePoints(a[2], b[2]) ||
        compareCodePoints(a[3], b[3]);
}
export function stuckCursor(key) {
    return Buffer.from(JSON.stringify(key)).toString("base64url");
}
export function parseStuckCursor(cursor) {
    if (cursor === undefined)
        return undefined;
    if (typeof cursor === "string" && /^[A-Za-z0-9_-]+(?![\s\S])/.test(cursor)) {
        try {
            const parsed = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(Buffer.from(cursor, "base64url")));
            if (Array.isArray(parsed) && parsed.length === 4) {
                const parts = parsed;
                const [created, scope, operation, key] = parts;
                if (typeof created === "number" && Number.isSafeInteger(created) && created >= 0 &&
                    typeof scope === "string" && typeof operation === "string" && typeof key === "string" &&
                    [scope, operation, key].every((value) => Buffer.from(value).toString() === value)) {
                    const tuple = [created, scope, operation, key];
                    if (stuckCursor(tuple) === cursor)
                        return tuple;
                }
            }
        }
        catch {
            // All cursor parsing failures have the same public error.
        }
    }
    throw new WriteSafetyError("validation", "Invalid stuck write cursor.", { details: { field: "cursor" } });
}
// Keep this encoding in sync with the Postgres predicate and the Python stores.
export function attemptRevision(row, claimToken) {
    const tuple = [row.status, row.createdAtMs, row.leaseExpiresAtMs, row.completedAtMs, claimToken === null ? "" : `:${claimToken}`];
    return `rev1:${createHash("sha256").update(tuple.join(":")).digest("hex")}`;
}
export function validateReconcile(input) {
    if (input.action !== "complete" && input.action !== "release") {
        throw new WriteSafetyError("validation", "action must be complete or release.", { details: { field: "action" } });
    }
    if (typeof input.revision !== "string" || !REVISION_PATTERN.test(input.revision)) {
        throw new WriteSafetyError("validation", "Invalid stuck write revision.", { details: { field: "revision" } });
    }
    if (input.action === "complete" && input.receipt === undefined) {
        throw new WriteSafetyError("validation", "Completing reconciliation requires a receipt.", { details: { field: "receipt" } });
    }
    const { nowMs = Date.now(), ttlMs = DEFAULT_TTL_MS, spentKeyRetentionMs } = input;
    const now = timestamp(nowMs);
    const retainMs = retention(ttlMs, spentKeyRetentionMs);
    if (input.action === "complete")
        deadline(now, retainMs, "spentKeyRetentionMs");
    return { now, ttlMs, retainMs };
}
export function parseStuckLimit(limit = DEFAULT_STUCK_LIMIT) {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_STUCK_LIMIT) {
        throw new WriteSafetyError("validation", `limit must be an integer between 1 and ${MAX_STUCK_LIMIT}.`, {
            details: { field: "limit" },
        });
    }
    return limit;
}
export function sqlStuckRecord(row) {
    const scope = row["scope"];
    const operation = row["operation"];
    const idempotencyKey = row["idempotency_key"];
    const inputHash = row["input_hash"];
    const claimToken = row["claim_token"];
    if (typeof scope !== "string" || typeof operation !== "string" ||
        typeof idempotencyKey !== "string" || typeof inputHash !== "string" ||
        (claimToken !== null && typeof claimToken !== "string")) {
        throw new WriteSafetyError("store_error", "SQL store returned an invalid stuck record.");
    }
    const createdAtMs = sqlTimestamp(row["created_at_ms"]);
    const status = row["status"];
    if (status !== "in_progress" && status !== "succeeded") {
        throw new WriteSafetyError("store_error", "SQL store returned an invalid stuck record status.");
    }
    const leaseExpiresAtMs = row["lease_expires_at_ms"] === null ? undefined : sqlTimestamp(row["lease_expires_at_ms"]);
    const completedAtMs = row["completed_at_ms"] === null ? undefined : sqlTimestamp(row["completed_at_ms"]);
    const key = { scope, operation, idempotencyKey, createdAtMs };
    return {
        ...key, inputHash, status,
        reason: status === "in_progress" ? "lease_expired" : "replay_unavailable",
        ...(status === "in_progress"
            ? { leaseExpiresAtMs: sqlTimestamp(leaseExpiresAtMs) }
            : { completedAtMs: sqlTimestamp(completedAtMs) }),
        revision: attemptRevision({ status, createdAtMs, leaseExpiresAtMs, completedAtMs }, claimToken),
        cursor: stuckCursor(stuckKey(key)),
    };
}
export function sqlTimestamp(value) {
    const number = typeof value === "bigint" || (typeof value === "string" && /^\d+(?![\s\S])/.test(value))
        ? Number(value)
        : value;
    if (typeof number !== "number" || !Number.isSafeInteger(number) || number < 0) {
        throw new WriteSafetyError("store_error", "SQL store returned an invalid timestamp.");
    }
    return number;
}
export function sqlClaimRecord(row, nowMs) {
    const inputHash = row["input_hash"];
    if (typeof inputHash !== "string" || inputHash.length === 0) {
        throw new WriteSafetyError("store_error", "SQL store returned an invalid input hash.");
    }
    const createdAtMs = sqlTimestamp(row["created_at_ms"]);
    if (row["status"] === "succeeded") {
        const json = row["receipt_json"];
        if (json !== null && typeof json !== "string") {
            throw new WriteSafetyError("store_error", "SQL store returned an invalid receipt.");
        }
        return {
            outcome: "existing", nowMs,
            record: {
                status: "succeeded", inputHash, createdAtMs,
                completedAtMs: sqlTimestamp(row["completed_at_ms"]),
                expiresAtMs: sqlTimestamp(row["expires_at_ms"]),
                retainUntilMs: sqlTimestamp(row["retain_until_ms"]),
                receipt: json === null ? null : parseReceipt(json),
                ...(json === null ? { replayUnavailable: true } : {}),
            },
        };
    }
    const claimToken = row["claim_token"];
    if (row["status"] !== "in_progress" || typeof claimToken !== "string" || claimToken.length === 0) {
        throw new WriteSafetyError("store_error", "SQL store returned an invalid claim.");
    }
    return {
        outcome: "in_progress", nowMs,
        record: {
            status: "in_progress", claimToken, inputHash, createdAtMs,
            leaseExpiresAtMs: sqlTimestamp(row["lease_expires_at_ms"]),
        },
    };
}
export function serializeReceipt(receipt, unavailable = false) {
    return unavailable ? null : JSON.stringify(snapshotReceipt(receipt));
}
export function parseReceipt(json) {
    try {
        const receipt = JSON.parse(json);
        // Stored JSON has no shared references and may use a raised guard limit.
        snapshotJson(receipt, Number.MAX_SAFE_INTEGER, json.length);
        return receipt;
    }
    catch (cause) {
        throw new WriteSafetyError("store_error", "Store returned an invalid receipt.", { cause });
    }
}
