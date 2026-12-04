import { snapshotJson } from "../canonical.js";
import { WriteSafetyError } from "../errors.js";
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
    return unavailable ? null : JSON.stringify(snapshotJson(receipt));
}
export function parseReceipt(json) {
    try {
        const receipt = JSON.parse(json);
        snapshotJson(receipt);
        return receipt;
    }
    catch (cause) {
        throw new WriteSafetyError("store_error", "Store returned an invalid receipt.", { cause });
    }
}
