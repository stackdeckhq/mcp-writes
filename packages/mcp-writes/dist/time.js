import { WriteSafetyError } from "./errors.js";
export const DEFAULT_TTL_MS = 86_400_000;
export const DEFAULT_SPENT_KEY_RETENTION_MS = 604_800_000;
export function timestamp(value, field = "nowMs") {
    if (!Number.isSafeInteger(value) || value < 0) {
        throw new WriteSafetyError("validation", `${field} must be a non-negative safe integer.`);
    }
    return value;
}
export function duration(value, field) {
    if (!Number.isSafeInteger(value) || value <= 0) {
        throw new WriteSafetyError("validation", `${field} must be a positive safe integer.`);
    }
    return value;
}
export function deadline(now, amount, field) {
    return timestamp(timestamp(now) + duration(amount, field), field);
}
export function retention(ttlMs, spentKeyRetentionMs = Math.max(ttlMs, DEFAULT_SPENT_KEY_RETENTION_MS)) {
    duration(ttlMs, "ttlMs");
    if (duration(spentKeyRetentionMs, "spentKeyRetentionMs") < ttlMs) {
        throw new WriteSafetyError("validation", "spentKeyRetentionMs must be greater than or equal to ttlMs.");
    }
    return spentKeyRetentionMs;
}
