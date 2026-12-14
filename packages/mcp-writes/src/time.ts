import { WriteSafetyError } from "./errors.ts";

export const DEFAULT_TTL_MS = 86_400_000;
export const DEFAULT_SPENT_KEY_RETENTION_MS = 604_800_000;

export function timestamp(value: number, field = "nowMs"): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new WriteSafetyError("validation", `${field} must be a non-negative safe integer.`);
  }
  return value;
}

export function duration(value: number, field: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new WriteSafetyError("validation", `${field} must be a positive safe integer.`);
  }
  return value;
}

export function deadline(now: number, amount: number, field: string): number {
  return timestamp(timestamp(now) + duration(amount, field), field);
}

export function retention(ttlMs: number, spentKeyRetentionMs = Math.max(ttlMs, DEFAULT_SPENT_KEY_RETENTION_MS)): number {
  duration(ttlMs, "ttlMs");
  if (duration(spentKeyRetentionMs, "spentKeyRetentionMs") < ttlMs) {
    throw new WriteSafetyError("validation", "spentKeyRetentionMs must be greater than or equal to ttlMs.");
  }
  return spentKeyRetentionMs;
}
