import type { ClaimResult, ReconcileCompleteInput, StoreKey, StuckWriteRecord } from "../types.ts";
export type StuckKey = [createdAtMs: number, scope: string, operation: string, idempotencyKey: string];
export declare function stuckKey(row: StoreKey & {
    createdAtMs: number;
}): StuckKey;
export declare function compareStuckKeys(a: StuckKey, b: StuckKey): number;
export declare function stuckCursor(key: StuckKey): string;
export declare function parseStuckCursor(cursor: string | undefined): StuckKey | undefined;
export declare function attemptRevision(row: {
    status: StuckWriteRecord["status"];
    createdAtMs: number;
    leaseExpiresAtMs?: number | undefined;
    completedAtMs?: number | undefined;
}, claimToken: string | null): string;
export declare function validateReconcile(input: Pick<ReconcileCompleteInput, "nowMs" | "ttlMs" | "spentKeyRetentionMs"> & {
    action: unknown;
    revision: unknown;
    receipt?: unknown;
}): {
    now: number;
    ttlMs: number;
    retainMs: number;
};
export declare function parseStuckLimit(limit?: number): number;
export declare function sqlStuckRecord(row: Record<string, unknown>): StuckWriteRecord;
export declare function sqlTimestamp(value: unknown): number;
export declare function sqlClaimRecord(row: Record<string, unknown>, nowMs: number): ClaimResult;
export declare function serializeReceipt(receipt: unknown, unavailable?: boolean): string | null;
export declare function parseReceipt(json: string): unknown;
