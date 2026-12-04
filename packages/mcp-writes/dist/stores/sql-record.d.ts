import type { ClaimResult, StuckWriteRecord } from "../types.ts";
export declare function parseStuckLimit(limit?: number): number;
export declare function sqlStuckRecord(row: Record<string, unknown>): StuckWriteRecord;
export declare function sqlTimestamp(value: unknown): number;
export declare function sqlClaimRecord(row: Record<string, unknown>, nowMs: number): ClaimResult;
export declare function serializeReceipt(receipt: unknown, unavailable?: boolean): string | null;
export declare function parseReceipt(json: string): unknown;
