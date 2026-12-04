import type { ClaimResult } from "../types.ts";
export declare function sqlTimestamp(value: unknown): number;
export declare function sqlClaimRecord(row: Record<string, unknown>, nowMs: number): ClaimResult;
export declare function serializeReceipt(receipt: unknown, unavailable?: boolean): string | null;
export declare function parseReceipt(json: string): unknown;
