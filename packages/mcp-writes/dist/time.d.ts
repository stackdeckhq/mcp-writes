export declare const DEFAULT_TTL_MS = 86400000;
export declare const DEFAULT_SPENT_KEY_RETENTION_MS = 604800000;
export declare function timestamp(value: number, field?: string): number;
export declare function duration(value: number, field: string): number;
export declare function deadline(now: number, amount: number, field: string): number;
export declare function retention(ttlMs: number, spentKeyRetentionMs?: number): number;
