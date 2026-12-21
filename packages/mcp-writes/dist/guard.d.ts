import type { WriteGuard, WriteGuardOptions } from "./types.ts";
export declare const DEFAULT_SCOPE = "default";
export declare const EXPIRED_RECEIPT_MESSAGE: string;
export declare const OUTCOME_UNKNOWN_MESSAGE: string;
export declare const CONFLICT_MESSAGE: string;
export declare function defaultGenerateId(prefix: string): string;
export declare function assertReceiptHooks(project: unknown, resolve: unknown): void;
export declare function createWriteGuard(guardOptions: WriteGuardOptions): WriteGuard;
