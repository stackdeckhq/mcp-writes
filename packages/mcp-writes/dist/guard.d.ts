import type { WriteGuard, WriteGuardOptions } from "./types.ts";
export declare const EXPIRED_RECEIPT_MESSAGE: string;
export declare function assertReceiptHooks(project: unknown, resolve: unknown): void;
export declare function createWriteGuard(guardOptions: WriteGuardOptions): WriteGuard;
