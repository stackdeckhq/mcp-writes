import type { WriteStore } from "./types.ts";
export interface ConformanceCheckResult {
    name: string;
    passed: boolean;
    error?: string;
}
export interface VerifyWriteSafetyReport {
    passed: boolean;
    checks: ConformanceCheckResult[];
}
export interface VerifyStoreOptions {
    /** Factory returning a clean WriteStore instance for each check. */
    createStore: () => Promise<WriteStore> | WriteStore;
}
/**
 * Run the core write-safety conformance checks against any custom `WriteStore`.
 * Useful for verifying SQLite, Postgres, Redis, or custom production stores.
 */
export declare function verifyWriteSafetyStore(options: VerifyStoreOptions): Promise<VerifyWriteSafetyReport>;
