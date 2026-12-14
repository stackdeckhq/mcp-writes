import type { ReconcilableWriteStore, StoreKey, StoreRecord } from "../types.ts";
export interface MemoryWriteStore extends ReconcilableWriteStore {
    /** Number of stored records, useful in tests. */
    size(): number;
    /** Inspect a stored record by key, useful in tests. */
    peek(key: StoreKey): StoreRecord | undefined;
    /** Clear all stored records. */
    clear(): void;
    purgeExpired(beforeMs: number): number;
}
/**
 * In-memory atomic WriteStore for tests and single-process local MCP servers.
 * Not shared across processes or restarts.
 */
export declare function createMemoryStore(options?: {
    maxEntries?: number;
}): MemoryWriteStore;
