import { snapshotJson } from "../canonical.ts";
import { deadline, retention, timestamp } from "../time.ts";
import type {
  ClaimInput,
  ClaimResult,
  CompleteInput,
  CompleteResult,
  ExtendLeaseInput,
  ReleaseInput,
  ReleaseResult,
  StoreKey,
  StoreRecord,
  WriteStore,
} from "../types.ts";

export interface MemoryWriteStore extends WriteStore {
  /** Number of stored records, useful in tests. */
  size(): number;
  /** Inspect a stored record by key, useful in tests. */
  peek(key: StoreKey): StoreRecord | undefined;
  /** Clear all stored records. */
  clear(): void;
  purgeExpired(beforeMs: number): number;
}

function makeCompositeKey(key: StoreKey): string {
  return JSON.stringify([key.scope, key.operation, key.idempotencyKey]);
}

function cloneRecord<T>(value: T): T {
  return structuredClone(value);
}

/**
 * In-memory atomic WriteStore for tests and single-process local MCP servers.
 * Not shared across processes or restarts.
 */
export function createMemoryStore(): MemoryWriteStore {
  const records = new Map<string, StoreRecord>();
  const completedTokens = new Map<string, string>();

  return {
    claim(input: ClaimInput): Promise<ClaimResult> {
      const composite = makeCompositeKey(input);
      const now = timestamp(input.nowMs ?? Date.now());
      const leaseExpiresAtMs = deadline(now, input.leaseMs, "leaseMs");
      let existing = records.get(composite);

      if (existing?.status === "succeeded" && !existing.replayUnavailable && now >= (existing.retainUntilMs ?? existing.expiresAtMs)) {
        completedTokens.delete(composite);
        existing = undefined;
      }
      if (!existing) {
        records.set(composite, {
          status: "in_progress",
          claimToken: input.claimToken,
          inputHash: input.inputHash,
          createdAtMs: now,
          leaseExpiresAtMs,
        });
        return Promise.resolve({ outcome: "claimed" });
      }

      if (existing.status === "succeeded") {
        return Promise.resolve({
          outcome: "existing",
          record: cloneRecord(existing), nowMs: now,
        });
      }

      return Promise.resolve({
        outcome: "in_progress",
        record: cloneRecord(existing), nowMs: now,
      });
    },

    complete(input: CompleteInput): Promise<CompleteResult> {
      const composite = makeCompositeKey(input);
      const existing = records.get(composite);
      const now = timestamp(input.nowMs ?? Date.now());
      const expiresAtMs = deadline(now, input.ttlMs, "ttlMs");
      const retainUntilMs = deadline(now, retention(input.ttlMs, input.spentKeyRetentionMs), "spentKeyRetentionMs");
      if (existing?.status === "succeeded") {
        return Promise.resolve({ updated: completedTokens.get(composite) === input.claimToken });
      }
      if (
        !existing ||
        existing.claimToken !== input.claimToken
      ) {
        return Promise.resolve({ updated: false });
      }

      records.set(composite, {
        status: "succeeded",
        inputHash: existing.inputHash,
        receipt: input.replayUnavailable ? null : cloneRecord(snapshotJson(input.receipt)),
        ...(input.replayUnavailable ? { replayUnavailable: true } : {}),
        createdAtMs: existing.createdAtMs,
        completedAtMs: now,
        expiresAtMs,
        retainUntilMs,
      });
      completedTokens.set(composite, input.claimToken);
      return Promise.resolve({ updated: true });
    },

    extendLease(input: ExtendLeaseInput): Promise<boolean> {
      const composite = makeCompositeKey(input);
      const existing = records.get(composite);
      const now = timestamp(input.nowMs ?? Date.now());
      const expires = deadline(now, input.leaseMs, "leaseMs");
      if (existing?.status !== "in_progress" || existing.claimToken !== input.claimToken || existing.leaseExpiresAtMs <= now) {
        return Promise.resolve(false);
      }
      existing.leaseExpiresAtMs = Math.max(existing.leaseExpiresAtMs, expires);
      return Promise.resolve(true);
    },

    release(input: ReleaseInput): Promise<ReleaseResult> {
      const composite = makeCompositeKey(input);
      const existing = records.get(composite);
      if (
        !existing ||
        existing.status !== "in_progress" ||
        existing.claimToken !== input.claimToken
      ) {
        return Promise.resolve({ released: false });
      }
      records.delete(composite);
      return Promise.resolve({ released: true });
    },

    size(): number {
      return records.size;
    },

    peek(key: StoreKey): StoreRecord | undefined {
      const found = records.get(makeCompositeKey(key));
      return found ? cloneRecord(found) : undefined;
    },

    clear(): void {
      records.clear();
      completedTokens.clear();
    },

    purgeExpired(beforeMs: number): number {
      timestamp(beforeMs, "beforeMs");
      let deleted = 0;
      for (const [key, record] of records) {
        if (record.status === "succeeded" && !record.replayUnavailable && (record.retainUntilMs ?? record.expiresAtMs) <= beforeMs) {
          records.delete(key);
          completedTokens.delete(key);
          deleted += 1;
        }
      }
      return deleted;
    },
  };
}
