import { WriteSafetyError } from "../errors.ts";
import { deadline, retention } from "../time.ts";
import type { ClaimResult, StoreKey, WriteStore } from "../types.ts";
import { REDIS_CLAIM_LUA, REDIS_COMPLETE_LUA, REDIS_EXTEND_LEASE_LUA, REDIS_RELEASE_LUA } from "./redis-script.ts";
import { parseReceipt, serializeReceipt, sqlTimestamp } from "./sql-record.ts";

export { REDIS_CLAIM_LUA, REDIS_COMPLETE_LUA, REDIS_EXTEND_LEASE_LUA, REDIS_RELEASE_LUA } from "./redis-script.ts";

const DEFAULT_KEY_PREFIX = "mcp-writes:";

/** Adapt node-redis with nodeRedisClient(redis) or ioredis with ioRedisClient(redis). */
export interface RedisEvalClient {
  eval(script: string, keys: string[], args: string[]): Promise<unknown>;
}

/** Minimal shape of a node-redis client's eval method. */
export interface NodeRedisLike {
  eval(script: string, options: { keys: string[]; arguments: string[] }): Promise<unknown>;
}

/** Minimal shape of an ioredis client's eval method. */
export interface IoRedisLike {
  eval(script: string, numkeys: number, ...args: string[]): Promise<unknown>;
}

/** Wrap a node-redis client for createRedisStore. */
export function nodeRedisClient(client: NodeRedisLike): RedisEvalClient {
  return {
    eval: (script, keys, args) => client.eval(script, { keys, arguments: args }),
  };
}

/** Wrap an ioredis client for createRedisStore. */
export function ioRedisClient(client: IoRedisLike): RedisEvalClient {
  return {
    eval: (script, keys, args) => client.eval(script, keys.length, ...keys, ...args),
  };
}

export interface RedisStoreOptions {
  client: RedisEvalClient;
  keyPrefix?: string;
}

export function buildRedisStoreKey(prefix: string, key: StoreKey): string {
  const fields = [key.scope, key.operation, key.idempotencyKey].map((field) =>
    encodeURIComponent(field).replace(/[!'()*]/g, (char) =>
      `%${char.charCodeAt(0).toString(16).toUpperCase()}`),
  );
  return prefix + fields.join(":");
}

function malformed(): never {
  throw new WriteSafetyError("store_error", "Redis returned an invalid write record.");
}

function parseClaim(raw: unknown): ClaimResult {
  if (!Array.isArray(raw)) return malformed();
  const fields: unknown[] = raw;
  if (!fields.every((value) => typeof value === "string")) return malformed();
  const [kind, now, hash, created, ...rest] = fields;
  if (kind === "claimed" && fields.length === 2) {
    if (now === "1") return { outcome: "claimed", tookOverExpiredLease: true };
    if (now === "0") return { outcome: "claimed" };
    return malformed();
  }
  if (!hash) return malformed();
  const nowMs = sqlTimestamp(now);
  const createdAtMs = sqlTimestamp(created);
  if (kind === "in_progress" && rest.length === 2 && rest[0]) {
    const leaseExpiresAtMs = sqlTimestamp(rest[1]);
    if (leaseExpiresAtMs <= createdAtMs) return malformed();
    return {
      outcome: "in_progress", nowMs,
      record: { status: "in_progress", inputHash: hash, createdAtMs, claimToken: rest[0], leaseExpiresAtMs },
    };
  }
  if (kind === "existing" && rest.length === 5) {
    const [completed, expires, retainUntil, marker, receipt] = rest;
    const completedAtMs = sqlTimestamp(completed);
    const expiresAtMs = sqlTimestamp(expires);
    const retainUntilMs = sqlTimestamp(retainUntil);
    if (expiresAtMs <= completedAtMs || retainUntilMs < expiresAtMs ||
      (marker !== "0" && marker !== "1") || (marker === "0" && !receipt) ||
      (marker === "1" && receipt !== "")) return malformed();
    return {
      outcome: "existing", nowMs,
      record: {
        status: "succeeded", inputHash: hash, createdAtMs, completedAtMs, expiresAtMs, retainUntilMs,
        receipt: marker === "0" && receipt ? parseReceipt(receipt) : null,
        ...(marker === "1" ? { replayUnavailable: true } : {}),
      },
    };
  }
  return malformed();
}

export function createRedisStore(options: RedisStoreOptions): WriteStore {
  const prefix = options.keyPrefix ?? DEFAULT_KEY_PREFIX;

  async function run<T>(script: string, key: StoreKey, args: string[], decode: (result: unknown) => T): Promise<T> {
    try {
      return decode(await options.client.eval(script, [buildRedisStoreKey(prefix, key)], args));
    } catch (cause) {
      throw new WriteSafetyError("store_error", "Redis write store operation failed.", { cause });
    }
  }

  function flag(value: unknown): boolean {
    if (value === 0 || value === "0") return false;
    if (value === 1 || value === "1") return true;
    return malformed();
  }

  return {
    async claim(input) {
      deadline(input.nowMs ?? Date.now(), input.leaseMs, "leaseMs");
      return run(REDIS_CLAIM_LUA, input, [
        input.claimToken, String(input.nowMs ?? ""), String(input.leaseMs), input.inputHash,
      ], parseClaim);
    },

    async complete(input) {
      const retain = retention(input.ttlMs, input.spentKeyRetentionMs);
      deadline(input.nowMs ?? Date.now(), retain, "spentKeyRetentionMs");
      const receipt = serializeReceipt(input.receipt, input.replayUnavailable);
      const updated = await run(REDIS_COMPLETE_LUA, input, [
        input.claimToken, String(input.nowMs ?? ""), String(input.ttlMs), String(retain),
        input.replayUnavailable ? "1" : "0", receipt ?? "",
      ], flag);
      return { updated };
    },

    async release(input) {
      return { released: await run(REDIS_RELEASE_LUA, input, [input.claimToken], flag) };
    },

    async extendLease(input) {
      deadline(input.nowMs ?? Date.now(), input.leaseMs, "leaseMs");
      return run(REDIS_EXTEND_LEASE_LUA, input, [
        input.claimToken, String(input.nowMs ?? ""), String(input.leaseMs),
      ], flag);
    },
  };
}
