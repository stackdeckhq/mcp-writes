import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test } from "vitest";
import { createMemoryStore } from "../src/stores/memory.ts";
import { createPostgresStore } from "../src/stores/postgres.ts";
import { createRedisStore } from "../src/stores/redis.ts";
import { createSqliteStore } from "../src/stores/sqlite.ts";

const key = { scope: "tenant", operation: "write", idempotencyKey: "key" };
const claim = { ...key, claimToken: "owner", inputHash: "hash", nowMs: 1, leaseMs: 10 };
const receipts = ["1e400", '"\\ud800"', "[".repeat(129) + "null" + "]".repeat(129)];

test.each(receipts)("stores reject a corrupt receipt %#", async (receipt) => {
  const db = new DatabaseSync(":memory:");
  try {
    const sqlite = createSqliteStore({ db });
    sqlite.init();
    await sqlite.claim(claim);
    await sqlite.complete({ ...key, claimToken: "owner", nowMs: 2, ttlMs: 10, receipt: null });
    db.prepare("UPDATE mcp_write_receipts SET receipt_json = ?").run(receipt);

    const postgres = createPostgresStore({
      client: {
        query: (sql) => Promise.resolve({ rows: sql.startsWith("SELECT status") ? [{
          status: "succeeded", input_hash: "hash", receipt_json: receipt, now_ms: 3,
          created_at_ms: 1, completed_at_ms: 2, expires_at_ms: 12, retain_until_ms: 20,
        }] : [] }),
      },
    });
    const redis = createRedisStore({
      client: { eval: () => Promise.resolve(["existing", "3", "hash", "1", "2", "12", "20", "0", receipt]) },
    });
    for (const store of [sqlite, postgres, redis]) {
      await assert.rejects(store.claim({ ...claim, claimToken: "retry", nowMs: 3 }), { code: "store_error" });
    }
  } finally {
    db.close();
  }
});

test.each(receipts)("memory refuses to save an invalid receipt %#", async (receipt) => {
  const store = createMemoryStore();
  await store.claim(claim);
  await assert.rejects(async () => store.complete({
    ...key, claimToken: "owner", nowMs: 2, ttlMs: 10, receipt: JSON.parse(receipt) as unknown,
  }), { code: "validation" });
});
