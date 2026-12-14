import assert from "node:assert/strict";
import { test } from "vitest";
import { createWriteGuard } from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";

const req = { scope: "a", operation: "op", idempotencyKey: "k", input: "é", handler: () => true };

test("count UTF-8 bytes and repeated nodes before claiming", async () => {
  const store = createMemoryStore();
  let dag: unknown = null;
  for (let i = 0; i < 12; i++) dag = [dag, dag];
  const guard = createWriteGuard({ store, maxInputNodes: 16 });
  await assert.rejects(guard.execute({ ...req, input: dag }), { code: "validation" });
  await assert.rejects(createWriteGuard({ store, maxInputBytes: 3 }).execute(req), { code: "validation" });
  assert.equal(store.size(), 0);
  await createWriteGuard({ store, maxInputBytes: 4 }).execute(req);
});

test("receipt bounds seal the key after success", async () => {
  for (const limits of [{ maxReceiptNodes: 3 }, { maxReceiptBytes: 3 }]) {
    const store = createMemoryStore({ maxEntries: 1 });
    const guard = createWriteGuard({ store, ...limits });
    let calls = 0;
    const hooks = limits.maxReceiptBytes ? { projectReceipt: () => "é", resolveReceipt: () => true } : {};
    for (let i = 0; i < 2; i++) {
      await assert.rejects(guard.execute({ ...req, ...hooks, handler: () => ++calls > 0 }), { code: "replay_unavailable" });
    }
    assert.equal(calls, 1);
    assert.equal((await store.listStuck()).length, 1);
    await assert.rejects(guard.execute({ ...req, idempotencyKey: "other" }), { code: "store_error" });
  }
});

test("capacity protects expired leases and spent keys until retention ends", async () => {
  const store = createMemoryStore({ maxEntries: 1 });
  const claim = { ...req, claimToken: "a", inputHash: "h", leaseMs: 1, nowMs: 1 };
  const next = { ...claim, idempotencyKey: "other", nowMs: 5 };
  await store.claim(claim);
  await assert.rejects(async () => store.claim(next), { code: "store_error" });
  assert.equal((await store.claim(claim)).outcome, "in_progress");
  await store.complete({ ...claim, ttlMs: 1, spentKeyRetentionMs: 5, receipt: null });
  await assert.rejects(async () => store.claim(next), { code: "store_error" });
  assert.equal((await store.claim({ ...next, nowMs: 6 })).outcome, "claimed");
});
