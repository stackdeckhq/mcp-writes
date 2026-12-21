import assert from "node:assert/strict";
import { test } from "vitest";
import { createWriteGuard, isWriteSafetyError, WriteSafetyError } from "../src/index.ts";
import type { DefaultWriteReceipt } from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";
import { DEFAULT_SPENT_KEY_RETENTION_MS, DEFAULT_TTL_MS } from "../src/time.ts";

const recovery = { operation: "op", scope: "tenant", input: "private", idempotencyKey: "key", handler: () => true };

test("recovery retries completion with fresh timestamps and long TTL", async () => {
  const memory = createMemoryStore();
  const times: number[] = [];
  let now = 1;
  const guard = createWriteGuard({ completionRetryDelaysMs: [0, 1, 1, 1], clock: () => now++, store: {
    ...memory, async complete(input) {
      assert.ok(input.nowMs !== undefined);
      times.push(input.nowMs);
      if (times.length < 4) throw new Error("offline");
      return memory.complete(input);
    },
  } });
  await guard.execute({ ...recovery, ttlMs: 800_000_000 });
  assert.equal(new Set(times).size, 4);
  assert.equal((await guard.execute(recovery)).replay, true);
});

test("recovery preserves handler cause on marker failure", async () => {
  const failure = new Error("private");
  const guard = createWriteGuard({ completionRetryDelaysMs: [0], store: {
    ...createMemoryStore(), complete: () => Promise.reject(new Error("offline")),
  } });
  await assert.rejects(guard.execute({ ...recovery, handler: () => { throw failure; } }),
    (e) => isWriteSafetyError(e) && e.code === "outcome_unknown" && e.cause === failure);
});

test("recovery isolates events and preserves approval outages", async () => {
  const events: string[] = [];
  const failure = new Error("private");
  const guard = createWriteGuard({ store: createMemoryStore(), onEvent(event) {
    events.push(event.type);
    if (JSON.stringify(event).includes("private")) events.push("leak");
    return Promise.reject(failure);
  } });
  for (const check of [() => { throw failure; }, () => ({ status: "required" as const })]) {
    await assert.rejects(guard.execute({ ...recovery, approval: { check, request: () => Promise.reject(failure) } }),
      (e) => isWriteSafetyError(e) && e.code === "store_error" && e.retryable && e.cause === failure);
  }
  await guard.execute(recovery);
  await guard.execute(recovery);
  await assert.rejects(guard.execute({ ...recovery, input: "different" }));
  await guard.execute({ ...recovery, dryRun: true, preview: () => true });
  assert.deepEqual(events, ["claim", "release", "store_error", "claim", "release", "store_error",
    "claim", "complete", "replay", "conflict", "dry_run"]);
});

test("recovery reports guard decisions and keeps typed approval errors", async () => {
  let now = 1;
  const events: string[] = [];
  const guard = createWriteGuard({ store: createMemoryStore(), clock: () => now, onEvent(event) {
    events.push(event.type);
    throw new Error("observer");
  } });
  const denied = new WriteSafetyError("forbidden", "denied");
  await assert.rejects(guard.execute({ ...recovery, approval: {
    check: () => { throw denied; }, request: () => assert.fail(),
  } }), (error) => error === denied);
  await assert.rejects(guard.execute({ ...recovery, approval: {
    check: () => ({ status: "pending", approvalId: "pending" }), request: () => assert.fail(),
  } }), { code: "approval_required" });
  await assert.rejects(guard.execute({ ...recovery, handler: () => { throw new Error("failed"); } }));
  await assert.rejects(guard.execute(recovery), { code: "replay_unavailable" });
  const other = { ...recovery, idempotencyKey: "other", ttlMs: 1 };
  await guard.execute({ ...other, handler: async () => {
    await assert.rejects(guard.execute(other), { code: "in_progress" });
    return true;
  } });
  now++;
  await assert.rejects(guard.execute(other), { code: "expired" });
  assert.deepEqual(events, ["claim", "release", "forbidden", "claim", "release", "approval_required",
    "claim", "outcome_unknown", "replay_unavailable", "in_progress", "claim", "complete", "expired"]);
});

async function strandedWrite(idempotencyKey: string) {
  const store = createMemoryStore();
  const guard = createWriteGuard({ store });
  const call = { ...recovery, idempotencyKey };
  await assert.rejects(guard.execute({ ...call, handler: () => { throw new Error("timeout"); } }), { code: "outcome_unknown" });
  await assert.rejects(guard.execute(call), { code: "replay_unavailable" });
  const [stuck] = await store.listStuck({ scope: "tenant", operation: "op" });
  assert.ok(stuck);
  const { scope, operation, inputHash, revision } = stuck;
  const complete = (receipt: unknown) =>
    store.reconcile({ action: "complete", scope, operation, idempotencyKey, inputHash, revision, receipt });
  return { guard, call, complete };
}

test("recovery: reconcile complete with the default receipt envelope restores replay", async () => {
  const { guard, call, complete } = await strandedWrite("envelope");
  const receipt: DefaultWriteReceipt<{ refund: string }> = { kind: "write_receipt", version: 1, value: { refund: "re_1" } };
  assert.equal((await complete(receipt)).updated, true);
  let runs = 0;
  const outcome = await guard.execute({ ...call, handler: () => { runs++; return { refund: "re_2" }; } });
  assert.equal(runs, 0);
  assert.equal(outcome.replay, true);
  assert.deepEqual(outcome.result, { refund: "re_1" });
});

test("recovery: a placeholder receipt keeps the key spent but replay stays unavailable", async () => {
  const { guard, call, complete } = await strandedWrite("placeholder");
  assert.equal((await complete(null)).updated, true);
  await assert.rejects(guard.execute({ ...call, handler: () => assert.fail("must not run") }), { code: "replay_unavailable" });
});

test("recovery: a placeholder receipt follows the receipt TTL, then expires, then frees the key after retention", async () => {
  let now = 1_000;
  const store = createMemoryStore();
  const guard = createWriteGuard({ store, clock: () => now });
  const call = { ...recovery, idempotencyKey: "placeholder-lifecycle" };
  await assert.rejects(guard.execute({ ...call, handler: () => { throw new Error("timeout"); } }), { code: "outcome_unknown" });
  const [stuck] = await store.listStuck({ scope: "tenant", operation: "op", nowMs: now });
  assert.ok(stuck);
  const { scope, operation, inputHash, revision } = stuck;
  const reconciledAt = now;
  assert.equal((await store.reconcile({
    action: "complete", scope, operation, idempotencyKey: call.idempotencyKey, inputHash, revision, receipt: null, nowMs: reconciledAt,
  })).updated, true);
  let runs = 0;
  const retry = () => guard.execute({ ...call, handler: () => { runs++; return true; } });
  now = reconciledAt + DEFAULT_TTL_MS - 1;
  await assert.rejects(retry(), { code: "replay_unavailable" });
  now = reconciledAt + DEFAULT_TTL_MS;
  await assert.rejects(retry(), { code: "expired" });
  now = reconciledAt + DEFAULT_SPENT_KEY_RETENTION_MS - 1;
  await assert.rejects(retry(), { code: "expired" });
  assert.equal(runs, 0);
  now = reconciledAt + DEFAULT_SPENT_KEY_RETENTION_MS;
  assert.equal((await retry()).replay, false);
  assert.equal(runs, 1);
});
