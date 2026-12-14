import assert from "node:assert/strict";
import { test } from "vitest";
import { createWriteGuard, PreEffectError, type WriteStore } from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";
import { verifyWriteSafetyStore } from "../src/testing.ts";

test("memory store passes verifyWriteSafetyStore conformance checks", async () => {
  const report = await verifyWriteSafetyStore({
    createStore: () => createMemoryStore(),
  });
  for (const check of report.checks) {
    assert.equal(check.passed, true, `Check failed: ${check.name} (${check.error ?? ""})`);
  }
  assert.equal(report.passed, true);
  assert.ok(report.checks.length >= 7);
});

const request = { operation: "refund!", scope: "tenant:é 😀", idempotencyKey: "refund!", input: { cents: 10 } };

test.each([true, false])("completion failure never frees a spent claim (throw=%s)", async (throws) => {
  const memory = createMemoryStore();
  let completions = 0;
  const store: WriteStore = {
    ...memory,
    complete() {
      completions += 1;
      return throws ? Promise.reject(new Error("store offline")) : Promise.resolve({ updated: false });
    },
  };
  let now = 10;
  const guard = createWriteGuard({ store, clock: () => now, completionRetryDelaysMs: [0, 1, 1] });
  await assert.rejects(guard.execute({ ...request, handler: () => "result" }), {
    code: "outcome_unknown", httpStatus: 500, retryable: false,
    details: { reason: throws ? "completion_failed" : "lease_lost" },
  });
  assert.equal(completions, throws ? 3 : 1);
  assert.equal(memory.peek(request)?.status, "in_progress");
  now += 30_000;
  await assert.rejects(guard.execute({ ...request, handler: () => assert.fail("wrote twice") }), {
    code: "outcome_unknown", retryable: false, details: { reason: "lease_expired" },
  });
});

test("handler lease failure keeps the binding and an explicit pre-effect error releases", async () => {
  const memory = createMemoryStore();
  const guard = createWriteGuard({ store: {
    ...memory,
    extendLease: () => Promise.reject(new Error("store offline")),
  } });
  await assert.rejects(guard.execute({ ...request, handler: (_, ctx) => ctx.extendLease() }), {
    code: "outcome_unknown", httpStatus: 500, retryable: false,
  });
  await assert.rejects(guard.execute({ ...request, handler: () => assert.fail("wrote twice") }), { code: "replay_unavailable" });
  const fresh = { ...request, idempotencyKey: "pre-effect" };
  await assert.rejects(guard.execute({
    ...fresh, handler: () => { throw new PreEffectError("provider was never called"); },
  }), PreEffectError);
  assert.equal(memory.peek(fresh), undefined);
  assert.equal((await guard.execute({ ...fresh, handler: () => "done" })).replay, false);
  assert.equal((await guard.execute({ ...fresh, handler: () => assert.fail("wrote twice") })).replay, true);
});
