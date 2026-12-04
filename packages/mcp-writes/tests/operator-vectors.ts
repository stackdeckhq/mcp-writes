import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import type { ReconcilableWriteStore, ReconcileInput, StoreKey } from "../src/index.ts";

type CursorKey = [string, string, string];

const vectors = JSON.parse(readFileSync(new URL("../../../conformance/operator-replay.json", import.meta.url), "utf8")) as {
  staleRevision: StoreKey & {
    inputHash: string; createdAtMs: number; leaseMs: number;
    claimTokens: [string, string]; expectedStaleUpdates: [boolean, boolean];
  };
  invalidReconcile: ({ code: string; omitRevision?: boolean; revision?: string } & Record<string, unknown>)[];
  pagination: {
    createdAtMs: number; leaseMs: number; limit: number; claims: CursorKey[];
    expectedPages: CursorKey[][]; invalidCursors: string[];
    bulk: { scope: string; operation: string; count: number; limit: number };
  };
};

export async function checkStaleRevision(store: ReconcilableWriteStore): Promise<void> {
  const { createdAtMs, leaseMs, claimTokens, expectedStaleUpdates, ...keyAndHash } = vectors.staleRevision;
  const claim = { ...keyAndHash, nowMs: createdAtMs, leaseMs };
  const query = { scope: claim.scope, operation: claim.operation, nowMs: createdAtMs + leaseMs };
  assert.equal((await store.claim({ ...claim, claimToken: claimTokens[0] })).outcome, "claimed");
  const [first] = await store.listStuck(query);
  assert.ok(first);
  // Both operators see the same revision before either acts.
  const [secondOperator] = await store.listStuck(query);
  assert.deepEqual(secondOperator, first);
  assert.equal((await store.reconcile({ ...keyAndHash, action: "release", revision: first.revision, nowMs: query.nowMs })).updated, true);
  assert.equal((await store.claim({ ...claim, claimToken: claimTokens[1] })).outcome, "claimed");
  const [newAttempt] = await store.listStuck(query);
  assert.ok(newAttempt);
  const stale = { ...keyAndHash, revision: first.revision, nowMs: query.nowMs };
  assert.deepEqual([
    (await store.reconcile({ ...stale, action: "release" })).updated,
    (await store.reconcile({ ...stale, action: "complete", receipt: null })).updated,
  ], expectedStaleUpdates);
  assert.notEqual(newAttempt.revision, first.revision);
  for (const [record, token] of [[first, claimTokens[0]], [newAttempt, claimTokens[1]]] as const) {
    assert.equal(JSON.stringify(record).includes(token), false);
  }
  assert.deepEqual(await store.listStuck(query), [newAttempt]);
  for (const { code, omitRevision, ...invalid } of vectors.invalidReconcile) {
    const supplied = omitRevision ? {} : { revision: newAttempt.revision };
    const input = { ...keyAndHash, nowMs: query.nowMs, ...supplied, ...invalid } as ReconcileInput;
    await assert.rejects(async () => store.reconcile(input), { code });
    assert.deepEqual(await store.listStuck(query), [newAttempt]);
  }
  assert.equal((await store.reconcile({ ...stale, revision: newAttempt.revision, action: "complete", receipt: null })).updated, true);
}

export async function checkOperatorPagination(store: ReconcilableWriteStore): Promise<void> {
  const { createdAtMs, leaseMs, limit, claims, expectedPages, invalidCursors, bulk } = vectors.pagination;
  for (const [scope, operation, idempotencyKey] of claims) {
    assert.equal((await store.claim({
      scope, operation, idempotencyKey, inputHash: "page", claimToken: "owner", nowMs: createdAtMs, leaseMs,
    })).outcome, "claimed");
  }
  const nowMs = createdAtMs + leaseMs;
  let cursor: string | undefined;
  for (const expected of expectedPages) {
    const page = await store.listStuck({ nowMs, limit, cursor });
    assert.deepEqual(page.map(({ scope, operation, idempotencyKey }) => [scope, operation, idempotencyKey]), expected);
    cursor = page.at(-1)?.cursor;
    assert.ok(cursor);
  }
  assert.deepEqual(await store.listStuck({ nowMs, limit, cursor }), []);
  for (const invalid of invalidCursors) {
    await assert.rejects(async () => store.listStuck({ nowMs, cursor: invalid }), { code: "validation" });
  }

  const bulkQuery = { scope: bulk.scope, operation: bulk.operation, nowMs, limit: bulk.limit };
  const keys = Array.from({ length: bulk.count }, (_, index) => String(index).padStart(4, "0"));
  for (const idempotencyKey of keys.toReversed()) {
    assert.equal((await store.claim({
      ...bulkQuery, idempotencyKey, inputHash: "page", claimToken: "owner", nowMs: createdAtMs, leaseMs,
    })).outcome, "claimed");
  }
  const firstPage = await store.listStuck(bulkQuery);
  assert.deepEqual(firstPage.map((row) => row.idempotencyKey), keys.slice(0, bulk.limit));
  cursor = firstPage.at(-1)?.cursor;
  assert.ok(cursor);
  const lastPage = await store.listStuck({ ...bulkQuery, cursor });
  assert.deepEqual(lastPage.map((row) => row.idempotencyKey), keys.slice(bulk.limit));
  cursor = lastPage.at(-1)?.cursor;
  assert.ok(cursor);
  assert.deepEqual(await store.listStuck({ ...bulkQuery, cursor }), []);
}
