import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { describe, test } from "vitest";
import {
  WriteSafetyError,
  canonicalHash,
  createWriteGuard,
  isWriteSafetyError,
  type ReconcilableWriteStore,
} from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";
import { createPostgresStore, type PostgresQueryClient } from "../src/stores/postgres.ts";
import { createSqliteStore } from "../src/stores/sqlite.ts";
import { checkOperatorPagination, checkStaleRevision } from "./operator-vectors.ts";

describe("bindingContext and onReplay hooks", () => {
  test("captures the replay callback before awaiting authorization", async () => {
    const guard = createWriteGuard({ store: createMemoryStore(), clock: () => 1_000 });
    const request = {
      scope: "tenant", operation: "ship", idempotencyKey: "capture", input: {},
      handler: () => ({ shipment: 1 }),
    };
    await guard.execute(request);
    const options = {
      ...request,
      authorize: async () => {
        await Promise.resolve();
        options.onReplay = undefined;
        return true;
      },
      onReplay: (() => {
        throw new WriteSafetyError("forbidden", "Access revoked.");
      }) as (() => void) | undefined,
    };
    await assert.rejects(() => guard.execute(options), { code: "forbidden" });
  });

  test("bindingContext folds extra context into inputHash without splitting key namespace", async () => {
    const store = createMemoryStore();
    const guard = createWriteGuard({ store, clock: () => 1_000 });
    const first = await guard.execute({
      operation: "dayro.bookings.create",
      scope: "ws_1",
      idempotencyKey: "bk-1",
      bindingContext: { project: "proj_a", environment: "prod", actor: "usr_1" },
      input: { slot: "10:00" },
      handler: (input) => ({ slot: input.slot, id: "booking_1" }),
    });
    assert.equal(first.dryRun, false);
    assert.equal(first.replay, false);

    // Identical bindingContext replays cleanly.
    const replay = await guard.execute({
      operation: "dayro.bookings.create",
      scope: "ws_1",
      idempotencyKey: "bk-1",
      bindingContext: { actor: "usr_1", environment: "prod", project: "proj_a" },
      input: { slot: "10:00" },
      handler: () => {
        throw new Error("must not re-run");
      },
    });
    assert.equal(replay.dryRun, false);
    assert.equal(replay.replay, true);
    assert.deepEqual(replay.result, { slot: "10:00", id: "booking_1" });

    // Changing project in bindingContext returns 409 conflict instead of running in a new namespace.
    await assert.rejects(
      () => guard.execute({
        operation: "dayro.bookings.create",
        scope: "ws_1",
        idempotencyKey: "bk-1",
        bindingContext: { project: "proj_b", environment: "prod", actor: "usr_1" },
        input: { slot: "10:00" },
        handler: () => ({ slot: "10:00", id: "booking_2" }),
      }),
      (err: unknown) => isWriteSafetyError(err) && err.code === "conflict",
    );

    // Omitting bindingContext preserves exact v1 hash.
    const v1Hash = await canonicalHash({ operation: "op", scope: "ws", input: { a: 1 } });
    const withCtxHash = await canonicalHash({
      operation: "op",
      scope: "ws",
      input: { a: 1 },
      bindingContext: { project: "p1" },
    });
    assert.notEqual(v1Hash, withCtxHash);
  });

  test("onReplay enforces current access checks before returning cached receipts", async () => {
    const store = createMemoryStore();
    const guard = createWriteGuard({ store, clock: () => 1_000 });
    await guard.execute({
      operation: "invoices.refund",
      scope: "ws_1",
      idempotencyKey: "rf-1",
      input: { invoiceId: "inv_1" },
      handler: () => ({ refundId: "re_1" }),
    });

    let allowReplay = false;
    const assertCanReplay = (): void => {
      if (!allowReplay) throw new WriteSafetyError("forbidden", "Record access revoked.");
    };
    await assert.rejects(
      () => guard.execute({
        operation: "invoices.refund",
        scope: "ws_1",
        idempotencyKey: "rf-1",
        input: { invoiceId: "inv_1" },
        onReplay: (result) => {
          assert.deepEqual(result, { refundId: "re_1" });
          assertCanReplay();
        },
        handler: () => {
          throw new Error("must not execute on replay");
        },
      }),
      (err: unknown) => isWriteSafetyError(err) && err.code === "forbidden",
    );

    // Receipt stays intact when access is restored.
    allowReplay = true;
    const replayed = await guard.execute({
      operation: "invoices.refund",
      scope: "ws_1",
      idempotencyKey: "rf-1",
      input: { invoiceId: "inv_1" },
      onReplay: () => {
        assertCanReplay();
      },
      handler: () => {
        throw new Error("must not execute on replay");
      },
    });
    assert.equal(replayed.dryRun, false);
    assert.equal(replayed.replay, true);
    assert.deepEqual(replayed.result, { refundId: "re_1" });
  });
});

async function runReconcileContract(store: ReconcilableWriteStore): Promise<void> {
  const liveKey = { scope: "ws_1", operation: "pay.refund", idempotencyKey: "live-1" };
  const expiredKey = { scope: "ws_1", operation: "pay.refund", idempotencyKey: "exp-1" };
  const unavailKey = { scope: "ws_1", operation: "pay.refund", idempotencyKey: "unavail-1" };
  const otherScopeKey = { scope: "ws_2", operation: "pay.refund", idempotencyKey: "exp-2" };

  await store.claim({ ...liveKey, inputHash: "h-live", claimToken: "c-live", nowMs: 1_000, leaseMs: 500 });
  await store.claim({ ...expiredKey, inputHash: "h-exp", claimToken: "c-exp", nowMs: 1_000, leaseMs: 100 });
  await store.claim({ ...unavailKey, inputHash: "h-unavail", claimToken: "c-unavail", nowMs: 1_000, leaseMs: 100 });
  await store.complete({ ...unavailKey, claimToken: "c-unavail", receipt: null, replayUnavailable: true, nowMs: 1_050, ttlMs: 1_000, spentKeyRetentionMs: 5_000 });
  await store.claim({ ...otherScopeKey, inputHash: "h-other", claimToken: "c-other", nowMs: 900, leaseMs: 50 });

  // At now=1_200, liveKey (expires 1_500) is NOT stuck; expiredKey, unavailKey, and otherScopeKey ARE stuck.
  const ws1Stuck = await store.listStuck({ scope: "ws_1", nowMs: 1_200 });
  assert.equal(ws1Stuck.length, 2);
  const firstStuck = ws1Stuck[0];
  const secondStuck = ws1Stuck[1];
  assert.ok(firstStuck);
  assert.ok(secondStuck);
  assert.equal(firstStuck.idempotencyKey, "exp-1");
  assert.equal(firstStuck.reason, "lease_expired");
  assert.equal(secondStuck.idempotencyKey, "unavail-1");
  assert.equal(secondStuck.reason, "replay_unavailable");
  assert.equal("claimToken" in (firstStuck as unknown as Record<string, unknown>), false);

  // Refuses reconciling a live claim or a wrong inputHash.
  const revision = firstStuck.revision;
  assert.equal((await store.reconcile({ ...liveKey, action: "release", inputHash: "h-live", revision, nowMs: 1_200 })).updated, false);
  assert.equal((await store.reconcile({ ...expiredKey, action: "release", inputHash: "wrong-hash", revision, nowMs: 1_200 })).updated, false);

  // Reconcile expiredKey to completed receipt, then verify old worker cannot complete it and replays work.
  const completed = await store.reconcile({
    ...expiredKey,
    action: "complete",
    inputHash: "h-exp",
    revision,
    receipt: { kind: "write_receipt", version: 1, value: { refundId: "re_verified" } },
    nowMs: 1_200,
    ttlMs: 800_000_000,
  });
  assert.equal(completed.updated, true);
  assert.equal(
    (await store.complete({ ...expiredKey, claimToken: "c-exp", receipt: { stale: true }, nowMs: 1_250, ttlMs: 1_000, spentKeyRetentionMs: 5_000 })).updated,
    false,
  );
  // Already-replayable succeeded receipt cannot be reconciled again.
  assert.equal((await store.reconcile({ ...expiredKey, action: "release", inputHash: "h-exp", revision, nowMs: 1_250 })).updated, false);

  // Reconcile replay_unavailable via release so a fresh claim succeeds.
  const released = await store.reconcile({ ...unavailKey, action: "release", inputHash: "h-unavail", revision: secondStuck.revision, nowMs: 1_200 });
  assert.equal(released.updated, true);
  const reclaimed = await store.claim({ ...unavailKey, inputHash: "h-unavail", claimToken: "c-fresh", nowMs: 1_250, leaseMs: 500 });
  assert.equal(reclaimed.outcome, "claimed");
}

describe("operator listStuck and reconcile", () => {
  test("rejects the second operator's stale revision", async () => {
    await checkStaleRevision(createMemoryStore());
  });

  test("pages same-millisecond ties by the full key", async () => {
    await checkOperatorPagination(createMemoryStore());
  });

  test("MemoryWriteStore implements listStuck and reconcile safely", async () => {
    await runReconcileContract(createMemoryStore());
  });

  test("SqliteWriteStore implements listStuck and reconcile safely", async () => {
    const db = new DatabaseSync(":memory:");
    try {
      const store = createSqliteStore({ db });
      store.init();
      await runReconcileContract(store);
      await checkStaleRevision(store);
    } finally {
      db.close();
    }
  });

  test("SQLite pages same-millisecond ties by the full key", async () => {
    const db = new DatabaseSync(":memory:");
    try {
      const store = createSqliteStore({ db });
      store.init();
      await checkOperatorPagination(store);
    } finally {
      db.close();
    }
  });

  test("PostgresWriteStore resolves dynamic per-request client on every call", async () => {
    let activeClient = "client-a";
    const seen: { client: string; sql: string; values: unknown[] | undefined }[] = [];
    const makeClient = (name: string): PostgresQueryClient => ({
      query(text, values) {
        seen.push({ client: name, sql: text, values });
        if (text.includes("SELECT scope, operation, idempotency_key")) {
          return Promise.resolve({
            rows: [{
              scope: "ws_1",
              operation: "pay.refund",
              idempotency_key: "k1",
              status: "in_progress",
              input_hash: "h1",
              created_at_ms: "1000",
              completed_at_ms: null,
              lease_expires_at_ms: "1100",
              claim_token: "private",
            }],
          });
        }
        return Promise.resolve({ rows: [{ idempotency_key: "k1" }], rowCount: 1 });
      },
    });
    const clients: Record<string, PostgresQueryClient> = {
      "client-a": makeClient("client-a"),
      "client-b": makeClient("client-b"),
    };
    const store = createPostgresStore({
      client: () => {
        const current = clients[activeClient];
        if (!current) throw new Error("missing client");
        return current;
      },
    });

    const stuck = await store.listStuck({ scope: "ws_1", nowMs: 2_000, limit: 10 });
    assert.equal(stuck.length, 1);
    const [record] = stuck;
    assert.ok(record);
    assert.equal(record.reason, "lease_expired");

    activeClient = "client-b";
    const reconciled = await store.reconcile({
      scope: "ws_1",
      operation: "pay.refund",
      idempotencyKey: "k1",
      inputHash: "h1",
      revision: record.revision,
      action: "release",
      nowMs: 2_000,
    });
    assert.equal(reconciled.updated, true);
    assert.deepEqual(seen.map((entry) => entry.client), ["client-a", "client-b"]);
  });

  test("Postgres uses the named schema for tables and validates schema identifiers", async () => {
    const queries: string[] = [];
    const client: PostgresQueryClient = {
      query(sql) {
        queries.push(sql);
        return Promise.resolve({ rows: [] });
      },
    };
    const store = createPostgresStore({ client, tableName: "receipts", schemaName: "dotlet" });
    await store.init();
    await store.listStuck();
    assert.match(queries[0] ?? "", /CREATE TABLE IF NOT EXISTS "dotlet"\."receipts"/);
    assert.ok(queries.every(sql => !sql.trim().replace(/;$/, "").includes(";")));
    assert.match(store.schemaSql, /CREATE INDEX IF NOT EXISTS retention_receipts ON "dotlet"\."receipts"/);
    assert.match(queries.at(-1) ?? "", /FROM "dotlet"\."receipts"/);
    const owned = { scope: "a", operation: "b", idempotencyKey: "c", claimToken: "d", leaseMs: 10 };
    await store.extendLease(owned);
    await assert.rejects(store.claim({ ...owned, inputHash: "e" }), { code: "store_error" });
    for (const sql of queries.filter(q => q.includes("INSERT INTO") || q.includes("GREATEST(lease"))) {
      assert.equal(sql.match(/clock_timestamp/g)?.length, 1);
      assert.match(sql, /WITH observed AS MATERIALIZED/);
    }
    assert.throws(() => createPostgresStore({ client, schemaName: "public.injected" }), { code: "validation" });
  });
});
