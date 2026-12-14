import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Pool } from "pg";
import type { PoolClient } from "pg";
import { createClient } from "redis";
import { test } from "vitest";
import { canonicalHash, createWriteGuard } from "../src/index.ts";
import type { StoreKey, WriteStore } from "../src/index.ts";
import { createPostgresStore } from "../src/stores/postgres.ts";
import { buildRedisStoreKey, createRedisStore, ioRedisClient, nodeRedisClient } from "../src/stores/redis.ts";
import { verifyWriteSafetyStore } from "../src/testing.ts";
import { checkOperatorPagination, checkStaleRevision } from "./operator-vectors.ts";

const PG_URL = process.env["MCP_WRITES_POSTGRES_URL"];
const REDIS_URL = process.env["MCP_WRITES_REDIS_URL"];
const PYTHON = process.env["MCP_WRITES_PYTHON"];
const execute = promisify(execFile);
const pythonReplay = fileURLToPath(new URL("../../mcp-writes-py/tests/python_replay.py", import.meta.url));

const vectors = JSON.parse(readFileSync(new URL("../../../conformance/redis-keys.json", import.meta.url), "utf8")) as {
  cases: { prefix: string; scope: string; operation: string; key: string; expected: string }[];
};

test.each(vectors.cases)("Redis key vector $expected", ({ prefix, scope, operation, key, expected }) => {
  assert.equal(buildRedisStoreKey(prefix, { scope, operation, idempotencyKey: key }), expected);
});

test("nodeRedisClient and ioRedisClient adapt eval signatures without runtime dependencies", async () => {
  const calls: unknown[] = [];
  const nodeWrapped = nodeRedisClient({
    eval: (script, options) => {
      calls.push({ kind: "node", script, options });
      return Promise.resolve("ok-node");
    },
  });
  assert.equal(await nodeWrapped.eval("return 1", ["k1"], ["a1", "a2"]), "ok-node");

  const ioWrapped = ioRedisClient({
    eval: (script, numkeys, ...rest) => {
      calls.push({ kind: "io", script, numkeys, rest });
      return Promise.resolve("ok-io");
    },
  });
  assert.equal(await ioWrapped.eval("return 2", ["k1", "k2"], ["a1"]), "ok-io");

  assert.deepEqual(calls, [
    { kind: "node", script: "return 1", options: { keys: ["k1"], arguments: ["a1", "a2"] } },
    { kind: "io", script: "return 2", numkeys: 2, rest: ["k1", "k2", "a1"] },
  ]);
});

const key: StoreKey = { scope: "tenant:é 😀", operation: "refund!", idempotencyKey: "receipt!" };

async function checkServerClock(store: WriteStore) {
  const before = Date.now();
  await store.claim({ ...key, inputHash: "bound", claimToken: "server-clock", leaseMs: 60_000 });
  const busy = await store.claim({ ...key, inputHash: "bound", claimToken: "caller", leaseMs: 10 });
  assert.equal(busy.outcome, "in_progress");
  assert.ok(busy.record.createdAtMs >= before - 1_000 && busy.record.createdAtMs <= Date.now() + 1_000);
  assert.ok((busy.nowMs ?? 0) >= busy.record.createdAtMs);
  assert.equal(await store.extendLease({ ...key, claimToken: "server-clock", leaseMs: 120_000 }), true);
  assert.equal(await store.extendLease({ ...key, claimToken: "caller", leaseMs: 120_000 }), false);
  assert.equal((await store.release({ ...key, claimToken: "server-clock" })).released, true);
}

async function checkRetention(store: WriteStore, purge?: (before: number) => number | Promise<number>) {
  let now = 100;
  const guard = createWriteGuard({ store, clock: () => now, defaultLeaseMs: 10, defaultTtlMs: 20, defaultSpentKeyRetentionMs: 1_000 });
  const options = { ...key, input: { cents: 20 }, handler: () => "receipt" };
  const abandoned = { ...key, idempotencyKey: "abandoned" };
  await store.claim({ ...abandoned, inputHash: "first", claimToken: "old", nowMs: 60, leaseMs: 10 });
  const mismatch = await store.claim({ ...abandoned, inputHash: "different", claimToken: "bad", nowMs: now, leaseMs: 10 });
  assert.equal(mismatch.outcome, "in_progress");
  assert.equal(mismatch.record.inputHash, "first");
  const same = await store.claim({ ...abandoned, inputHash: "first", claimToken: "new", nowMs: now, leaseMs: 10 });
  assert.equal(same.outcome, "in_progress");
  assert.equal(same.record.claimToken, "old");
  assert.equal((await store.release({ ...abandoned, claimToken: "new" })).released, false);
  assert.equal((await store.release({ ...abandoned, claimToken: "old" })).released, true);

  assert.equal((await guard.execute(options)).replay, false);
  now = 121;
  await assert.rejects(guard.execute(options), { code: "expired" });
  if (purge) assert.equal(await purge(1_099), 0);
  now = 1_099;
  await assert.rejects(guard.execute(options), { code: "expired" });
  now = 1_100;
  if (purge) assert.equal(await purge(now), 1);
  assert.equal((await guard.execute(options)).replay, false);
  const uncertain = { ...options, idempotencyKey: "uncertain", handler: () => { throw new Error("provider timeout"); } };
  await assert.rejects(guard.execute(uncertain), { code: "outcome_unknown", retryable: false });
  now += 1_001;
  if (purge) assert.equal(await purge(now), 1);
  await assert.rejects(guard.execute({ ...uncertain, handler: () => assert.fail("wrote twice") }), { code: "replay_unavailable" });
}

async function crossLanguageReplay(store: WriteStore, backend: "postgres" | "redis", namespace: string) {
  if (!PYTHON) throw new Error("MCP_WRITES_PYTHON must point to the integration Python environment.");
  const guard = createWriteGuard({ store });
  const bindingContext = { tenant: { region: "eu", id: 17 }, claims: [null, "refunds"] };
  const values = [null, "null", "refund_1", [], { cents: 9007199254740991, list: [] }];
  for (const [index, value] of values.entries()) {
    const options = {
      ...key, idempotencyKey: `refund!${index}`, input: { index, name: "返金" },
      bindingContext,
      handler: () => value, projectReceipt: () => value, resolveReceipt: (receipt: unknown) => receipt,
    };
    assert.equal((await guard.execute(options)).replay, false);
    assert.deepEqual((await guard.execute(options)).replay, true);
  }
  await assert.rejects(guard.execute({
    ...key, idempotencyKey: "marker!", input: { index: -1, name: "返金" },
    bindingContext,
    handler: () => "private result",
    projectReceipt: () => { throw new Error("private projection error"); },
    resolveReceipt: () => "unreachable",
  }), { code: "replay_unavailable" });
  const { stdout } = await execute(PYTHON, ["-B", pythonReplay, backend, namespace, JSON.stringify(values)]);
  const python = JSON.parse(stdout) as { replayed: number; terminalMarker: boolean; writtenHashes: string[] };
  assert.equal(python.replayed, values.length);
  assert.equal(python.terminalMarker, true);
  for (const [index, value] of values.entries()) {
    const options = {
      ...key, idempotencyKey: `python!${index}`, input: { index, name: "返金" }, bindingContext,
      handler: () => assert.fail("TypeScript attempted to execute a Python write"),
      projectReceipt: () => assert.fail("TypeScript attempted to project a Python write"),
      resolveReceipt: (receipt: unknown) => receipt,
    };
    const replayed = await guard.execute(options);
    assert.equal(replayed.dryRun, false);
    assert.equal(replayed.replay, true);
    assert.deepEqual(replayed.result, value);
    assert.equal(replayed.inputHash, python.writtenHashes[index]);
    await assert.rejects(guard.execute({ ...options, bindingContext: null }), { code: "conflict" });
  }
}

test.skipIf(!PG_URL)("Postgres real SQL passes conformance, clock, ownership, retention and purge", async () => {
  const pool = new Pool({ connectionString: PG_URL });
  const table = `pg_${randomUUID().replaceAll("-", "")}`;
  const store = createPostgresStore({ client: pool, tableName: table });
  try {
    await store.init();
    await pool.query(`INSERT INTO ${table} (scope, operation, idempotency_key, status, input_hash, receipt_json, created_at_ms)
      SELECT 'plan', 'write', n::text, 'succeeded', 'h', '{}'::jsonb, n FROM generate_series(1, 2000) n`);
    await pool.query(`ANALYZE ${table}`);
    const explain = createPostgresStore({ tableName: table, client: {
      async query(sql, values) {
        const plan = await pool.query("EXPLAIN " + sql, values);
        assert.ok(JSON.stringify(plan.rows).includes("stuck_" + table), JSON.stringify(plan.rows));
        return { rows: [] };
      },
    } });
    await explain.listStuck();
    await checkServerClock(store);
    await checkRetention(store, (before) => store.purgeExpired(before));
    const report = await verifyWriteSafetyStore({ createStore: () => store });
    assert.deepEqual(report.checks.filter(({ passed }) => !passed), []);
    const index = await pool.query("SELECT indexdef FROM pg_indexes WHERE tablename = $1", [table]);
    assert.ok(index.rows.some((row: { indexdef: string }) => row.indexdef.includes("(expires_at_ms)")));
  } finally {
    await pool.query(`DROP TABLE IF EXISTS ${table}`);
    await pool.end();
  }
});

test.skipIf(!PG_URL || !PYTHON)("Postgres TypeScript and Python cross-replay bound receipts in both directions", async () => {
  const pool = new Pool({ connectionString: PG_URL });
  const table = `pg_${randomUUID().replaceAll("-", "")}`;
  const store = createPostgresStore({ client: pool, tableName: table });
  try {
    await store.init();
    await crossLanguageReplay(store, "postgres", table);
  } finally {
    await pool.query(`DROP TABLE IF EXISTS ${table}`);
    await pool.end();
  }
});

test.skipIf(!PG_URL)("Postgres request resolver and forced RLS isolate tenant receipt operations", async () => {
  const pool = new Pool({ connectionString: PG_URL });
  const suffix = randomUUID().replaceAll("-", "");
  const table = `pg_rls_${suffix}`;
  const role = `mcp_role_${suffix}`;
  const admin = createPostgresStore({ client: pool, tableName: table });
  const requestClient = new AsyncLocalStorage<PoolClient>();
  const store = createPostgresStore({
    tableName: table,
    client: () => {
      const client = requestClient.getStore();
      assert.ok(client, "a request connection is required");
      return Promise.resolve(client);
    },
  });
  const guard = createWriteGuard({ store, clock: () => 200 });
  const binding = { operation: "ship", scope: "tenant_b", input: { id: 7 }, bindingContext: { region: "eu" } };
  const completeKey = { operation: binding.operation, scope: binding.scope, idempotencyKey: "complete" };
  const releaseKey = { ...completeKey, idempotencyKey: "release" };
  const inputHash = await canonicalHash(binding);
  const receipt = { kind: "write_receipt", version: 1, value: "shipped" };
  const executeB = () => guard.execute({
    ...binding, idempotencyKey: completeKey.idempotencyKey,
    handler: () => assert.fail("the handler must never run while checking replay"),
  });

  async function asTenant(tenant: string | undefined, work: (client: PoolClient) => Promise<void>) {
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await client.query(`SET LOCAL ROLE ${role}`);
      if (tenant !== undefined) await client.query("SELECT set_config('mcp_writes.tenant', $1, true)", [tenant]);
      await requestClient.run(client, () => work(client));
      await client.query("COMMIT");
    } finally {
      try {
        await client.query("ROLLBACK");
      } finally {
        client.release();
      }
    }
  }

  try {
    await admin.init();
    await pool.query(`CREATE ROLE ${role} NOLOGIN NOSUPERUSER NOBYPASSRLS;
      GRANT SELECT, INSERT, UPDATE, DELETE ON ${table} TO ${role};
      ALTER TABLE ${table} ENABLE ROW LEVEL SECURITY;
      ALTER TABLE ${table} FORCE ROW LEVEL SECURITY;
      CREATE POLICY tenant_receipts ON ${table} TO ${role}
      USING (scope = NULLIF(current_setting('mcp_writes.tenant', true), ''))
      WITH CHECK (scope = NULLIF(current_setting('mcp_writes.tenant', true), ''))`);

    await asTenant("tenant_b", async (client) => {
      const identity = await client.query(`SELECT r.rolsuper, r.rolbypassrls, c.relforcerowsecurity, c.relowner = r.oid AS owner
        FROM pg_roles r, pg_class c WHERE r.rolname = current_user AND c.oid = $1::regclass`, [table]);
      assert.deepEqual(identity.rows, [{ rolsuper: false, rolbypassrls: false, relforcerowsecurity: true, owner: false }]);
      assert.equal((await store.claim({ ...completeKey, inputHash, claimToken: "old", leaseMs: 50, nowMs: 100 })).outcome, "claimed");
      assert.equal((await store.claim({ ...releaseKey, inputHash, claimToken: "marker", leaseMs: 50, nowMs: 101 })).outcome, "claimed");
      assert.equal((await store.complete({ ...releaseKey, claimToken: "marker", receipt: null,
        replayUnavailable: true, ttlMs: 1_000, nowMs: 120 })).updated, true);
    });
    const [expired, unavailable] = await admin.listStuck({ scope: "tenant_b", nowMs: 200 });
    assert.ok(expired);
    assert.ok(unavailable);
    const complete = { ...completeKey, inputHash, revision: expired.revision, action: "complete" as const, receipt, nowMs: 200 };
    const release = { ...releaseKey, inputHash, revision: unavailable.revision, action: "release" as const, nowMs: 200 };
    await asTenant("tenant_a", async () => {
      assert.equal((await store.claim({ ...completeKey, scope: "tenant_a", inputHash,
        claimToken: "tenant-a", leaseMs: 50, nowMs: 100 })).outcome, "claimed");
      assert.deepEqual((await store.listStuck({ nowMs: 200 })).map((row) => row.scope), ["tenant_a"]);
      assert.deepEqual(await store.listStuck({ scope: "tenant_b", nowMs: 200 }), []);
      assert.equal((await store.reconcile(complete)).updated, false);
      assert.equal((await store.reconcile(release)).updated, false);
    });
    await asTenant("tenant_b", async () => {
      assert.deepEqual((await store.listStuck({ nowMs: 200 })).map((row) => [row.idempotencyKey, row.reason]),
        [["complete", "lease_expired"], ["release", "replay_unavailable"]]);
      assert.equal((await store.reconcile({ ...complete, inputHash: "wrong" })).updated, false);
      assert.equal((await store.reconcile(complete)).updated, true);
      assert.equal((await store.complete({ ...completeKey, claimToken: "old", receipt: "stale", ttlMs: 1_000, nowMs: 210 })).updated, false);
      assert.equal((await store.reconcile(release)).updated, true);
      assert.deepEqual(await store.listStuck({ nowMs: 200 }), []);
      assert.equal((await store.claim({ ...releaseKey, inputHash, claimToken: "fresh", leaseMs: 50, nowMs: 200 })).outcome, "claimed");
      const replay = await executeB();
      assert.equal(replay.dryRun, false);
      assert.equal(replay.replay, true);
      assert.equal(replay.result, "shipped");
    });
    await asTenant("tenant_a", async () => {
      await assert.rejects(executeB, { code: "store_error" });
    });
    await asTenant(undefined, async () => {
      assert.deepEqual(await store.listStuck({ nowMs: 300 }), []);
      assert.equal((await store.reconcile({ ...release, nowMs: 300 })).updated, false);
      await assert.rejects(executeB, { code: "store_error" });
    });
    await asTenant(undefined, async () => {
      const fresh = { ...releaseKey, idempotencyKey: "missing-tenant" };
      await assert.rejects(store.claim({ ...fresh, inputHash, claimToken: "missing", leaseMs: 50 }), { code: "42501" });
    });
  } finally {
    try {
      await pool.query(`DROP TABLE IF EXISTS ${table}; DROP ROLE IF EXISTS ${role}`);
    } finally {
      await pool.end();
    }
  }
});

test.skipIf(!PG_URL)("Postgres reconciles revisions and pages keys across separate same-named schema tables", async () => {
  assert.ok(PG_URL);
  const pool = new Pool({ connectionString: PG_URL });
  const suffix = randomUUID().replaceAll("-", "");
  const schemas = [`ts_a_${suffix}`, `ts_b_${suffix}`] as const;
  const [first, second] = schemas.map((schemaName) => createPostgresStore({ client: pool, schemaName, tableName: "receipts" }));
  assert.ok(first);
  assert.ok(second);
  try {
    for (const schema of schemas) await pool.query(`CREATE SCHEMA ${schema}`);
    await first.init();
    await second.init();
    await checkStaleRevision(first);
    assert.deepEqual(await second.listStuck({ nowMs: 200 }), []);
    await checkOperatorPagination(second);
    assert.deepEqual(await first.listStuck({ nowMs: 200 }), []);
    for (const schema of schemas) {
      const indexes = await pool.query("SELECT indexname FROM pg_indexes WHERE schemaname = $1 ORDER BY indexname", [schema]);
      assert.deepEqual(indexes.rows.map((row: { indexname: string }) => row.indexname),
        ["expiry_receipts", "receipts_pkey", "retention_receipts", "stuck_receipts"]);
    }
  } finally {
    try {
      for (const schema of schemas) await pool.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally {
      await pool.end();
    }
  }
});

type LiveRedis = Pick<ReturnType<typeof createClient>, "pTTL" | "del" | "hSet" | "hGetAll">;

async function withRedis(run: (store: WriteStore, client: LiveRedis, prefix: string) => Promise<void>) {
  assert.ok(REDIS_URL);
  const client = createClient({ url: REDIS_URL });
  const prefix = `mcp-writes-test:${randomUUID()}:`;
  await client.connect();
  try {
    const store = createRedisStore({ keyPrefix: prefix, client: nodeRedisClient(client) });
    await run(store, client, prefix);
  } finally {
    const keys = await client.keys(`${prefix}*`);
    if (keys.length) await client.del(keys);
    await client.quit();
  }
}

test.skipIf(!REDIS_URL)("Redis real Lua validates records and passes conformance, clock, ownership and retention", async () => {
  await withRedis(async (store, client, prefix) => {
    await checkServerClock(store);
    await checkRetention(store);
    const redisKey = buildRedisStoreKey(prefix, key);
    const ttl = await client.pTTL(redisKey);
    assert.ok(ttl > 20 && ttl <= 1_000);
    const report = await verifyWriteSafetyStore({ createStore: () => store });
    assert.deepEqual(report.checks.filter(({ passed }) => !passed), []);
    for (const fields of [
      { status: "bogus", claimToken: "a", inputHash: "x", createdAtMs: "1" },
      { status: "in_progress", claimToken: "a", inputHash: "x", createdAtMs: "1" },
      { status: "succeeded", claimToken: "a", inputHash: "x", createdAtMs: "1", completedAtMs: "2",
        expiresAtMs: "4", retainUntilMs: "6", replayUnavailable: "0" },
    ]) {
      await client.del(redisKey);
      await client.hSet(redisKey, fields);
      await assert.rejects(store.claim({ ...key, claimToken: "b", inputHash: "x", leaseMs: 10, nowMs: 20 }),
        { code: "store_error" });
      await assert.rejects(store.release({ ...key, claimToken: "a" }), { code: "store_error" });
      assert.deepEqual({ ...await client.hGetAll(redisKey) }, fields);
    }
  });
});

test.skipIf(!REDIS_URL || !PYTHON)("Redis TypeScript and Python cross-replay bound receipts in both directions", async () => {
  await withRedis(async (store, _client, prefix) => crossLanguageReplay(store, "redis", prefix));
});
