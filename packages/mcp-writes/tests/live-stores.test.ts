import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Pool } from "pg";
import { createClient } from "redis";
import { test } from "vitest";
import { createWriteGuard } from "../src/index.ts";
import type { StoreKey, WriteStore } from "../src/index.ts";
import { createPostgresStore } from "../src/stores/postgres.ts";
import { buildRedisStoreKey, createRedisStore, ioRedisClient, nodeRedisClient } from "../src/stores/redis.ts";
import { verifyWriteSafetyStore } from "../src/testing.ts";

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
  const values = [null, "null", "refund_1", [], { cents: 9007199254740991, list: [] }];
  for (const [index, value] of values.entries()) {
    const options = {
      ...key, idempotencyKey: `refund!${index}`, input: { index, name: "返金" },
      handler: () => value, projectReceipt: () => value, resolveReceipt: (receipt: unknown) => receipt,
    };
    assert.equal((await guard.execute(options)).replay, false);
    assert.deepEqual((await guard.execute(options)).replay, true);
  }
  await assert.rejects(guard.execute({
    ...key, idempotencyKey: "marker!", input: { index: -1, name: "返金" },
    handler: () => "private result",
    projectReceipt: () => { throw new Error("private projection error"); },
    resolveReceipt: () => "unreachable",
  }), { code: "replay_unavailable" });
  const { stdout } = await execute(PYTHON, ["-B", pythonReplay, backend, namespace, JSON.stringify(values)]);
  assert.equal(stdout.trim(), "verified 5 receipts and 1 terminal marker");
}

test.skipIf(!PG_URL)("Postgres real SQL passes conformance, clock, ownership, retention and purge", async () => {
  const pool = new Pool({ connectionString: PG_URL });
  const table = `pg_${randomUUID().replaceAll("-", "")}`;
  const store = createPostgresStore({ client: pool, tableName: table });
  try {
    await store.init();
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

test.skipIf(!PG_URL || !PYTHON)("Postgres TypeScript write replays in Python with exact JSON receipt types", async () => {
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

test.skipIf(!REDIS_URL || !PYTHON)("Redis TypeScript write replays in Python without altering opaque receipt text", async () => {
  await withRedis(async (store, _client, prefix) => crossLanguageReplay(store, "redis", prefix));
});
