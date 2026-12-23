import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { createPool } from "mysql2/promise";
import { test } from "vitest";
import { createWriteGuard } from "../src/index.ts";
import { createMysqlStore, mysql2Client, mysqlSchemaSql, MYSQL_SCHEMA_SQL } from "../src/stores/mysql.ts";
import { verifyWriteSafetyStore } from "../src/testing.ts";
import { checkOperatorPagination, checkStaleRevision } from "./operator-vectors.ts";

const key = { scope: "tenant", operation: "ship", idempotencyKey: "a" };
const claim = { ...key, inputHash: "hash", claimToken: "Owner", nowMs: 100, leaseMs: 10 };

function mock(...results: (number | object[])[]) {
  const calls: { sql: string; params: unknown[] }[] = [];
  let resolutions = 0;
  const db = mysql2Client({
    execute(sql, params) {
      calls.push({ sql, params });
      const result = results.shift();
      assert.notEqual(result, undefined);
      return Promise.resolve<[unknown, unknown]>([typeof result === "number" ? { affectedRows: result } : result, []]);
    },
  });
  const store = createMysqlStore({ client: () => { resolutions++; return Promise.resolve(db); } });
  return { calls, store, resolutions: () => resolutions };
}

test("MySQL migration is one statement and quotes validated identifiers", async () => {
  const { calls, store } = mock(0);
  await store.init();
  assert.deepEqual(calls, [{ sql: MYSQL_SCHEMA_SQL, params: [] }]);
  assert.equal(MYSQL_SCHEMA_SQL, readFileSync(new URL("../../../migrations/mysql/0001_init.sql", import.meta.url), "utf8"));
  assert.ok(mysqlSchemaSql("order", "select").includes("`select`.`order`"));
  for (const bad of ["", "x\n", "db.table", "1a", "X", "a".repeat(64)]) {
    assert.throws(() => mysqlSchemaSql(bad));
    assert.throws(() => mysqlSchemaSql("ok", bad));
  }
  const client = mysql2Client({ query() { return Promise.resolve<[unknown, unknown]>([[{ x: 1 }], []]); } });
  assert.deepEqual((await client.query("SELECT 1 AS x", [])).rows, [{ x: 1 }]);
  await assert.rejects(store.claim({ ...claim, scope: "x".repeat(192) }), { code: "validation" });
  await assert.rejects(store.claim({ ...claim, operation: "ship " }), { code: "validation" });
});

test("MySQL retries a concurrent deletion with one client and one time sample", async () => {
  const { store, calls, resolutions } = mock([{ now_ms: "100" }], 0, [], 1,
    [{ status: "in_progress", claim_token: "Owner", input_hash: "hash", created_at_ms: "100", lease_expires_at_ms: "110" }]);
  assert.equal((await store.claim({ ...claim, nowMs: undefined })).outcome, "claimed");
  assert.equal(resolutions(), 1);
  assert.match(calls[0]?.sql ?? "", /UTC_TIMESTAMP\(3\)/);
  assert.deepEqual(calls[1]?.params.slice(-2), [100, 110]);
  assert.match(calls[2]?.sql ?? "", /FOR SHARE/);
  assert.deepEqual(calls[1], calls[3]);
});

test("MySQL does not treat a duplicate reported as one row as a claim", async () => {
  const own = { status: "in_progress", claim_token: "Owner", input_hash: "hash", created_at_ms: 100, lease_expires_at_ms: 110 };
  const spent = { status: "succeeded", receipt_json: "{}", completed_at_ms: 100, expires_at_ms: 200, retain_until_ms: 300 };
  for (const [affected, change, outcome] of [
    [0, {}, "in_progress"],
    [1, { claim_token: "Other" }, "in_progress"],
    [1, { created_at_ms: 99 }, "in_progress"],
    [1, { input_hash: "different" }, "in_progress"],
    [1, spent, "existing"],
  ] as const) {
    const { store, calls } = mock(affected, [{ ...own, ...change }]);
    assert.equal((await store.claim(claim)).outcome, outcome, JSON.stringify(change));
    assert.match(calls[0]?.sql ?? "", /ON DUPLICATE KEY UPDATE/);
  }
});

test("MySQL reclaims an expired key with a guarded update", async () => {
  const { store, calls } = mock(1, [{ status: "succeeded", claim_token: "Old", input_hash: "hash", receipt_json: "{}",
    created_at_ms: 1, completed_at_ms: 2, expires_at_ms: 3, retain_until_ms: 4 }], 1);
  assert.equal((await store.claim(claim)).outcome, "claimed");
  assert.match(calls[2]?.sql ?? "", /^UPDATE .*retain_until_ms <= \?$/s);
});

test("MySQL preserves unavailable markers, same-owner completion and live longer leases", async () => {
  const marker = { status: "succeeded", receipt_json: null, input_hash: "hash", created_at_ms: 1,
    completed_at_ms: 2, expires_at_ms: 3, retain_until_ms: 4 };
  const { store, calls } = mock(0, [marker], 0, [{}], 0, [{}], 1, 2);
  const existing = await store.claim(claim);
  assert.ok(existing.outcome === "existing" && existing.record.replayUnavailable);
  assert.ok((await store.complete({ ...claim, receipt: null, ttlMs: 5 })).updated);
  assert.equal(calls[2]?.params[0], "null");
  assert.ok(await store.extendLease(claim));
  assert.ok((await store.release(claim)).released);
  assert.equal(await store.purgeExpired(100), 2);
  assert.match(calls.at(-1)?.sql ?? "", /receipt_json IS NOT NULL/);
});

test("MySQL binds the binary cursor and compares the attempt revision in both mutations", async () => {
  const { store, calls } = mock([{ scope: "tenant", operation: "ship", idempotency_key: "a", status: "in_progress",
    input_hash: "hash", created_at_ms: 100, lease_expires_at_ms: 110, completed_at_ms: null, claim_token: "Owner" }], [], 0, 1);
  const [record] = await store.listStuck({ nowMs: 110 });
  assert.ok(record);
  await store.listStuck({ nowMs: 110, cursor: record.cursor });
  assert.deepEqual(calls[1]?.params, [110, 100, "tenant", "ship", "a"]);
  assert.equal((await store.reconcile({ ...claim, action: "release", revision: "rev1:" + "0".repeat(64) })).updated, false);
  assert.ok((await store.reconcile({ ...claim, action: "complete", revision: record.revision, receipt: null })).updated);
  for (const call of calls.slice(2)) assert.match(call.sql, /SHA2\(CONCAT/);
});

const url = process.env["MCP_WRITES_MYSQL_URL"];
test.skipIf(!url)("live MySQL conformance, concurrent claims and operator vectors", async () => {
  const pool = createPool(url ?? "");
  const client = mysql2Client(pool);
  const tables: string[] = [];
  async function createStore() {
    const tableName = "writes_" + randomUUID().replaceAll("-", "");
    const store = createMysqlStore({ client, tableName });
    await store.init();
    tables.push(tableName);
    return store;
  }
  try {
    const report = await verifyWriteSafetyStore({ createStore });
    assert.ok(report.passed, JSON.stringify(report.checks));
    await checkStaleRevision(await createStore());
    await checkOperatorPagination(await createStore());
    const store = await createStore();
    const tableName = tables.at(-1);
    assert.ok(tableName);
    const connection = await pool.getConnection();
    try {
      await connection.beginTransaction();
      const tx = createMysqlStore({ client: () => mysql2Client(connection), tableName });
      assert.equal((await tx.claim(claim)).outcome, "claimed");
      assert.ok((await tx.complete({ ...claim, receipt: "temporary", ttlMs: 1 })).updated);
    } finally {
      await connection.rollback();
      connection.release();
    }
    const results = await Promise.all([claim, { ...claim, claimToken: "other" }].map(input => store.claim(input)));
    assert.deepEqual(results.map(r => r.outcome).sort(), ["claimed", "in_progress"]);
    const owner = results[0]?.outcome === "claimed" ? "Owner" : "other";
    assert.equal((await store.release({ ...key, claimToken: owner + " " })).released, false);
    assert.ok((await store.complete({ ...claim, claimToken: owner, receipt: null, ttlMs: 1, spentKeyRetentionMs: 2 })).updated);
    assert.equal((await store.claim({ ...claim, nowMs: 102 })).outcome, "claimed");
    assert.ok(await store.extendLease({ ...claim, nowMs: 103 }));
    assert.ok((await store.release(claim)).released);
    assert.equal((await store.claim(claim)).outcome, "claimed");
    assert.ok((await store.complete({ ...claim, receipt: null, replayUnavailable: true, ttlMs: 1, spentKeyRetentionMs: 2 })).updated);
    assert.equal(await store.purgeExpired(105), 0);
    assert.equal((await store.claim({ ...claim, nowMs: 105 })).outcome, "existing");
    const [marker] = await store.listStuck({ nowMs: 105 });
    assert.ok(marker);
    assert.ok((await store.reconcile({ ...claim, action: "release", revision: marker.revision, nowMs: 105 })).updated);
    assert.equal((await store.claim({ ...claim, nowMs: undefined })).outcome, "claimed");

    // 10 concurrent caller-owned transactions per burst.
    const txTable = tableName;
    const bizTable = "biz_" + randomUUID().replaceAll("-", "");
    await pool.query(`CREATE TABLE ${bizTable} (id INT AUTO_INCREMENT PRIMARY KEY, tag VARCHAR(64) NOT NULL)`);
    tables.push(bizTable);
    const runTxBurst = (idemKey: (idx: number) => string, isolation: string) => Promise.all(Array.from({ length: 10 }, async (_, idx) => {
      const conn = await pool.getConnection();
      try {
        await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolation}`);
        await conn.beginTransaction();
        const txStore = createMysqlStore({ client: () => mysql2Client(conn), tableName: txTable });
        const guard = createWriteGuard({ store: txStore });
        const out = await guard.execute({
          operation: "order.create",
          scope: "tenant",
          idempotencyKey: idemKey(idx),
          input: { sku: "abc" },
          handler: async () => {
            await conn.query(`INSERT INTO ${bizTable} (tag) VALUES (?)`, [`w${idx}`]);
            return { id: randomUUID() };
          },
        });
        await conn.commit();
        return out;
      } catch (err) {
        await conn.rollback().catch(() => {});
        throw err;
      } finally {
        conn.release();
      }
    }));
    // SERIALIZABLE turns a plain SELECT into a locking read, so a claim must not probe for a missing key first.
    let writes = 0;
    for (const isolation of ["REPEATABLE READ", "READ COMMITTED", "SERIALIZABLE"]) {
      const sharedKey = isolation.replace(" ", "-");
      const check = async (label: string, idemKey: (idx: number) => string, created: number) => {
        const burst = await runTxBurst(idemKey, isolation);
        assert.equal(burst.filter(o => !o.dryRun && !o.replay).length, created, `${isolation} ${label}: created`);
        assert.equal(burst.filter(o => !o.dryRun && o.replay).length, 10 - created, `${isolation} ${label}: replayed`);
        writes += created;
        const [rows] = await pool.query(`SELECT COUNT(*) AS c FROM ${bizTable}`) as [{ c: number }[], unknown];
        assert.equal(Number(rows[0]?.c), writes, `${isolation} ${label}: business rows`);
        return [...new Set(burst.map(o => o.dryRun ? "" : o.result.id))];
      };
      const first = await check("new key", () => sharedKey, 1);
      assert.equal(first.length, 1, `${isolation}: one receipt for a new key`);
      assert.deepEqual(await check("finished key", () => sharedKey, 0), first);
      // Past spent-key retention, one transaction reclaims the key and the rest replay its new receipt.
      await pool.query(`UPDATE ${txTable} SET completed_at_ms = 1, expires_at_ms = 2, retain_until_ms = 3 WHERE idempotency_key = ?`, [sharedKey]);
      const reclaimed = await check("expired key", () => sharedKey, 1);
      assert.equal(reclaimed.length, 1, `${isolation}: one receipt for a reclaimed key`);
      assert.notDeepEqual(reclaimed, first, `${isolation}: no stale receipt`);
      await check("distinct new keys", idx => `${sharedKey}-${idx}`, 10);
    }
  } finally {
    try {
      for (const table of tables) await pool.query("DROP TABLE " + table);
    } finally { await pool.end(); }
  }
}, 30000);
