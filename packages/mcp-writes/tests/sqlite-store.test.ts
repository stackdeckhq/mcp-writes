import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, test } from "vitest";
import { createWriteGuard, isWriteSafetyError } from "../src/index.ts";
import { POSTGRES_SCHEMA_SQL } from "../src/stores/postgres.ts";
import { SQLITE_SCHEMA_SQL, createSqliteStore } from "../src/stores/sqlite.ts";
import { verifyWriteSafetyStore } from "../src/testing.ts";

test("versioned SQL matches both default schemas", () => {
  for (const [dialect, schema] of [["postgres", POSTGRES_SCHEMA_SQL], ["sqlite", SQLITE_SCHEMA_SQL]]) {
    const sql = ["0001_init", "0002_stuck_partial_index"].map(name =>
      readFileSync(new URL(`../../../migrations/${dialect}/${name}.sql`, import.meta.url), "utf8")
        .replace(/^--.*$/gm, "").trim());
    assert.equal(sql.join("\n"), schema);
  }
});

describe("SQLite store (node:sqlite)", () => {
  test("listStuck reads the partial index in order without sorting", async () => {
    const db = new DatabaseSync(":memory:");
    try {
      let plan = "";
      const store = createSqliteStore({ db: {
        exec: (sql) => { db.exec(sql); },
        prepare(sql) {
          if (sql.includes("ORDER BY")) {
            plan = db.prepare("EXPLAIN QUERY PLAN " + sql).all(1, 100).map(row => row["detail"]).join("\n");
          }
          return db.prepare(sql);
        },
      } });
      db.exec(store.schemaSql);
      await store.listStuck({ nowMs: 1 });
      assert.match(plan, /USING INDEX mcp_write_receipts_stuck_idx/);
      assert.doesNotMatch(plan, /TEMP B-TREE/);
      assert.match(store.schemaSql, /retain_until_idx/);
    } finally {
      db.close();
    }
  });

  test("refuses a different input after a lease expires", async () => {
    const db = new DatabaseSync(":memory:");
    try {
      const store = createSqliteStore({ db });
      store.init();
      const key = { scope: "tenant", operation: "write", idempotencyKey: "bound" };
      await store.claim({ ...key, inputHash: "first", claimToken: "one", nowMs: 1, leaseMs: 5 });
      const conflict = await store.claim({ ...key, inputHash: "changed", claimToken: "two", nowMs: 6, leaseMs: 5 });
      assert.equal(conflict.outcome, "in_progress");
      assert.equal(conflict.record.inputHash, "first");
      const same = await store.claim({ ...key, inputHash: "first", claimToken: "three", nowMs: 6, leaseMs: 5 });
      assert.equal(same.outcome, "in_progress");
      assert.equal(same.record.claimToken, "one");
    } finally {
      db.close();
    }
  });

  test("a shared connection cannot complete a claim inside the application's transaction", async () => {
    const db = new DatabaseSync(":memory:");
    try {
      const store = createSqliteStore({ db });
      store.init();
      db.exec("CREATE TABLE app (value INTEGER)");
      const key = { scope: "tenant", operation: "write", idempotencyKey: "shared", claimToken: "one" };
      await store.claim({ ...key, inputHash: "first", nowMs: 1, leaseMs: 5 });
      db.exec("BEGIN; INSERT INTO app VALUES (1)");
      await assert.rejects(async () => store.complete({ ...key, nowMs: 2, ttlMs: 10, receipt: null }), { code: "store_error" });
      db.exec("ROLLBACK");
      assert.equal(db.prepare("SELECT value FROM app").get(), undefined);
      assert.equal((await store.claim({ ...key, inputHash: "first", nowMs: 3, leaseMs: 5 })).outcome, "in_progress");
    } finally {
      db.close();
    }
  });
  test("passes full verifyWriteSafetyStore conformance suite", async () => {
    const report = await verifyWriteSafetyStore({
      createStore: () => {
        const db = new DatabaseSync(":memory:");
        const store = createSqliteStore({ db });
        store.init();
        return store;
      },
    });
    for (const check of report.checks) {
      assert.equal(check.passed, true, `SQLite check failed: ${check.name} (${check.error ?? ""})`);
    }
    assert.equal(report.passed, true);
  });

  test("persists receipts across separate connections to the same file", async () => {
    const dir = mkdtempSync(join(tmpdir(), "mcp-writes-sqlite-"));
    const dbPath = join(dir, "receipts.db");
    try {
      const db1 = new DatabaseSync(dbPath);
      const store1 = createSqliteStore({ db: db1 });
      store1.init();
      const guard1 = createWriteGuard({ store: store1, clock: () => 1_000 });
      const first = await guard1.execute({
        operation: "invoices.refund",
        scope: "ws_disk",
        idempotencyKey: "disk-key-1",
        input: { cents: 4200 },
        handler: () => ({ refundId: "re_disk_1" }),
      });
      assert.equal(first.dryRun, false);
      assert.equal(first.replay, false);
      db1.close();

      const db2 = new DatabaseSync(dbPath);
      const store2 = createSqliteStore({ db: db2 });
      store2.init();
      const guard2 = createWriteGuard({ store: store2, clock: () => 2_000 });
      const second = await guard2.execute({
        operation: "invoices.refund",
        scope: "ws_disk",
        idempotencyKey: "disk-key-1",
        input: { cents: 4200 },
        handler: () => {
          throw new Error("must replay from disk");
        },
      });
      assert.equal(second.dryRun, false);
      assert.equal(second.replay, true);
      assert.deepEqual(second.result, { refundId: "re_disk_1" });
      db2.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("rejects invalid table names", () => {
    const db = new DatabaseSync(":memory:");
    assert.throws(
      () =>
        createSqliteStore({
          db,
          tableName: "receipts; DROP TABLE users;--",
        }),
      (err: unknown) => isWriteSafetyError(err) && err.code === "validation",
    );
    db.close();
  });
});
