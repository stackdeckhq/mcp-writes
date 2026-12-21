/**
 * Demonstrates that a file-backed SQLite store survives a process restart:
 * commit a write, close the database, reopen it, retry with the same key,
 * and get the saved receipt back without running the handler again.
 *
 * Run: node examples/sqlite-restart/demo.ts
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { createWriteGuard } from "../../packages/mcp-writes/src/index.ts";
import { createSqliteStore } from "../../packages/mcp-writes/src/stores/sqlite.ts";

interface RefundInput {
  invoiceId: string;
  amountCents: number;
}

interface Refund {
  refundId: string;
  invoiceId: string;
  amountCents: number;
}

const dir = mkdtempSync(join(tmpdir(), "mcp-writes-sqlite-restart-"));
const path = join(dir, "writes.db");
let handlerRuns = 0;

/** Opens the database the way a fresh server process would on startup. */
function startServer() {
  const db = new DatabaseSync(path);
  db.exec("CREATE TABLE IF NOT EXISTS refunds (id TEXT PRIMARY KEY, invoice_id TEXT NOT NULL, amount_cents INTEGER NOT NULL)");
  const store = createSqliteStore({ db });
  store.init();
  const guard = createWriteGuard({ store });
  const refund = (idempotencyKey: string, input: RefundInput) => guard.execute<RefundInput, Refund>({
    operation: "invoices.refund",
    scope: "ws_demo",
    idempotencyKey,
    input,
    handler: ({ invoiceId, amountCents }) => {
      handlerRuns += 1;
      const refundId = `re_${handlerRuns}`;
      db.prepare("INSERT INTO refunds (id, invoice_id, amount_cents) VALUES (?, ?, ?)").run(refundId, invoiceId, amountCents);
      return { refundId, invoiceId, amountCents };
    },
  });
  return { db, refund };
}

try {
  const input = { invoiceId: "inv_42", amountCents: 1500 };

  const before = startServer();
  const first = await before.refund("refund-inv_42", input);
  assert.equal(first.replay, false);
  before.db.close();

  // Simulated restart: a new connection to the same file, with no state kept in memory.
  const after = startServer();
  const retry = await after.refund("refund-inv_42", input);
  assert.ok(!first.dryRun && !retry.dryRun);
  assert.equal(retry.replay, true);
  assert.deepEqual(retry.result, first.result);
  assert.equal(handlerRuns, 1);
  const { count } = after.db.prepare("SELECT COUNT(*) AS count FROM refunds").get() as { count: number };
  assert.equal(count, 1);
  after.db.close();

  console.log("sqlite-restart demo passed: the retry after a restart replayed the saved receipt and the handler ran once.");
} finally {
  rmSync(dir, { recursive: true, force: true });
}
