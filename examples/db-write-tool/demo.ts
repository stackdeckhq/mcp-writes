/**
 * Demonstrates SQLite-backed durable receipts with compact receipt projection
 * so sensitive fields stay in the primary table instead of the receipt log.
 *
 * Run: node examples/db-write-tool/demo.ts
 */
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { createWriteGuard } from "../../packages/mcp-writes/src/index.ts";
import { createSqliteStore } from "../../packages/mcp-writes/src/stores/sqlite.ts";

const db = new DatabaseSync(":memory:");
db.exec(`CREATE TABLE tasks (
  id TEXT PRIMARY KEY,
  workspace_id TEXT NOT NULL,
  title TEXT NOT NULL,
  customer_note TEXT NOT NULL
);`);

const store = createSqliteStore({ db });
store.init();
const guard = createWriteGuard({ store });

let createdCount = 0;

interface TaskInput {
  title: string;
  customerNote: string;
}

interface TaskRecord {
  id: string;
  title: string;
  customerNote: string;
}

interface AuthenticatedCaller {
  workspaceId: string;
  canWriteTasks: boolean;
}

async function createTask(caller: AuthenticatedCaller, idempotencyKey: string, input: TaskInput) {
  return guard.execute<TaskInput, TaskRecord, unknown, { kind: "task_ref"; taskId: string }>({
    operation: "tasks.create",
    scope: caller.workspaceId,
    authorize: () => caller.canWriteTasks,
    idempotencyKey,
    input,
    // Store only the record ID in the receipt table, never free-text customer notes.
    projectReceipt: (result) => ({ kind: "task_ref", taskId: result.id }),
    resolveReceipt: (receipt) => {
      const row = db
        .prepare("SELECT id, title, customer_note FROM tasks WHERE id = ? AND workspace_id = ?")
        .get(receipt.taskId, caller.workspaceId);
      if (!row) throw new Error("Task no longer exists");
      return {
        id: String(row["id"]),
        title: String(row["title"]),
        customerNote: String(row["customer_note"]),
      };
    },
    handler: ({ title, customerNote }) => {
      createdCount += 1;
      const id = `task_${createdCount}`;
      db.prepare("INSERT INTO tasks (id, workspace_id, title, customer_note) VALUES (?, ?, ?, ?)").run(
        id,
        caller.workspaceId,
        title,
        customerNote,
      );
      return { id, title, customerNote };
    },
  });
}

// The transport supplies this context after authenticating the caller.
const caller: AuthenticatedCaller = { workspaceId: "ws_demo", canWriteTasks: true };
const first = await createTask(caller, "task-key-1", {
  title: "Send March invoice",
  customerNote: "Private billing contact email",
});
assert.equal(first.dryRun, false);
assert.equal(first.replay, false);
assert.equal(createdCount, 1);

const replay = await createTask(caller, "task-key-1", {
  title: "Send March invoice",
  customerNote: "Private billing contact email",
});
assert.equal(replay.dryRun, false);
assert.equal(replay.replay, true);
assert.equal(replay.result.id, "task_1");
assert.equal(createdCount, 1);

// Verify the receipt table holds only the compact ID reference, not customerNote.
const rawReceipt = db
  .prepare("SELECT receipt_json FROM mcp_write_receipts WHERE idempotency_key = ?")
  .get("task-key-1") as { receipt_json: string };
assert.equal(rawReceipt.receipt_json.includes("Private billing"), false);
assert.deepEqual(JSON.parse(rawReceipt.receipt_json), { kind: "task_ref", taskId: "task_1" });

db.close();
console.log("db-write-tool demo passed: compact SQLite receipt replayed without storing PII.");
