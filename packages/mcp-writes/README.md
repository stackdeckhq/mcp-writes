# StackDeck MCP Writes

Guard state-changing MCP calls with idempotency keys, authorization, previews, and replayable receipts. [Docs and interactive retry demo](https://stackdeck.dev/mcp-writes).

A retry with the same key and input replays the saved result while the receipt is available. A different input for the same key returns a conflict. An expired lease or an ambiguous handler error keeps the key bound.

```sh
npm install @stackdeck/mcp-writes
```

## Quick start

The library core supports Node 22. The SQLite quick start requires Node 22.13+ for unflagged `node:sqlite` support.

```ts
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { createWriteGuard } from "@stackdeck/mcp-writes";
import { createSqliteStore } from "@stackdeck/mcp-writes/stores/sqlite";

const db = new DatabaseSync(":memory:");
const store = createSqliteStore({ db });
store.init();
const guard = createWriteGuard({ store });
const caller = { workspaceId: "workspace_1", canRefund: true };
const execute = () => guard.execute({
  operation: "invoices.refund",
  scope: caller.workspaceId,
  authorize: () => caller.canRefund,
  idempotencyKey: "refund-42",
  input: { amountCents: 500 },
  handler: ({ amountCents }) => ({ refundId: "refund_42", amountCents }),
});
assert.equal((await execute()).replay, false);
assert.equal((await execute()).replay, true);
db.close();
```

Use `registerSafeWriteTool(server, guard, options)` from `@stackdeck/mcp-writes/mcp` with the MCP SDK and Zod. Build the schema with `withWriteEnvelope(z, { ...toolFields })` and resolve the scope from authenticated server metadata. The core has zero runtime dependencies. The MCP adapter uses the optional `@modelcontextprotocol/sdk` and `zod` peers.

The [refund example](https://github.com/stackdeckhq/mcp-writes/blob/main/examples/refund-tool/demo.ts) uses the scoped provider key. The [database example](https://github.com/stackdeckhq/mcp-writes/blob/main/examples/db-write-tool/demo.ts) projects a receipt to a record ID and resolves it on replay.

The package includes memory, SQLite, PostgreSQL, and Redis stores. Initialize the SQLite and PostgreSQL stores with `init()`. See the [specification](https://github.com/stackdeckhq/mcp-writes/blob/main/SPEC.md) for the receipt contract and the [agent retry rules](https://github.com/stackdeckhq/mcp-writes/blob/main/docs/agents.md) for reconciliation.

MIT. See [LICENSE](https://github.com/stackdeckhq/mcp-writes/blob/main/LICENSE).
