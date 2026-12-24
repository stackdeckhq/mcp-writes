# @stackdeck/mcp-writes

Safe writes for Model Context Protocol (MCP) servers in TypeScript and Node.js. Idempotency keys, SHA-256 input binding, authorization, leases, dry-run previews, and replayable write receipts with zero runtime dependencies.

[Docs and interactive retry demo](https://stackdeck.dev/mcp-writes) · [Specification](https://github.com/stackdeckhq/mcp-writes/blob/main/SPEC.md) · [Agent retry rules](https://github.com/stackdeckhq/mcp-writes/blob/main/docs/agents.md) · [Adoption guide](https://github.com/stackdeckhq/mcp-writes/blob/main/docs/SKILL.md) · [Source on GitHub](https://github.com/stackdeckhq/mcp-writes)

## Why this exists

When an MCP tool call times out after your server charges a card or writes to a database, the agent retries. Without an idempotency guard, the write runs twice.

```text
Plain write handler:         2 charges ($50.00)  handler ran again
With @stackdeck/mcp-writes:  1 charge  ($25.00)  replay: true
```

## Install

```sh
npm install @stackdeck/mcp-writes
```

The library core supports Node 22+ with zero runtime dependencies. `@modelcontextprotocol/sdk` (`^1.25.0`) and `zod` (`^3.25.56 || ^4.0.0`) are optional peers for the `/mcp` adapter.

## Quick start

The SQLite quick start below requires Node 22.13+ for unflagged `node:sqlite` support.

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

## Wrap an MCP server tool

Use `registerSafeWriteTool` from `@stackdeck/mcp-writes/mcp` with `withWriteEnvelope(z, shape)` (pass a raw Zod shape, not `z.object(...)`) so MCP advertises and preserves `idempotency_key`, `dry_run`, and `intent`. Scope writes by verified workspace identity, authorize the verified actor against the target payment, and return a plain JSON receipt:

```ts
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { createWriteGuard } from "@stackdeck/mcp-writes";
import { registerSafeWriteTool, withWriteEnvelope } from "@stackdeck/mcp-writes/mcp";
import { createPostgresStore } from "@stackdeck/mcp-writes/stores/postgres";

const server = new McpServer({ name: "billing", version: "1.0.0" });
const store = createPostgresStore({ client: pgPool });
await store.init();
const guard = createWriteGuard({ store });

registerSafeWriteTool(server, guard, {
  name: "payments.refund",
  description: "Refund a payment once per idempotency key.",
  inputSchema: withWriteEnvelope(z, {
    payment_intent_id: z.string(),
    amount_cents: z.number().int().positive(),
  }),
  resolveScope: (_args, extra) => verifiedWorkspaceId(extra.authInfo),
  authorize: (input, _ctx, extra) => canRefundPayment(extra.authInfo, input.payment_intent_id),
  preview: (input) => ({ summary: `Will refund ${input.amount_cents} cents on ${input.payment_intent_id}` }),
  handler: async (input, ctx) => {
    const refund = await stripe.refunds.create(
      { payment_intent: input.payment_intent_id, amount: input.amount_cents },
      { idempotencyKey: ctx.providerKey },
    );
    return { refund_id: refund.id, amount_cents: refund.amount, status: refund.status };
  },
});
```

**What gets hashed.** `registerSafeWriteTool` hashes the arguments after Zod validation, with schema defaults applied. An omitted field and its explicit default replay as the same write. `wrapMcpWriteTool` without `parseInput` hashes the raw arguments with only the envelope fields removed. Keep every default deterministic: a default such as `randomUUID()` or `new Date()` changes the hash on every call, so each retry returns `conflict`. Keys stay bound for the spent-key retention window, so change schemas with expand and contract deploys. See [what the hash sees](https://github.com/stackdeckhq/mcp-writes/blob/main/SPEC.md#what-the-hash-sees).

**Tracing.** Pass a synchronous `resolveCorrelationId(extra)` to reuse an upstream trace ID as the correlation ID. Return `undefined` to keep the generated `corr_` ID. `onEvent` listeners run after each call settles and receive an allowlisted `reason` on `outcome_unknown` events. Queue slow work instead of awaiting it inside a listener. See [guard events](https://github.com/stackdeckhq/mcp-writes/blob/main/SPEC.md#guard-events).

## Included stores and important usage rules

- `@stackdeck/mcp-writes/stores/memory` for tests and single-process servers.
- `@stackdeck/mcp-writes/stores/sqlite` for local and stdio MCP servers (call `store.init()`).
- `@stackdeck/mcp-writes/stores/postgres` for multi-instance HTTP MCP servers (call `await store.init()`).
- `@stackdeck/mcp-writes/stores/mysql` for MySQL 8.0.16 or newer through `createMysqlStore({ client: mysql2Client(pool) })` (call `await store.init()`).
- `@stackdeck/mcp-writes/stores/redis` for distributed MCP servers using atomic Lua scripts. Wrap `node-redis` with `createRedisStore({ client: nodeRedisClient(redis), keyPrefix })` or `ioredis` with `createRedisStore({ client: ioRedisClient(redis), keyPrefix })` (or pass any custom `RedisEvalClient`).
- `@stackdeck/mcp-writes/testing` exporting `verifyWriteSafetyStore` for custom store adapters.
- **Plain JSON receipts:** Return plain JSON objects from handlers (do not return raw SDK responses with non-enumerable properties such as Stripe's `lastResponse`), or supply both `projectReceipt` and `resolveReceipt` together.
- **Pre-effect errors and long writes:** Throw `PreEffectError` only when a handler fails before attempting any side effect so the lock is released. Call `await ctx.extendLease()` during slow writes.
- **Stress proof:** Verified against Memory, WAL SQLite, PostgreSQL 18, and Redis 8 with 99/99 in-flight duplicates blocked, 100/100 post-commit replays, 1 handler execution, 20/20 payload conflicts rejected, and 0 leaked locks (`pnpm bench` in the repo).

See the [refund example](https://github.com/stackdeckhq/mcp-writes/blob/main/examples/refund-tool/demo.ts), the [database example](https://github.com/stackdeckhq/mcp-writes/blob/main/examples/db-write-tool/demo.ts), [SPEC.md](https://github.com/stackdeckhq/mcp-writes/blob/main/SPEC.md), and [agent retry rules](https://github.com/stackdeckhq/mcp-writes/blob/main/docs/agents.md).

## Added in v0.2.0

Pass `bindingContext` to `guard.execute` or `canonicalHash` to include trusted JSON context in the input hash. Omitted context and `undefined` keep the original hash. JSON `null` binds a distinct value. The same key and input with changed context returns `conflict`.

Pass an optional `onReplay(result, input, ctx)` to `guard.execute` if an access check needs the resolved result. The guard captures the callback at entry and awaits it before returning a replay. Throw to block delivery while preserving the receipt.

`createPostgresStore({ client, schemaName })` accepts a static query client or a function that returns a client or a promise of one. For example, pass a function that retrieves an RLS-scoped connection from the current request. The adapter resolves it for each store call. Your application sets up and releases the connection. Set the optional `schemaName` to target an existing schema explicitly. Run schema initialization separately with a privileged client.

If you own the PostgreSQL transaction, concurrent claims on the same key can raise SQLSTATE `40001` at `REPEATABLE READ` or `SERIALIZABLE`. Roll back and retry the whole transaction with the same idempotency key. This race does not raise `40001` at `READ COMMITTED`.

On memory, SQLite, PostgreSQL, and MySQL, call `store.listStuck({ scope, operation, limit })` to see expired leases and unavailable receipts. Pass the last record's `cursor` with the same filters to get the next page. After confirming the outcome, pass the listed key, `inputHash`, and `revision` to `store.reconcile`. Use `action: "complete"` with a JSON receipt or `action: "release"` if the effect never occurred and the previous worker can no longer perform it. Without receipt hooks, pass the recovered result as `{ kind: "write_receipt", version: 1, value: result }` so retries replay it. A placeholder such as `null` blocks a second write until spent-key retention lapses. Retries return `replay_unavailable` while the receipt lifetime lasts (default 24 hours), then `expired` until retention lapses (default 7 days). After that, the next call runs the write again. If `updated` is false, fetch the current state before making another decision. Custom `SqliteDatabaseLike` adapters must implement `all(...params)` on prepared statements. See the [operator contract](../../SPEC.md#7-operator-reconciliation).

The Redis store has no built-in reconciliation. It does not implement `listStuck` or `reconcile`. When a write ends with an unavailable receipt, it calls `PERSIST` on the key, so the key never expires and stays stuck until an operator repairs it in Redis. Use a SQL store for built-in reconciliation, or manage stuck Redis keys as part of your operations.

## License

MIT. See [LICENSE](https://github.com/stackdeckhq/mcp-writes/blob/main/LICENSE).
