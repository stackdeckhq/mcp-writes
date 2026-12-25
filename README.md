<h1 align="center">StackDeck MCP Writes</h1>

<p align="center">Safe writes for Model Context Protocol (MCP) servers. Idempotency keys, SHA-256 input binding, authorization, leases, dry-run previews, and replayable write receipts.</p>

<p align="center">
  <a href="https://github.com/stackdeckhq/mcp-writes/actions/workflows/ci.yml"><img src="https://github.com/stackdeckhq/mcp-writes/actions/workflows/ci.yml/badge.svg" alt="CI status"></a>
  <a href="https://www.npmjs.com/package/@stackdeck/mcp-writes"><img src="https://img.shields.io/npm/v/@stackdeck/mcp-writes" alt="npm version"></a>
  <a href="https://pypi.org/project/stackdeck-mcp-writes/"><img src="https://img.shields.io/pypi/v/stackdeck-mcp-writes" alt="PyPI version"></a>
  <a href="https://crates.io/crates/stackdeck-mcp-writes"><img src="https://img.shields.io/crates/v/stackdeck-mcp-writes" alt="crates.io version"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license"></a>
  <img src="https://img.shields.io/badge/dependencies-0-brightgreen" alt="zero dependencies">
</p>

<p align="center"><a href="https://stackdeck.dev/mcp-writes">stackdeck.dev/mcp-writes</a> · <a href="https://stackdeck.dev/mcp-writes#demo">Try the retry demo</a> · <a href="SPEC.md">Specification</a> · <a href="docs/agents.md">Agent retry rules</a> · <a href="docs/llms.txt">llms.txt</a> · <a href="docs/SKILL.md">SKILL.md</a></p>

## Why this exists

When an MCP tool call times out after your server charges a card or writes to a database, the agent retries. Without an idempotency guard, the write runs twice.

```text
Plain write handler:         2 charges ($50.00)  handler ran again
With @stackdeck/mcp-writes:  1 charge  ($25.00)  replay: true
```

- **Exact replays.** A retry with the same `idempotency_key` and canonical input returns the saved receipt (`replay: true`) while the receipt is available.
- **Conflict detection.** Reusing a key with changed arguments returns `409 conflict` using canonical SHA-256 hashing across TypeScript, Python, and Rust.
- **Fail-closed leases and provider keys.** An expired lease or an ambiguous handler error keeps the key bound and returns `outcome_unknown`. Pass the handler's scoped provider idempotency key to downstream APIs. To commit a SQLite write and its receipt in one transaction, use a [custom store](#bring-your-own-database). For PostgreSQL and MySQL, see [request-owned transactions](SPEC.md#sql-receipt-details).
- **Zero runtime dependencies.** TypeScript, Python, and Rust ship with zero runtime dependencies and pass one shared conformance suite.

## Quick starts

### TypeScript

The library core supports Node 22. The SQLite quick start requires Node 22.13+ for unflagged `node:sqlite` support.

```sh
npm install @stackdeck/mcp-writes
```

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

Use `registerSafeWriteTool(server, guard, options)` from `@stackdeck/mcp-writes/mcp` with the MCP SDK and Zod. Construct `options.inputSchema` with `withWriteEnvelope(z, { ...toolFields })` so MCP advertises and preserves the write fields. Use authenticated server metadata in `resolveScope`. The MCP SDK and Zod are optional peers. The [refund example](examples/refund-tool/demo.ts) uses a scoped provider key. The [database example](examples/db-write-tool/demo.ts) projects a receipt to a record ID and resolves it on replay.

**What gets hashed.** `registerSafeWriteTool` hashes the arguments after Zod validation, with schema defaults applied. An omitted field and its explicit default replay as the same write. `wrapMcpWriteTool` without `parseInput` hashes the raw arguments with only the envelope fields removed. Keep every default deterministic: a default such as `randomUUID()` or `new Date()` changes the hash on every call, so each retry returns `conflict`. Keys stay bound for the spent-key retention window, so change schemas with expand and contract deploys. See [what the hash sees](SPEC.md#what-the-hash-sees).

**Tracing.** Pass a synchronous `resolveCorrelationId(extra)` to reuse an upstream trace ID as the correlation ID. Return `undefined` to keep the generated `corr_` ID. `onEvent` listeners run after each call settles and receive an allowlisted `reason` on `outcome_unknown` events. Queue slow work instead of awaiting it inside a listener. See [guard events](SPEC.md#guard-events).

### Python

```sh
pip install stackdeck-mcp-writes
```

```python
import sqlite3
from stackdeck_mcp_writes import SqliteStore, WriteGuard

conn = sqlite3.connect(":memory:")
store = SqliteStore(conn)
store.init()
guard = WriteGuard(store=store)
caller = {"workspace_id": "workspace_1", "can_refund": True}
options = dict(
    operation="invoices.refund",
    scope=caller["workspace_id"],
    authorize=lambda _data, _ctx: caller["can_refund"],
    idempotency_key="refund-42",
    input_value={"amount_cents": 500},
    handler=lambda data, _ctx: {"refund_id": "refund_42", **data},
)
assert guard.execute(**options).replay is False
assert guard.execute(**options).replay is True
conn.close()
```

Apply `@safe_write_tool(guard, name=..., resolve_scope=...)` before registering the resulting function with FastMCP. Annotate a handler parameter as `WriteContext` to receive the provider key and lease extension method. Use `await guard.execute_async(...)` with async callbacks and `await ctx.extend_lease()` in the handler. For async SQLite writes, pass a database path or `":memory:"` to `SqliteStore` so it can open a connection for worker threads. FastMCP requires an `idempotency_key` string on preview calls as well.

When registering a synchronous handler with the official Python MCP server, set `async_tool=True` on `safe_write_tool`. The wrapper is async and runs the handler and synchronous store calls on worker threads. With the default setting, a synchronous handler remains directly callable.

### Rust

```sh
cargo add stackdeck-mcp-writes
```

```rust
use stackdeck_mcp_writes::{ExecuteRequest, JsonValue, MemoryStore, WriteGuard, WriteOutcome, WriteSafetyError};

fn main() -> Result<(), WriteSafetyError> {
    let guard = WriteGuard::new(MemoryStore::new());
    let caller_workspace = "workspace_1";
    let execute = || {
        let request = ExecuteRequest {
            scope: Some(caller_workspace),
            idempotency_key: Some("refund-42"),
            ..ExecuteRequest::new("invoices.refund", JsonValue::Int(500))
        };
        guard.execute(request, |_, _| Ok::<_, WriteSafetyError>(JsonValue::String("refund_42".into())))
    };
    assert!(matches!(execute()?, WriteOutcome::Committed { replay: false, .. }));
    assert!(matches!(execute()?, WriteOutcome::Committed { replay: true, .. }));
    Ok(())
}
```

## Wrap an MCP server tool

Derive `scope` from a verified workspace or tenant identity (never from unverified request metadata or a shared OAuth application ID), authorize the verified actor against the target payment, and return a plain JSON receipt.

### TypeScript (`@modelcontextprotocol/sdk` + Zod)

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

### Python (FastMCP or official `mcp.server.fastmcp`)

```python
from fastmcp import Context, FastMCP
from stackdeck_mcp_writes import PostgresStore, WriteContext, WriteGuard, safe_write_tool

# Pass an autocommit psycopg/DB-API connection (or a query_fn callable).
store = PostgresStore(pg_conn)
store.init()
guard = WriteGuard(store=store)
mcp = FastMCP("billing")

@mcp.tool()
@safe_write_tool(
    guard,
    name="payments.refund",
    resolve_scope=lambda _args, ctx: verified_actor(ctx).workspace_id,
    authorize=lambda args, write: can_refund_payment(current_verified_actor(), write.scope, args["payment_intent_id"]),
)
async def refund_payment(payment_intent_id: str, amount_cents: int, ctx: Context, write: WriteContext) -> dict[str, object]:
    refund = await stripe_refund(payment_intent_id, amount_cents, idempotency_key=write.provider_key)
    return {"refund_id": refund["id"], "amount_cents": refund["amount"], "status": refund["status"]}
```

## Guard any write route

The guard is protocol-free. Only the MCP adapters (`@stackdeck/mcp-writes/mcp` and Python's `safe_write_tool`) are MCP-specific, so the same guard protects a plain HTTP route, a queue consumer, or a webhook. Derive `scope` from the verified caller. See [browser and HTTP client retries](docs/clients.md) for key reuse and an Express route.

### TypeScript (Fetch API handler)

```ts
import { createWriteGuard } from "@stackdeck/mcp-writes";
import { executeHttpWrite } from "@stackdeck/mcp-writes/http";

const guard = createWriteGuard({ store });

type RefundBody = { invoiceId: string; amountCents: number };

function parseRefund(value: unknown): RefundBody | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  const { invoiceId, amountCents } = value as Record<string, unknown>;
  if (typeof invoiceId !== "string" || invoiceId === "") return undefined;
  if (typeof amountCents !== "number" || !Number.isSafeInteger(amountCents) || amountCents <= 0) return undefined;
  return { invoiceId, amountCents };
}

export async function POST(request: Request): Promise<Response> {
  const actor = await verifiedActor(request);
  const body = parseRefund(await request.json().catch(() => undefined));
  if (!body) return Response.json({ error: "invalid_body" }, { status: 400 });
  const response = await executeHttpWrite(guard, {
    request,
    operation: "invoices.refund",
    scope: actor.workspaceId,
    authorize: () => actor.canRefund,
    input: body,
    handler: (input, ctx) => refundInvoice(input, { idempotencyKey: ctx.providerKey }),
  });
  return Response.json(response.body, { status: response.status, headers: response.headers });
}
```

### Python (standard library `http.server`)

```python
import json
from http.server import BaseHTTPRequestHandler
from stackdeck_mcp_writes import WriteGuard, WriteSafetyError

guard = WriteGuard(store=store)
MAX_BODY_BYTES = 16_384


def parse_refund(raw: bytes) -> dict | None:
    try:
        body = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(body, dict):
        return None
    invoice_id, amount = body.get("invoice_id"), body.get("amount_cents")
    if not isinstance(invoice_id, str) or not invoice_id:
        return None
    if type(amount) is not int or not 0 < amount <= 2**53 - 1:
        return None
    return {"invoice_id": invoice_id, "amount_cents": amount}


class RefundRoute(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        actor = verified_actor(self.headers)
        length = self.headers.get("Content-Length", "")
        size = int(length) if length.isdigit() else -1
        body = parse_refund(self.rfile.read(size)) if 0 < size <= MAX_BODY_BYTES else None
        if body is None:
            status, payload = 400, {"error": "invalid_body"}
        else:
            try:
                outcome = guard.execute(
                    operation="invoices.refund",
                    scope=actor.workspace_id,
                    authorize=lambda _data, _ctx: actor.can_refund,
                    idempotency_key=self.headers.get("Idempotency-Key"),
                    input_value=body,
                    handler=lambda data, ctx: refund_invoice(data, idempotency_key=ctx.provider_key),
                )
                status = 200 if outcome.replay else 201
                payload = {"replay": outcome.replay, "result": outcome.result}
            except WriteSafetyError as error:
                status, payload = error.status, error.to_payload()
        response = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)
```

Validate the body before the guard sees it. The guard hashes the input as JSON but does not check its fields.

The guard tracks each key per scope and operation, so the same key under another scope or operation is a separate write. It runs `authorize` before it returns a saved result, so a caller who has lost access is refused on retry too. It compares only what you pass it, so put every field that changes the write into the input or the binding context.

Retry with the same key and input when the error is retryable (`in_progress`, `store_error`), or after a human approves an `approval_required` write. For any other error, check current state before you write again, because sending the write with a new key could run it twice. See the [error codes](SPEC.md#6-error-behavior) for every status and what to do, and [operator reconciliation](SPEC.md#7-operator-reconciliation) for stuck writes.

## Language support

| Capability | TypeScript | Python | Rust |
| --- | --- | --- | --- |
| Minimum runtime | Node 22 | Python 3.10 | Rust 1.80 on Unix or Windows |
| Guard, canonical SHA-256, dry-run, and default JSON receipts | Yes | Yes | Yes |
| Optional binding context (direct guards) | Yes | Yes | Yes |
| Authorization, provider idempotency key, and lease extension | Yes | Yes | Yes |
| Post-resolution replay hook (direct guards) | Yes | Yes | Application-managed |
| Project and resolve compact receipts | Yes | Yes | Default receipts only |
| Human approval hooks | Yes | Yes | Application-managed |
| MCP adapter | MCP SDK with Zod | FastMCP, sync and async tools | Application-managed |
| Memory store | Included | Included | Included |
| SQLite, PostgreSQL and MySQL stores | Included | Included | SQL schema constants |
| PostgreSQL and MySQL client resolvers and operator reconciliation | Included | Included | Application-managed |
| Redis store | Included | Included | Lua script and key encoding helpers |
| Runtime package dependencies | Zero | Zero | Zero |

- TypeScript uses `@stackdeck/mcp-writes`.
- Python and Rust both use the package name `stackdeck-mcp-writes` on their respective registries.
- Scope note: TypeScript and Python are the primary full-adapter packages. The Rust crate intentionally ships only the core write guard, `MemoryStore`, `WriteStore` trait, and SQL/Lua constants rather than full database or MCP framework adapters.

## Store adapters

Initialize SQLite, PostgreSQL and MySQL stores with `init()`. Memory and Redis stores are ready on construction. To use another database, see [Bring your own database](#bring-your-own-database).

Redis deployments need [persistence and a policy that prevents early key eviction](SPEC.md#4-claim-ownership-and-retention).

Redis has no built-in reconciliation. `RedisStore` does not implement `listStuck` / `list_stuck` or `reconcile`. When a write ends with an unavailable receipt, the store calls `PERSIST` on its key, so the key never expires and stays stuck until an operator repairs it directly in Redis. Use a SQLite, PostgreSQL or MySQL store if you want built-in reconciliation, or plan to find and fix stuck Redis keys as part of your operations.

The TypeScript Redis store accepts a `RedisEvalClient` with `eval(script, keys, args)`, plus built-in `nodeRedisClient(redis)` and `ioRedisClient(redis)` helpers from `@stackdeck/mcp-writes/stores/redis`. Python `PostgresStore` accepts an autocommit psycopg/DB-API connection or a `query_fn` callable, and `RedisStore(client, key_prefix=...)` accepts a redis-py client.

Return plain JSON values from handlers (no raw SDK objects with non-enumerable properties, custom prototypes, dataclasses, or Pydantic models), or supply both `projectReceipt`/`resolveReceipt` (`project_receipt`/`resolve_receipt` in Python). The default receipt window is 24 hours. A key with a saved receipt remains spent for seven days from completion. During that period, `expired` means the write already completed and its replay receipt expired. Check current state. Do not resend the write, even with a new idempotency key.

An uncertain write returns `outcome_unknown` and keeps its binding even after the lease expires. When the store saves a terminal marker, later calls return `replay_unavailable`. If a handler fails before attempting any side effect, signal it with `PreEffectError` in TypeScript or Python. In Rust, use `execute_with_pre_effect` and return `HandlerError::BeforeEffect(error)`.

See the [specification](SPEC.md), [agent retry rules](docs/agents.md), [llms.txt](docs/llms.txt), and [SKILL.md](docs/SKILL.md).

## Bring your own database

Already have a database the built-in stores don't cover? Implement `WriteStore` against it. A store has four methods:

- `claim` reserves a key for one attempt. It must be atomic: two callers with the same scope, operation and key can never both get `claimed`. While an attempt holds the key, it returns `in_progress` with the pending record, even after the lease expires. Never hand an expired claim to a new caller. The guard turns it into `outcome_unknown`, because the first attempt may already have written.
- Once the write completes, `claim` also returns `existing` with the saved record. Keep returning it after the receipt expires, until the spent-key retention deadline passes. A receipt saved as unavailable never expires on its own. It keeps its binding until an operator verifies the outcome and reconciles it.
- `complete` saves the receipt, but only for the claim token that holds the key. The original owner can still complete after its lease expires. A repeat completion with the token that already completed acknowledges it.
- `release` frees the key after a failure that happened before any side effect, again only for its own claim token.
- `extendLease` (`extend_lease` in Python and Rust) keeps a long write's lease alive. In one atomic step, check that the key is still pending, the claim token matches, and the lease has not expired. Then set the deadline to the later of the current deadline and the store's time plus the requested lease. Never revive an expired lease or shorten a live one.

The SQLite, PostgreSQL, MySQL and Redis stores are working references. Start from their schema and claim logic (`SQLITE_SCHEMA_SQL`, `POSTGRES_SCHEMA_SQL`, `MYSQL_SCHEMA_SQL`, `REDIS_CLAIM_LUA`).

### TypeScript: run the baseline checks

`verifyWriteSafetyStore` runs seven baseline checks: exact replay, changed-input conflict, scope isolation, concurrent in-flight calls, an expired lease that keeps its owner, release before a side effect, and expired receipts. Give it a factory that returns a clean store for each check. Passing them does not cover every rule above. Also test lease extension, stale-token rejection, repeat completion, and the receipt and spent-key deadlines yourself.

```ts
import type { WriteStore } from "@stackdeck/mcp-writes";
import { verifyWriteSafetyStore } from "@stackdeck/mcp-writes/testing";

const report = await verifyWriteSafetyStore({
  createStore: (): WriteStore => new TableStore(freshTestTable()),
});
if (!report.passed) {
  console.table(report.checks.filter((check) => !check.passed));
  process.exitCode = 1;
}
```

### Python store checks

Run the same seven checks with a factory that creates a clean, initialized store each time. In an event loop, use `await verify_write_safety_store_async(create_store)`. Both helpers use the async guard, which runs synchronous store calls on worker threads. For SQLite, pass a path or `":memory:"` to the store. The factory owner handles cleanup.

```python
from stackdeck_mcp_writes import MemoryStore, verify_write_safety_store

report = verify_write_safety_store(MemoryStore)
assert report.passed, report.checks
```

## Added in v0.2.0

Direct guards can bind extra server-controlled JSON context to the input hash in TypeScript, Python, and Rust. Omit the context to keep the original hash. Explicit JSON `null` is a binding value. Changing context on a spent key returns `conflict`.

Direct TypeScript and Python guards add a replay hook for access checks that need the resolved result. TypeScript captures the hook when `execute` starts. Both MCP adapters pass these through. In TypeScript, `wrapMcpWriteTool` and `registerSafeWriteTool` accept `resolveBindingContext(input, extra)` and `onReplay(result, input, ctx, extra)`. In Python, `safe_write_tool` accepts `resolve_binding_context(data, server_ctx)` and `on_replay(result, data, write_ctx)`. PostgreSQL and MySQL stores can resolve a tenant-scoped request connection at call time. Python request connections can run concurrently. Set `schemaName` in TypeScript or `schema_name` in Python to select a PostgreSQL schema or MySQL database explicitly.

If you own the PostgreSQL transaction, concurrent claims on the same key can raise SQLSTATE `40001` at `REPEATABLE READ` or `SERIALIZABLE`. Roll back and retry the whole transaction with the same idempotency key. This race does not raise `40001` at `READ COMMITTED`.

In TypeScript and Python, Memory, SQLite, PostgreSQL and MySQL stores can list and reconcile stuck writes. Use the last record's `cursor` to fetch the next page. Pass the record's `revision` along with its key and input hash so an older operator decision cannot change a later attempt. See the [TypeScript guide](packages/mcp-writes/README.md), [Python guide](packages/mcp-writes-py/README.md), [Rust guide](packages/mcp-writes-rs/README.md), and [upgrade notes](CHANGELOG.md#upgrading-from-010).

## Concurrency stress and overhead

Run `pnpm bench` to execute [packages/mcp-writes/benchmarks/stress.ts](packages/mcp-writes/benchmarks/stress.ts): 1 held owner write with 99 concurrent in-flight duplicates (all asserted `in_progress`), 100 concurrent post-commit replays, 20 payload-mismatch probes, a `PreEffectError` lock-release check, and 500 latency iterations per store (repeated reads of one key for replay). Pass `MCP_WRITES_POSTGRES_URL` and `MCP_WRITES_REDIS_URL` to include live PostgreSQL and Redis.

Measured locally on Node 25.9 (Apple Silicon, local PostgreSQL 18 and Redis 8 containers):

| Store | In-flight blocked | Post-commit replays | Handler runs | Conflicts blocked | Leaked locks | Fresh write p50 / p95 | Single-key replay p50 / p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Memory | 99/99 | 100/100 | 1 | 20/20 | 0 | 0.102 ms / 0.667 ms | 0.104 ms / 2.07 ms |
| SQLite (WAL) | 99/99 | 100/100 | 1 | 20/20 | 0 | 0.180 ms / 1.66 ms | 0.056 ms / 0.391 ms |
| PostgreSQL | 99/99 | 100/100 | 1 | 20/20 | 0 | 4.88 ms / 11.41 ms | 4.67 ms / 23.48 ms |
| Redis | 99/99 | 100/100 | 1 | 20/20 | 0 | 4.19 ms / 16.34 ms | 1.96 ms / 6.88 ms |

## Develop

```sh
pnpm install
pnpm gate
pnpm bench
```

Runnable examples: [examples/refund-tool/demo.ts](examples/refund-tool/demo.ts), [examples/db-write-tool/demo.ts](examples/db-write-tool/demo.ts), [examples/sqlite-restart/demo.ts](examples/sqlite-restart/demo.ts), and [examples/refund-tool-py/demo.py](examples/refund-tool-py/demo.py).

To see a receipt survive a restart, run the file-backed SQLite demo. It commits a write, closes and reopens the database, retries with the same key, and checks that the handler ran once and the retry replayed the saved receipt:

```sh
node examples/sqlite-restart/demo.ts
```

The live integration job supplies PostgreSQL and Redis connection URLs and installs FastMCP and Python drivers in an isolated environment.

## License

MIT. See [LICENSE](LICENSE).

### Trademarks

The MIT license covers the code in this repository, not trademarks. "StackDeck", "StackDeck MCP Writes" and their logos and brand marks remain the property of TrueWear, LLC. Forks and derivative works may not use these names or marks in a way that implies endorsement or official affiliation.
