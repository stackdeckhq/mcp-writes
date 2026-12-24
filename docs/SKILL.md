---
name: stackdeck-mcp-writes
description: Guard state-changing MCP tools with idempotency keys, lease ownership, authorization, previews, and write receipts.
---

# StackDeck MCP Writes

Use this skill when a tool changes a database, calls a payment provider, or performs another external write that an MCP caller may retry.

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

## Adoption

1. Choose the package for the runtime. TypeScript uses `@stackdeck/mcp-writes`. Python and Rust use `stackdeck-mcp-writes`.
2. Choose a store from the matrix. Initialize SQLite, PostgreSQL or MySQL with `init()` before handling calls.
3. Derive scope from a verified tenant, workspace, or account identity (never from unverified request metadata such as FastMCP `Context.client_id` or a shared OAuth application ID). Authorize the verified actor against the target resource before preview, execution, or replay.
4. For TypeScript MCP, pass a raw Zod shape through `withWriteEnvelope(z, { ...fields })` to `registerSafeWriteTool`. For Python, apply `@safe_write_tool` before FastMCP registration.
5. Return plain JSON from handlers (no raw SDK responses with non-enumerable properties, custom prototypes, `undefined` fields, dataclasses, `datetime`, `UUID`, `Decimal`, or Pydantic models). Pair `projectReceipt`/`resolveReceipt` (or `project_receipt`/`resolve_receipt`) whenever you project receipts; supplying only one throws `validation`.
6. Pass `ctx.providerKey` (TypeScript) or `write.provider_key` (Python/Rust) to the downstream provider. To commit the business write and receipt in one database transaction, use a custom store for SQLite or a request-owned PostgreSQL or MySQL client. Extend the lease during long writes. If PostgreSQL raises SQLSTATE `40001` on a concurrent claim at `REPEATABLE READ` or `SERIALIZABLE`, roll back and retry the whole transaction with the same idempotency key.
7. Run [conformance tests](../conformance). Use `verifyWriteSafetyStore` to check a custom TypeScript store. See the [agent rules](agents.md) for the retry and reconciliation behavior.

## Added in v0.2.0

- When a retry must match server-controlled context, use `bindingContext` (TypeScript) or `binding_context` (Python and Rust) on the direct guard. The context changes the hash. Omission keeps the original hash, and explicit null is included. A mismatch returns `conflict`.
- For access checks that require the resolved replay result, use `onReplay` or `on_replay` on the TypeScript or Python direct guard. TypeScript captures the callback when `execute` starts. Keep the pre-replay `authorize` check.
- For Postgres row-level security, use `createPostgresStore({ client: resolveClient })` or `PostgresStore(client=resolve_client)` to resolve a request-owned connection. The application sets and clears the verified tenant context. Set `schemaName` or `schema_name` to point the store to an existing schema. Initialize with a privileged client.
- Memory, SQLite, PostgreSQL and MySQL expose `listStuck` / `list_stuck` and `reconcile` in TypeScript and Python. Use the last row's `cursor` to continue listing. Authorize the operator and confirm the effect with the provider or database. Pass the listed key, input hash, and `revision` when completing or releasing a stuck attempt. Supply a JSON receipt for `complete`. Without receipt hooks, wrap the recovered result as `{"kind":"write_receipt","version":1,"value":result}` so retries replay it. A placeholder such as JSON null saves an expiring receipt rather than a permanent block: retries return `replay_unavailable` while the receipt lives (default 24 hours), `expired` until spent-key retention lapses (default 7 days), and a fresh execution after retention expires. Redis and Rust use application-managed reconciliation. `RedisStore` does not implement `listStuck` / `list_stuck` or `reconcile`, and it calls `PERSIST` on keys with an unavailable receipt, so they never expire. Use a SQL store for built-in reconciliation, or manage stuck Redis keys operationally. See the [operator contract](../SPEC.md#7-operator-reconciliation).

## First-try API reference and gotchas

### TypeScript (`@stackdeck/mcp-writes`)

- Subpath exports: `.`, `/http`, `/mcp`, `/stores/memory`, `/stores/sqlite`, `/stores/mysql`, `/stores/postgres`, `/stores/redis`, `/testing`.
- `withWriteEnvelope(z, shape)` takes a raw Zod shape `{ amount_cents: z.number() }`, not `z.object({ ... })`.
- `createWriteGuard({ store })`, `createSqliteStore({ db })` (`store.init()`), `createPostgresStore({ client })` (`await store.init()`), `createRedisStore({ client, keyPrefix })`.
- Custom `SqliteDatabaseLike` adapters must implement `all(...params)` on prepared statements.
- `createRedisStore({ client, keyPrefix })` accepts `nodeRedisClient(redis)` (for `node-redis`), `ioRedisClient(redis)` (for `ioredis`), or any `RedisEvalClient` implementing `eval(script, keys, args)`.
- `dryRun` must be a boolean when provided; non-boolean values fail with `validation` before authorization or store calls.
- Throw `new PreEffectError(...)` only when the handler failed before attempting any side effect so the guard releases the lock cleanly. Call `await ctx.extendLease()` during long writes.

### Python (`stackdeck-mcp-writes`, import `stackdeck_mcp_writes`)

- `WriteGuard(store=store)` takes keyword-only arguments. Direct calls `guard.execute(...)` and `await guard.execute_async(...)` take keyword-only `input_value=...` (not `input=...`).
- `PostgresStore(pg_conn)` accepts an autocommit DB-API/`psycopg` connection directly (fails closed if `autocommit` is not `True`) or an autocommit callable `query_fn(sql, params) -> Sequence[Sequence[Any]]`.
- For async tools using `SqliteStore`, pass a database file path or `":memory:"` to `SqliteStore(...)` (not a `sqlite3.Connection`) so worker threads can access it safely, then call `store.close()` on shutdown.
- `RedisStore(client, key_prefix=...)` takes a redis-py client and keyword-only `key_prefix`.
- `@safe_write_tool(guard, name=..., resolve_scope=..., authorize=...)`: do not declare `idempotency_key`, `dry_run`, `intent`, `*args`, or `**kwargs` on the wrapped function. Annotate one parameter as `WriteContext` to receive `provider_key` and `extend_lease`. Set `async_tool=True` when registering a sync handler with official `mcp.server.fastmcp`. FastMCP requires an `idempotency_key` string even on `dry_run=True` preview calls.
- `dry_run` must be a `bool`; non-boolean values fail with `validation`. Raise `PreEffectError(...)` only before any side effect.

### Rust (`stackdeck-mcp-writes`, crate `stackdeck_mcp_writes`)

- Inputs and receipts use the crate's `JsonValue` enum (not `serde_json::Value`).
- Build requests with `ExecuteRequest { scope: Some(...), idempotency_key: Some(...), ..ExecuteRequest::new("op", input) }`.
- Four guard methods match optional hooks: `execute`, `execute_with_preview`, `execute_with_pre_effect` (returning `HandlerError::BeforeEffect(err)` or `HandlerError::MayHaveRun(err)`), and `execute_with_preview_and_pre_effect`. Handler error types must satisfy `E: From<WriteSafetyError>`.
- Call `ctx.extend_lease(Option<i64>)` during long writes.
