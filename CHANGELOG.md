# Changelog

## 0.5.0 (2026-12-23)

- Fix MySQL `ER_LOCK_DEADLOCK` when concurrent caller-owned transactions reuse a key past its spent-key retention. A claim now takes the row's exclusive lock in its first statement instead of upgrading the shared lock `INSERT IGNORE` takes. One transaction reclaims the key and the rest replay its new receipt. New keys cost one extra read, and open transactions that replay the same key now wait for each other. A transaction that claims several keys, replays included, must claim them in a consistent order to avoid deadlocks. The live MySQL test covers new, finished, expired and distinct keys at three isolation levels.
- Document that every claim attempt needs its own claim token, which matters if you supply `generateId` or call a store directly. MySQL stores now also check the input hash before confirming a claim.
- Strengthen the public `outcome_unknown` and `conflict` messages in all three languages. Both now tell an autonomous agent not to retry with a new idempotency key. Conformance vectors lock the text.
- Rust now returns the same `conflict` message when the key is bound to different input while a claim is in progress.
- Add `resolveCorrelationId` to the TypeScript MCP adapter and `resolve_correlation_id` to the Python adapter so a tool can reuse an upstream trace ID.
- Add an optional `reason` to TypeScript and Python guard events. It is set only on `outcome_unknown`, from a fixed allowlist.
- Document what the input hash sees after schema validation, why defaults must be deterministic, and how to change schemas safely while keys stay bound.
- **Security** HTTP error responses now use the same public view as MCP errors. They return stable public messages and only allowlisted details, so internal store action names, custom `PreEffectError` messages, and custom details stay on the server. Only allowlisted public details reach the client, such as `field` on a `validation` error.
- Document the default receipt envelope for operator reconciliation, the seven-day retry deadline for delayed clients and jobs, that HTTP `Idempotency-Key` headers must not contain commas, and that Redis stores keep unavailable receipts with `PERSIST` and have no built-in reconciliation.
- Add a file-backed SQLite example that replays a saved receipt after a restart.

## 0.4.2 (2026-12-14)

- Fix MySQL InnoDB lock-upgrade deadlocks (`ER_LOCK_DEADLOCK`) when concurrent caller-owned transactions claim or replay an active or completed key. Contended claims now read the committed row with `SELECT ... FOR SHARE` and only run `UPDATE` when a row is actually expired.
- Add a live MySQL 8.4 service and 10-way concurrent transaction stress test to CI.

## 0.4.1 (2026-12-14)

- Fix Python sdist test discovery outside the monorepo so PyPI and crates.io publish in sync with npm.

## 0.4.0 (2026-12-14)

- Export TypeScript HTTP helpers for header extraction, replay responses, retry delays and correlated errors. See [browser and API retries](docs/clients.md).
- Add Python sync and async store verifiers covering the seven TypeScript baseline checks.
- Resolve Python MCP tool scope before checking payload limits. An unresolved tenant now returns 403 even for oversized input.
- Add MySQL stores for TypeScript and Python with transaction client resolvers, lease recovery, operator reconciliation and retention cleanup. The mysql2 adapter uses the caller's driver.
- Add a MySQL migration and matching TypeScript, Python and Rust schema constants. Runtime dependencies remain unchanged.

## 0.3.0 (2026-12-14)

- Add versioned PostgreSQL and SQLite migrations, retention indexes and partial indexes for stuck writes. PostgreSQL initialization sends single statements and lease operations use one clock reading per statement.
- Bound inputs and receipts by canonical UTF-8 size and node count in all three guards. Oversized receipts preserve the completed key. Memory stores now support optional capacity limits.

- Configure completion retries in all three guards. The default now allows five attempts over 1.6 seconds of backoff. Rust refreshes the timestamp on every attempt.
- Preserve handler failure diagnostics if saving the unavailable receipt marker fails. Omitted spent-key retention now grows with long TTLs, including during reconciliation.
- TypeScript and Python wrap unexpected approval outages as retryable store errors and offer optional guard lifecycle events without exposing write payloads.

- **Breaking** Require explicit non-empty scopes across all three guards and both MCP adapters. Single-tenant users can opt into the default scope. Unresolved tenants now return 403.
- Carry one correlation ID through each invocation, including guard errors, MCP diagnostics and public responses. Direct callers can supply their own ID.
- Add MCP operation overrides, binding context resolvers and replay hooks. Python authorization and preview hooks receive FastMCP Context when they declare a required third positional parameter (defaulted third parameters and `*args` are preserved untouched). TypeScript resolves scope before parsing, reports parser failures as validation errors and sends malformed calls to the error hook.
- Support custom pre-effect error codes in TypeScript and Python. TypeScript recognizes safety and pre-effect errors across duplicate package copies.

## 0.2.0 (2026-12-05)

- Bind server-controlled JSON context to the canonical input hash in TypeScript, Python, and Rust. Omitted context keeps the original hash. Explicit JSON null is included, and changed context conflicts on a bound key.
- Add `onReplay` and `on_replay` on direct guards. These hooks can reject a resolved replay while preserving the stored receipt. TypeScript captures the callback when `execute` starts.
- Resolve a PostgreSQL client per store call in TypeScript and Python. Python request connections operate independently so one request waiting on a database lock cannot block the other request from completing. Set `schemaName` or `schema_name` to target a specific PostgreSQL schema.
- List and reconcile expired leases and unavailable receipt markers on TypeScript and Python memory, SQLite, and PostgreSQL stores. Pass the row's `revision` to reconcile only the attempt you reviewed. Use the last row's `cursor` to page through results in creation and key order. PostgreSQL and SQLite use the existing table columns.
- Reconcile rejects unsupported actions, missing or malformed revisions, missing completion receipts, and invalid timing values with `validation`.
- Add shared hash, replay, reconciliation, and pagination cases. Live PostgreSQL tests cover forced row-level security, concurrent request connections, and same-named tables in separate schemas. Live PostgreSQL and Redis tests verify TypeScript and Python cross-replay in both directions.

### Upgrading from 0.1.0

- Add `binding_context` to Rust `ExecuteRequest` struct literals. Prefer `ExecuteRequest::new`, which defaults it to `None`.
- Custom TypeScript SQLite adapters typed as `SqliteDatabaseLike` must implement `all(...params)` on prepared statements to support `listStuck`.

## 0.1.0 (2026-12-04)
- Initial `SPEC.md` wire contract and state machine with canonical SHA-256 input binding, authorization hooks, dry-run previews, lease ownership, scoped provider idempotency keys, fail-closed `outcome_unknown` handling, explicit pre-effect release (`PreEffectError` / `HandlerError::BeforeEffect`), and replayable write receipts.
- Shared `conformance/` fixtures (`canonical-hash.json`, `redis-keys.json`, `write-guard.json`) verified across TypeScript, Python, and Rust.
- `@stackdeck/mcp-writes` TypeScript package (Node 22+, Node 22.13+ for `node:sqlite`, zero runtime dependencies): core guard, `@modelcontextprotocol/sdk` + Zod adapter (`registerSafeWriteTool`, `withWriteEnvelope`), `verifyWriteSafetyStore` testing harness, and Memory, SQLite, PostgreSQL, and Redis stores.
- `stackdeck-mcp-writes` Python package (Python 3.10+, zero runtime dependencies): sync and async `WriteGuard`, `@safe_write_tool` decorator (FastMCP and official `mcp.server.fastmcp` with `async_tool=True`), approval and receipt hooks, and Memory, SQLite, PostgreSQL, and Redis stores.
- `stackdeck-mcp-writes` Rust crate (Rust 1.80+, zero dependencies): canonical JSON, FIPS 180-4 SHA-256, `WriteGuard` (`execute`, `execute_with_preview`, `execute_with_pre_effect`, `execute_with_preview_and_pre_effect`), `WriteStore` trait, `MemoryStore`, and SQL/Lua constants.
- Agent docs (`docs/llms.txt`, `docs/agents.md`, `docs/SKILL.md`), runnable examples, and multi-language GitHub Actions CI.
