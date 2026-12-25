# StackDeck MCP Writes specification

Version 1 defines how a tool binds a write to an idempotency key and replays the receipt.
The optional binding context, replay hook, request-scoped PostgreSQL client, and operator APIs shipped in v0.2.0.

## 1. Language support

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

The core TypeScript and Python packages use caller-provided database clients for SQLite, PostgreSQL, MySQL and Redis. The Rust crate is intentionally scoped to the core write guard, `MemoryStore`, `WriteStore` trait, and SQL/Lua constants; consumers implement `WriteStore` to connect a database, and new Rust adapter expansion is paused until external demand warrants it.

## 2. Request envelope

| Field | Contract |
| --- | --- |
| `idempotency_key` | One key per logical write. It is 1 to 200 ASCII bytes in the range `0x21` through `0x7E`. Direct guards and the TypeScript MCP adapter allow omission on a dry run. The Python FastMCP schema requires a string on every call. |
| `dry_run` | Boolean. Defaults to false. A preview validates and authorizes the request, then runs the preview hook without claiming the key or calling the write handler. |
| `intent` | Optional string containing a short reason. The input binding excludes it. |
| `input` | Required business arguments. MCP adapters separate the envelope fields from the business arguments. |

Every invocation, including a preview, requires a non-empty `scope`. Omitted or blank scope returns `validation` (400). Single-tenant callers may opt into the literal scope `default` for omitted scopes with `allowDefaultScope: true`, `allow_default_scope=True`, or Rust's `with_allow_default_scope(true)`. Configure the opt-in separately on MCP tools. A configured `resolveScope` or `resolve_scope` takes precedence. An empty, missing, or invalid resolver result always returns `forbidden` (403), even with the opt-in.

Choose `scope` from authenticated tenant, workspace, or account metadata. The key identifies a write within one `(scope, operation, idempotency_key)` tuple. Each operation has its own key namespace.

## 3. Input binding

Hash the canonical UTF-8 JSON envelope with SHA-256. Encode the digest as 64 lowercase hexadecimal characters.

```json
{"input":{"amount":500},"operation":"invoices.refund","scope":"workspace_1","version":1}
```

The guard captures a plain JSON snapshot before any asynchronous step. Authorize, preview, approval, and handler callbacks receive the same snapshot. Rust owns the input and borrows it immutably during callbacks.

An application may supply extra server-controlled context through `bindingContext` (TypeScript) or `binding_context` (Python and Rust) on a direct guard call. Add the field as `bindingContext` in the v1 envelope and canonicalize it using the same rules as the business input. Each value has its own 128-container depth limit. Omit the field when absent (including top-level `undefined` in TypeScript). Explicit JSON `null` is hashed; use `None` in Python or `Some(JsonValue::Null)` on a Rust request to include it. Nested `undefined` in TypeScript is invalid. Object key order has no effect.

MCP tools use `name` as the operation unless an explicit `operation` is supplied. Both MCP adapters resolve scope before snapshotting the business payload. An unresolved scope from a resolver returns `forbidden` (403) even when the payload exceeds the configured limits. TypeScript also resolves scope before parsing. Untyped parser exceptions become `validation` (400). Typed exceptions keep their codes. The adapter calls `resolveBindingContext(input, extra)` or `resolve_binding_context(data, server_ctx)` with the business payload and server context. On replay it invokes `onReplay(result, input, writeContext, extra)` or `on_replay(result, data, write_ctx)` after receipt resolution. Python authorization and preview callbacks accept either `(data, write_ctx)` or `(data, write_ctx, server_ctx)` where `server_ctx` is injected only when the third positional parameter is required (no default value and not `*args`).

### What the hash sees

The hash covers the value the guard receives, not the raw text the agent sent. TypeScript `registerSafeWriteTool` without `parseInput` lets the MCP SDK validate arguments with the Zod `inputSchema` first. The guard then hashes the validated value, with defaults applied. Whether unknown keys are stripped depends on the schema mode. A default `z.object` strips them, so they never reach the hash. `z.looseObject` or `.passthrough()` keeps them, so changing an extra field on a retry returns `conflict`. An omitted field and its explicit default value hash the same and replay cleanly. With `parseInput`, the guard hashes the value the parser returns. `wrapMcpWriteTool` without `parseInput` runs no schema. It hashes the raw arguments with only the envelope fields removed, so an omitted field and an explicit default hash differently. Python `safe_write_tool` hashes the bound function arguments after Python applies parameter defaults.

Every default must be deterministic. A per-call default factory such as Zod `.default(() => randomUUID())`, `.default(() => new Date().toISOString())`, or a Pydantic `Field(default_factory=...)` returning a fresh UUID or timestamp changes the hash on every call. Each retry then returns `conflict` instead of a replay. Generate such values inside the handler, or derive them from the idempotency key or the provider key.

A schema change can also change the hash of a retry. Adding a field with a default, changing a default, or changing how a field is parsed makes an in-flight retry from the old schema return `conflict`. Keys stay bound for the spent-key retention window. Within that window, use expand and contract deploys. First ship a schema that accepts both shapes and hashes them the same way. Remove the old shape only after the retention window has passed.

Binding context is outside the MCP argument envelope. The tuple and provider key still use `scope`, `operation`, and `idempotency_key`. A valid retry must supply the same context as the original write. Adding, removing, or changing the context while the same tuple is bound returns `conflict`.

- Objects require string keys and plain JSON values. Arrays require values at every index. The guard rejects custom serialization, accessors, undefined values, holes, and cycles. Business input may nest up to 128 array or object containers. The binding envelope is outside that limit.
- Sort keys by Unicode code point in ascending order. This v1 key ordering places BMP characters before astral characters. Leave Unicode text intact and reject unpaired surrogates.
- Use minimal JSON string escaping. Escape quotation marks, backslashes, and control characters. Use lowercase hexadecimal digits for Unicode control escapes.
- Encode finite IEEE 754 binary64 numbers using the ECMAScript shortest decimal rules from RFC 8785. Render negative zero as zero. Use fixed notation from `1e-6` through values below `1e21` by absolute magnitude. Use scientific notation outside that interval.
- Every wire number is interpreted as binary64. Parsers must accept integer tokens outside the safe integer range when they round to a finite binary64 value, including canonical output such as `9223372036854776000`. JavaScript numbers already have binary64 precision. Python normalizes larger integers during snapshotting. Rust's parser yields `JsonValue::Float` for larger integer tokens. Use `JsonValue::Float` when constructing those values directly. A tool that requires exact integers must validate them as safe integers or accept them as strings.

Examples and hashes are in [conformance/canonical-hash.json](conformance/canonical-hash.json).

### Resource limits

Each business input, binding context and receipt defaults to 16 MiB of canonical UTF-8 JSON and 1,000,000 nodes. Count each JSON value including the root and containers. Count every occurrence of shared values. Keys, delimiters and escapes contribute bytes. Keys do not add nodes. The binding envelope is excluded. The default receipt includes its wrapper.

Use positive integers for `maxInputBytes`, `maxInputNodes`, `maxReceiptBytes` and `maxReceiptNodes` in TypeScript or their snake_case equivalents in Python. Rust provides `with_input_limits(bytes, nodes)` and `with_receipt_limits(bytes, nodes)`. An oversized input or binding context fails with `validation` before claiming. After the handler succeeds, an oversized receipt follows the projection failure path. Persist the terminal unavailable marker and return `replay_unavailable`. If persistence fails, the usual completion recovery rules apply.

Memory stores are unbounded by default. Set `maxEntries` in TypeScript, `max_entries` in Python or `MemoryStore::with_max_entries` in Rust. At capacity, a new claim can reclaim completed entries past spent-key retention. If still full, return `store_error`. Preserve existing keys, including expired leases, unavailable markers and retained spent keys.

## 4. Claim ownership and retention

A pending record holds its original input hash, creation time, current claim token, and lease deadline. A succeeded record holds the original input hash, completion time, receipt deadline, and spent-key deadline. It holds either a receipt or a terminal marker for an unavailable receipt.

1. Claim a missing key with an unpredictable, process-independent token. Use a new token for every attempt, including from a custom `generateId` / `generate_id`. A repeated token can let two attempts own the same key. A key with a different input hash returns `conflict` while the claim or a spent record remains.
2. A live claim returns `in_progress` with a retry delay. After the lease expires, the same input returns `outcome_unknown`. The original owner can still record its outcome. A competing caller never takes over an expired claim.
3. Only the current owner may extend, complete, or release a pending claim. Extend a live lease from the store's current time and keep the later of the old and new deadlines. A completion with a token that already completed the same record acknowledges the previous completion.
4. On a successful completion, `ttlMs` controls replay duration. Its default is 24 hours. `spentKeyRetentionMs` controls the total retention measured from completion. When omitted, use the larger of the TTL and the configured retention default (seven days unless overridden). This also applies to operator reconciliation. An explicit retention shorter than the TTL fails validation.
5. At or after the receipt deadline, the same input returns `expired` until the spent-key deadline. At the spent-key deadline, the store may treat the tuple as a new write. Pending claims and unavailable receipt markers keep their bindings until an operator reconciles them. A terminal marker returns `replay_unavailable`.
6. Redis sets the expiry of a completed receipt to its spent-key retention. Redis deployments need persistence and a policy that prevents early key eviction. SQLite, PostgreSQL and MySQL expose `purgeExpired(beforeMs)` or `purge_expired(before_ms)` to delete rows with a receipt whose spent-key deadline is at or before the cutoff. SQLite and PostgreSQL include an `expires_at_ms` index.

The default lease is 30 seconds. Durations must be positive safe integers in milliseconds. Timestamps and computed deadlines must be non-negative safe integers. PostgreSQL uses `clock_timestamp()`, MySQL uses `UTC_TIMESTAMP(3)` and Redis uses `TIME` for ownership and expiry decisions. An explicit test clock overrides server time.

### Redis keys and records

Starts with the configured prefix, which defaults to `mcp-writes:`. Encode each field of the tuple as UTF-8. Leave only bytes in `[A-Za-z0-9._~-]` unescaped. Use an uppercase `%XX` triplet for each other byte, including `!`, `:`, spaces, and each byte of a multibyte character. Join the three encoded fields with literal colons. See [conformance/redis-keys.json](conformance/redis-keys.json).

The scripts store receipt JSON in an opaque UTF-8 hash field. They inspect record status and required fields before mutation. Invalid records return `store_error`. Reconcile any pre-release Redis records before upgrading. The upgrade changes both the record format and the encoding of keys containing punctuation such as `!`.

### SQL receipt details

The PostgreSQL store requires PostgreSQL 12 or newer (for `WITH ... AS MATERIALIZED`). For a new default table, run `0001_init.sql` then `0002_stuck_partial_index.sql` from `migrations/postgres/` or `migrations/sqlite/` as the schema owner. The application can skip `init()`. Existing installations with the retention column can apply both files idempotently. For older tables, upgrade the retention column with privileged `init()` first. On busy PostgreSQL tables, use the concurrent index form described in the second file outside a transaction. The schema exports include expiry, retention and ordered partial indexes. PostgreSQL initialization submits one statement per call. Claims and lease extensions sample the server clock once per statement.

MySQL requires 8.0.16 or newer, InnoDB and a utf8mb4 connection. Run `migrations/mysql/0001_init.sql` or call `init()` once outside a transaction because MySQL DDL commits implicitly. The database name uses the same schema option and identifier rules as PostgreSQL. MySQL stores raw JSON in LONGTEXT. SQL NULL marks an unavailable receipt. The retention and stuck indexes cover all rows. The primary key uses utf8mb4_bin. Scope and operation allow 191 code points each, keys 200, and claim tokens 128. Key components cannot end in an ASCII space because the collation ignores trailing spaces. Each timed operation samples server time once unless the caller supplies a clock.

TypeScript exports `createMysqlStore` and `mysql2Client` from `@stackdeck/mcp-writes/stores/mysql`. Wrap a mysql2 promise pool or connection with `mysql2Client`. For TypeORM or Drizzle, resolve a client bound to the current transaction whose `query(sql, values)` accepts `?` placeholders and returns `{ rows, affectedRows }`. Use an empty array for mutations and zero for reads. Python's `MysqlStore` accepts a static autocommit DB-API connection, a `query_fn(sql, params)` returning tuple rows for reads and an affected row count for writes, or a `client` resolver returning either. Python uses `%s` placeholders.

Custom MySQL clients must return non-null text values as strings, including `status`, `claim_token`, `input_hash` and `receipt_json`. Preserve SQL NULL. The store reads the row back to verify a new claim. Returning bytes for the claim fields can make that check fail with `store_error`.

If you call the store directly, pass the full SHA-256 digest as 64 lowercase hexadecimal characters in `inputHash` (TypeScript) or `input_hash` (Python). The guards already do this. MySQL stores `input_hash` as `CHAR(64)`. With `PAD_CHAR_TO_FULL_LENGTH` enabled, MySQL returns shorter values padded with spaces. The returned hash then differs from the one you supplied, so a fresh claim can return `in_progress` instead of `claimed`.

Initialize the store before handling requests. SQLite store calls use a connection outside application transactions. With a static PostgreSQL or MySQL client, use independently committed statements. With a resolver, the adapter resolves one client per store operation and uses it for every query in that operation. The application owns connection lifetime, tenant setup, and transaction boundaries. For a database-only effect, commit the business write and receipt together. For an external effect, commit claims separately so a rollback cannot clear a claim after an external write.

If your application owns the PostgreSQL transaction, concurrent claims on the same key can raise a serialization failure (SQLSTATE `40001`) at `REPEATABLE READ` or `SERIALIZABLE`. If the guard reports `store_error` during a claim, check the database error in `cause` (TypeScript) or `__cause__` (Python) for `40001`. On that code, roll back and retry the whole transaction with the same idempotency key. Retrying `claim` alone cannot refresh the transaction's snapshot. At the default `READ COMMITTED` level, this race does not cause a serialization failure.

A MySQL claim holds an exclusive lock on its key until the caller's transaction ends, even when it replays. If one transaction claims several keys, claim them in the same order everywhere. On `ER_LOCK_DEADLOCK`, MySQL has rolled the transaction back, so retry the whole transaction with the same keys.

Use `schemaName` in TypeScript or `schema_name` in Python to target an existing PostgreSQL schema explicitly. Schema names follow the table name rules. The first character must be a lowercase ASCII letter or underscore. The remaining characters can also include digits, up to 63 characters total. With no schema option, PostgreSQL resolves the table via its search path. Python serializes calls through a static DB-API connection. With a resolver, provide a connection owned by each request or manage shared connection access in the application.

For PostgreSQL row-level security (RLS), set tenant context from verified identity on the resolved connection. Use a non-owner role without `BYPASSRLS`. Write the policy to deny reads and writes when tenant context is missing. Use transaction-local settings or reset tenant state before reusing a connection. Initialize the schema with a separate privileged client.

The PostgreSQL adapter reads `receipt_json::text` and parses it once. SQL `NULL` marks a missing receipt. JSON `null` and the JSON strings `"null"` and `"refund_1"` are replayable values. PostgreSQL JSONB restricts some string code points, including U+0000. Project those results to a receipt ID.

## 5. Guard and provider behavior

- Run the optional `authorize` callback for every call after binding the input and before privacy-sensitive work. When configured, the guard requires a true decision before preview, replay, or execution.
- For a new write, acquire a claim before consulting the optional human approval hook. Check the decision, then request approval while holding the claim. Deduplicate requests in the approval service using the supplied `approvalKey` or `approval_key`. This is `mcpa_` plus the lowercase SHA-256 digest of the canonical JSON array `[scope, operation, idempotency_key, input_hash]`. The guard releases the claim after a pending or denied decision. Unexpected exceptions from approval check or request become retryable `store_error` with the original cause. Preserve typed safety errors. Release the claim before returning. A failed release surfaces as `store_error`.
- Pass the handler's `providerKey` or `provider_key` to the downstream provider as its idempotency key. The key is `mcpw_` plus the lowercase SHA-256 digest of the canonical JSON array `[scope, operation, idempotency_key]`. The handler can extend its lease before a long operation.
- A handler error, including a failed lease extension, means the write may have run. The guard attempts to persist an unavailable receipt marker and returns non-retryable `outcome_unknown`. If the store cannot persist the marker, the original claim still prevents another execution. Keep `handler_failed` as the reason even then. TypeScript and Python retain the handler exception as the cause and expose the marker failure separately as `storeError` or `store_error` for server diagnostics. Rust exposes only the reason for generic handler failures. The guard releases a claim only for a failure known to precede the write. A handler can signal this with `PreEffectError` in TypeScript or Python. Its optional `code` defaults to `validation`. A custom code preserves claim release. TypeScript recognizes safety and pre-effect errors across installed package copies using the global symbol registry. In Rust, return `HandlerError::BeforeEffect(error)` from a handler passed to `execute_with_pre_effect` or `execute_with_preview_and_pre_effect`.
- After the handler returns or throws, retry only completion on store exceptions. The default delays before each attempt are `[0, 50, 150, 400, 1000]` milliseconds. Configure `completionRetryDelaysMs`, `completion_retry_delays_ms` or Rust `with_completion_retry_delays_ms` with a nonempty sequence of integers from 0 to 2147483647. `[0]` makes one immediate attempt. Sample time again after each delay, respecting explicit clock overrides. If the store cannot confirm completion, return `outcome_unknown`. A superseded claim token yields `outcome_unknown` with reason `lease_lost`. Keep the claim in either case for reconciliation.
- Python's `execute_async` waits for receipt projection and completion to settle before propagating caller cancellation. It awaits asynchronous store methods and runs synchronous store I/O in worker threads.
- TypeScript and Python accept receipt projection and resolution as a pair. A projection failure after a successful handler writes only the terminal marker, then returns `replay_unavailable`. A resolver failure also returns `replay_unavailable`. It preserves the original receipt. The default JSON receipt has the shape `{"kind":"write_receipt","version":1,"value":...}`.
- On a direct TypeScript or Python guard call, `onReplay(result, input, context)` or `on_replay(result, input, context)` runs after successful receipt resolution and before delivering the result. TypeScript captures the callback at entry to `execute`. Use it for checks that need resolved data. A thrown error blocks delivery and preserves the receipt. The hook is skipped on fresh execution, preview, and failed receipt resolution. Python async callbacks require `execute_async`.

### Guard events

TypeScript `onEvent` and Python `on_event` receive one `WriteGuardEvent` per transition after the input hash is available. The guard records `claim` on new ownership and `release` after successful release. It reports `dry_run`, `complete`, `replay` or the typed error code from section 6 as the final outcome. Callbacks run in order after the invocation settles, before returning to the caller. Exceptions are ignored. Use Python `execute_async` for awaitable observers.

Events contain only `type`, `operation`, `scope`, `correlationId`, `inputHash` and an optional `reason` (snake case in Python). An `outcome_unknown` event sets `reason` to one of `lease_expired`, `handler_failed`, `lease_lost` or `completion_failed`. Any other reason is dropped, and other event types omit it (`None` in Python). Use opaque identifiers without personal data or secrets. Events omit raw keys, input, intent, results, previews, receipts and exception details.

Listeners fire only after the invocation settles, so an event never reports a write that is still running. The guard has no background timer. It observes an expired lease lazily, on the next call that uses the same key, and reports `outcome_unknown` with reason `lease_expired` on that call. The guard awaits each listener before it returns to the caller. Keep listeners fast: push events onto a queue or buffer and do slow I/O elsewhere, instead of awaiting a network call inside the listener.

## 6. Error behavior

Each invocation accepts an optional `correlationId` (TypeScript) or `correlation_id` (Python and Rust). The guard generates an ID when omitted. Contexts, outcomes and guard errors carry the same ID. It does not participate in the hash, provider key or replay identity. MCP adapters allocate a fresh `corr_` ID at entry, including for malformed calls, and reuse it in the error hook and public `correlation_id`. To join an upstream trace, pass a synchronous `resolveCorrelationId(extra)` in TypeScript or `resolve_correlation_id(server_ctx)` in Python. A returned string replaces the generated ID. `undefined` or `None` keeps the generated ID. A value that is not a non-empty UTF-8 string of at most 200 bytes returns `validation` under the generated ID. Both resolvers receive only the server request context (not tool arguments) and must be synchronous so correlation resolution does not add an `await` before envelope capture.

MCP adapters signal write errors with the protocol's tool error flag. The error content includes a stable message and correlation ID. The server-side error hook receives the exception, including its cause when the guard wraps a handler failure. Typed errors use `status` on the wire.

| Code | HTTP status | Retryable | Meaning |
| --- | --- | --- | --- |
| `validation` | 400 | false | The request is invalid. |
| `forbidden` | 403 | false | The caller lacks access or a human declined the write. |
| `conflict` | 409 | false | The tuple is bound to different input. Do not generate a new idempotency key without confirming the intended write. |
| `in_progress` | 409 | true | Wait and retry with the same key and input. |
| `expired` | 409 | false | The write already completed and its replay receipt expired. Check current state. Do not resend the write, even with a new idempotency key. |
| `replay_unavailable` | 409 | false | The write ran or may have run and its receipt cannot be replayed. Reconcile through a read. |
| `approval_required` | 428 | false | Wait for approval and then retry with the same key and input. |
| `store_error` | 503 | true | A store or approval coordination step failed before the handler ran. Retry with the same key and input after recovery. |
| `outcome_unknown` | 500 | false | The write may have run. Stop automatic retries and do not retry with a new idempotency key. Reconcile with the provider or database first. |

The public MCP messages for `outcome_unknown` and `conflict` address an autonomous agent directly. Both tell it not to mint a fresh idempotency key, because a new key would bypass the guard and could repeat a write that already ran. All three languages use the same text, locked by [conformance/write-guard.json](conformance/write-guard.json).

An unexpected callback exception outside execution may reach the MCP caller as `handler_error` with a correlation ID and `retryable: false`. Data from exception messages stays server-side.

### HTTP adapter

The TypeScript `@stackdeck/mcp-writes/http` adapter reads `Idempotency-Key` case-insensitively. It splits combined comma-separated header values, trims values, treats empty values as absent and rejects distinct keys with `validation`, so HTTP `Idempotency-Key` headers must not contain commas. The adapter passes the same correlation ID to the guard, error hook and `X-Correlation-Id` response header.

Success returns 200 with the result or preview. Replays include `Idempotency-Replayed: true`. Typed errors return their status with the same public view as the MCP adapter: `code`, a stable public `message`, `status`, `retryable` and only allowlisted `details` (`approval_id`, `idempotency_key`, `input_hash`, `operation`, `retry_after_ms`, `field`, `reason` and `preview`). Server-side messages, other details and causes stay out of the response, including those from a custom `PreEffectError`. For `in_progress`, round `retry_after_ms` up to whole seconds for `Retry-After`. Unexpected exceptions become non-retryable 500 `handler_error` responses without exception text. See [client retry guidance](docs/clients.md).

TypeScript `verifyWriteSafetyStore` and Python `verify_write_safety_store` and `verify_write_safety_store_async` check replay, conflict, scope isolation, overlapping claims, expired ownership, pre-effect release and receipt expiry using a fresh store per check.

## 7. Operator reconciliation

TypeScript and Python memory, SQLite, PostgreSQL and MySQL stores expose `listStuck` / `list_stuck` and `reconcile`. For Redis and Rust, the application handles operator reconciliation. `RedisStore` does not implement either method. When it saves a terminal unavailable marker, it calls `PERSIST` on the key, so the key never expires and stays stuck until an operator inspects and repairs it directly in Redis. Use a SQL store for built-in reconciliation.

- List returns expired in-progress leases (`lease_expired`) and succeeded rows with terminal unavailable markers (`replay_unavailable`). Each record includes its key, input hash, status, reason, timestamps, opaque `revision`, and opaque `cursor`.
- List orders records by ascending creation time, scope, operation, then idempotency key. It compares text by byte order in the UTF-8 key encoding. The limit defaults to 100 and accepts 1 through 1000. To continue, pass the previous page's last `cursor` with the same scope and operation filters. The next page starts strictly after that position. Listing reflects the rows visible at each call. Hold the observation time fixed if you want to use the same lease cutoff for each page. A malformed cursor returns `validation`.
- Reconcile requires the row's key, input hash, and `revision`. It atomically checks all three and that the attempt is still stuck. The revision is derived from the status, creation time, lease expiration, completion time, and claim token. It exposes only a digest of those values. Each claim attempt needs its own token. PostgreSQL, MySQL and SQLite compute revisions from existing columns.
- Use `complete` with a JSON receipt, including JSON null when appropriate, to replace the stuck state, clear the old claim token, and start new receipt and retention windows. A successful `release` deletes the record. The next write request with the same scope, operation, and key, with any input, starts a new attempt and can run the write again. A missing row, changed revision, hash mismatch, live lease, or replayable receipt returns `{ updated: false }` in TypeScript or `False` in Python.
- A missing or malformed revision, an unsupported action, a missing completion receipt, and invalid timing values return `validation`. Receipt lifetime and spent-key retention must be positive safe integers. Retention must cover the receipt lifetime. An explicit observation time must be a non-negative safe integer.
- `reconcile` stores the `complete` receipt exactly as given. Replay reads it the same way as a receipt the guard saved. Without receipt hooks, the guard saves and replays only the default envelope `{"kind":"write_receipt","version":1,"value":<result>}` and returns `value` on replay. To restore replay, wrap the recovered result in that envelope. With `projectReceipt` / `project_receipt`, save the projected shape that `resolveReceipt` / `resolve_receipt` accepts. Any other receipt, including a placeholder, is saved as an ordinary receipt with fresh receipt and retention windows. Later calls with the same key return `replay_unavailable` while the receipt lifetime lasts (default 24 hours), then `expired` until spent-key retention lapses (default 7 days). After retention lapses, the key is free and the next call runs the write again.
- Restrict calls to authorized operators. Confirm the outcome through the provider or database. If the write already happened and you can recover a receipt, use `complete` with that receipt in the envelope above. If the write happened but no receipt can be recovered, never use `release`. Use `complete` with a placeholder receipt such as JSON null, or leave the row stuck. Use `release` only after confirming that no effect occurred and that the original worker can no longer perform it.

See [replay and reconciliation vectors](conformance/operator-replay.json).
