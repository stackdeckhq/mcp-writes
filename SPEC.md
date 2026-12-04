# StackDeck MCP Writes specification

Version 1 defines how a tool binds a write to an idempotency key and replays the receipt.

## 1. Language support

| Capability | TypeScript | Python | Rust |
| --- | --- | --- | --- |
| Minimum runtime | Node 22 | Python 3.10 | Rust 1.80 on Unix or Windows |
| Guard, canonical SHA-256, dry-run, and default JSON receipts | Yes | Yes | Yes |
| Authorization, provider idempotency key, and lease extension | Yes | Yes | Yes |
| Project and resolve compact receipts | Yes | Yes | Default receipts only |
| Human approval hooks | Yes | Yes | Application-managed |
| MCP adapter | MCP SDK with Zod | FastMCP, sync and async tools | Application-managed |
| Memory store | Included | Included | Included |
| SQLite and PostgreSQL stores | Included | Included | SQL schema constants |
| Redis store | Included | Included | Lua script and key encoding helpers |
| Runtime package dependencies | Zero | Zero | Zero |

The core TypeScript and Python packages use caller-provided database clients for SQLite, PostgreSQL, and Redis. The Rust crate is intentionally scoped to the core write guard, `MemoryStore`, `WriteStore` trait, and SQL/Lua constants; consumers implement `WriteStore` to connect a database, and new Rust adapter expansion is paused until external demand warrants it.

## 2. Request envelope

| Field | Contract |
| --- | --- |
| `idempotency_key` | One key per logical write. It is 1 to 200 ASCII bytes in the range `0x21` through `0x7E`. Direct guards and the TypeScript MCP adapter allow omission on a dry run. The Python FastMCP schema requires a string on every call. |
| `dry_run` | Boolean. Defaults to false. A preview validates and authorizes the request, then runs the preview hook without claiming the key or calling the write handler. |
| `intent` | Optional string containing a short reason. The input binding excludes it. |
| `input` | Required business arguments. MCP adapters separate the envelope fields from the business arguments. |

Choose `scope` from authenticated tenant, workspace, or account metadata. The key identifies a write within one `(scope, operation, idempotency_key)` tuple. Each operation has its own key namespace.

## 3. Input binding

Hash the canonical UTF-8 JSON envelope with SHA-256. Encode the digest as 64 lowercase hexadecimal characters.

```json
{"input":{"amount":500},"operation":"invoices.refund","scope":"workspace_1","version":1}
```

The guard captures a plain JSON snapshot before any asynchronous step. Authorize, preview, approval, and handler callbacks receive the same snapshot. Rust owns the input and borrows it immutably during callbacks.

- Objects require string keys and plain JSON values. Arrays require values at every index. The guard rejects custom serialization, accessors, undefined values, holes, and cycles. Business input may nest up to 128 array or object containers. The binding envelope is outside that limit.
- Sort keys by Unicode code point in ascending order. This v1 key ordering places BMP characters before astral characters. Leave Unicode text intact and reject unpaired surrogates.
- Use minimal JSON string escaping. Escape quotation marks, backslashes, and control characters. Use lowercase hexadecimal digits for Unicode control escapes.
- Encode finite IEEE 754 binary64 numbers using the ECMAScript shortest decimal rules from RFC 8785. Render negative zero as zero. Use fixed notation from `1e-6` through values below `1e21` by absolute magnitude. Use scientific notation outside that interval.
- Every wire number is interpreted as binary64. Parsers must accept integer tokens outside the safe integer range when they round to a finite binary64 value, including canonical output such as `9223372036854776000`. JavaScript numbers already have binary64 precision. Python normalizes larger integers during snapshotting. Rust's parser yields `JsonValue::Float` for larger integer tokens. Use `JsonValue::Float` when constructing those values directly. A tool that requires exact integers must validate them as safe integers or accept them as strings.

Examples and hashes are in [conformance/canonical-hash.json](conformance/canonical-hash.json).

## 4. Claim ownership and retention

A pending record holds its original input hash, creation time, current claim token, and lease deadline. A succeeded record holds the original input hash, completion time, receipt deadline, and spent-key deadline. It holds either a receipt or a terminal marker for an unavailable receipt.

1. Claim a missing key with an unpredictable, process-independent token. A key with a different input hash returns `conflict` while the claim or a spent record remains.
2. A live claim returns `in_progress` with a retry delay. After the lease expires, the same input returns `outcome_unknown`. The original owner can still record its outcome. A competing caller never takes over an expired claim.
3. Only the current owner may extend, complete, or release a pending claim. Extend a live lease from the store's current time and keep the later of the old and new deadlines. A completion with a token that already completed the same record acknowledges the previous completion.
4. On a successful completion, `ttlMs` controls replay duration. Its default is 24 hours. `spentKeyRetentionMs` controls the total retention measured from completion. Its default is seven days. It must be greater than or equal to `ttlMs`.
5. At or after the receipt deadline, the same input returns `expired` until the spent-key deadline. At the spent-key deadline, the store may treat the tuple as a new write. Pending claims and unavailable receipt markers keep their bindings until an operator reconciles them. A terminal marker returns `replay_unavailable`.
6. Redis sets the expiry of a completed receipt to its spent-key retention. Redis deployments need persistence and a policy that prevents early key eviction. SQLite and PostgreSQL expose `purgeExpired(beforeMs)` or `purge_expired(before_ms)` to delete rows with a receipt whose spent-key deadline is at or before the cutoff. Both include an `expires_at_ms` index.

The default lease is 30 seconds. Durations must be positive safe integers in milliseconds. Timestamps and computed deadlines must be non-negative safe integers. PostgreSQL uses `clock_timestamp()` and Redis uses `TIME` for ownership and expiry decisions. An explicit test clock overrides server time.

### Redis keys and records

Starts with the configured prefix, which defaults to `mcp-writes:`. Encode each field of the tuple as UTF-8. Leave only bytes in `[A-Za-z0-9._~-]` unescaped. Use an uppercase `%XX` triplet for each other byte, including `!`, `:`, spaces, and each byte of a multibyte character. Join the three encoded fields with literal colons. See [conformance/redis-keys.json](conformance/redis-keys.json).

The scripts store receipt JSON in an opaque UTF-8 hash field. They inspect record status and required fields before mutation. Invalid records return `store_error`. Reconcile any pre-release Redis records before upgrading. The upgrade changes both the record format and the encoding of keys containing punctuation such as `!`.

### SQL receipt details

Initialize the store before handling requests. SQLite store calls use a connection outside application transactions. PostgreSQL calls require independently committed statements. The PostgreSQL adapter reads `receipt_json::text` and parses it once. SQL `NULL` marks a missing receipt. JSON `null` and the JSON strings `"null"` and `"refund_1"` are replayable values. PostgreSQL JSONB restricts some string code points, including U+0000. Project those results to a receipt ID.

## 5. Guard and provider behavior

- Run the optional `authorize` callback for every call after binding the input and before privacy-sensitive work. When configured, the guard requires a true decision before preview, replay, or execution.
- For a new write, acquire a claim before consulting the optional human approval hook. Check the decision, then request approval while holding the claim. Deduplicate requests in the approval service using the supplied `approvalKey` or `approval_key`. This is `mcpa_` plus the lowercase SHA-256 digest of the canonical JSON array `[scope, operation, idempotency_key, input_hash]`. The guard releases the claim after a pending or denied decision. A failed release surfaces as `store_error`.
- Pass the handler's `providerKey` or `provider_key` to the downstream provider as its idempotency key. The key is `mcpw_` plus the lowercase SHA-256 digest of the canonical JSON array `[scope, operation, idempotency_key]`. The handler can extend its lease before a long operation.
- A handler error, including a failed lease extension, means the write may have run. The guard attempts to persist an unavailable receipt marker and returns non-retryable `outcome_unknown`. If the store cannot persist the marker, the original claim still prevents another execution. The guard releases a claim only for a failure known to precede the write. A handler can signal this with `PreEffectError` in TypeScript or Python. In Rust, return `HandlerError::BeforeEffect(error)` from a handler passed to `execute_with_pre_effect` or `execute_with_preview_and_pre_effect`.
- After the handler returns, the guard makes up to three completion attempts for store exceptions. If the store cannot confirm completion, return `outcome_unknown`. A superseded claim token yields `outcome_unknown` with reason `lease_lost`. Keep the claim in either case for reconciliation.
- Python's `execute_async` waits for receipt projection and completion to settle before propagating caller cancellation. It awaits asynchronous store methods and runs synchronous store I/O in worker threads.
- TypeScript and Python accept receipt projection and resolution as a pair. A projection failure after a successful handler writes only the terminal marker, then returns `replay_unavailable`. A resolver failure also returns `replay_unavailable`. It preserves the original receipt. The default JSON receipt has the shape `{"kind":"write_receipt","version":1,"value":...}`.

## 6. Error behavior

MCP adapters signal write errors with the protocol's tool error flag. The error content includes a stable message and correlation ID. The server-side error hook receives the exception, including its cause when the guard wraps a handler failure. Typed errors use `status` on the wire.

| Code | HTTP status | Retryable | Meaning |
| --- | --- | --- | --- |
| `validation` | 400 | false | The request is invalid. |
| `forbidden` | 403 | false | The caller lacks access or a human declined the write. |
| `conflict` | 409 | false | The tuple is bound to different input. |
| `in_progress` | 409 | true | Wait and retry with the same key and input. |
| `expired` | 409 | false | The receipt expired. Read current state before starting another write. |
| `replay_unavailable` | 409 | false | The write ran or may have run and its receipt cannot be replayed. Reconcile through a read. |
| `approval_required` | 428 | false | Wait for approval and then retry with the same key and input. |
| `store_error` | 503 | true | A store or approval coordination step failed before the handler ran. Retry with the same key and input after recovery. |
| `outcome_unknown` | 500 | false | The write may have run. Reconcile with the provider or database before retrying. |

An unexpected callback exception outside execution may reach the MCP caller as `handler_error` with a correlation ID and `retryable: false`. Data from exception messages stays server-side.
