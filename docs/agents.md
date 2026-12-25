# StackDeck MCP Writes for agents

## Calling a write tool

1. Generate one `idempotency_key` per logical write. Use 1 to 200 printable ASCII characters without spaces.
2. After a transport timeout, retry with the same key and identical business arguments. Follow the tool's error code when it returns one.
3. Use `dry_run: true` for a preview. Supply a key if the tool schema requires one. The preview leaves the key available for the write.
4. Retry a key only while the write is younger than the server's spent-key retention (seven days by default). After that, the server may treat the same key and input as a new write. A delayed or resumed job past that age must stop retrying and reconcile instead: read the current state and record what actually happened.

| Result | Agent action |
| --- | --- |
| `validation` | Fix the invalid arguments or envelope fields. No key was bound. |
| `in_progress` | Wait for the suggested delay. Retry with the same key and input. |
| `conflict` | Keep the existing key tied to the original input. Verify any changed write with the user before creating a new key. |
| `expired` | The write already completed and its replay receipt expired. Check current state. Do not resend the write, even with a new idempotency key. |
| `replay_unavailable` | The write may have run. Retrieve its result through a read or ask for reconciliation. |
| `outcome_unknown` | Stop automated writes for this operation. Do not retry with a new idempotency key. Check with the provider or database using the original key and share the correlation ID if reconciliation needs help. |
| `approval_required` | Wait for the indicated approval. After approval, retry with the original key and input. |
| `forbidden` | Stop. Send the caller through the normal access or human review process if appropriate. |
| `store_error` | Wait for the store to recover. Retry with the same key and input. |
| `handler_error` | Stop and report the `correlation_id`. Do not assume the write did not happen unless a read confirms it. |

## Wrapping a server tool

Use the caller's verified tenant, workspace, or account identity to scope writes (never unverified request metadata or a shared OAuth application ID). Authorize the verified actor against the target resource before any preview, execution, or receipt replay. When an external write takes longer than its lease, extend the lease before it expires.

An expired lease keeps the key bound. A handler error returns `outcome_unknown` and the guard attempts to save a terminal marker. If the handler never attempted a side effect, signal it with `PreEffectError` in TypeScript or Python. In Rust, use `execute_with_pre_effect` and return `HandlerError::BeforeEffect(error)`. Pass `providerKey` or `provider_key` to the external provider for deduplication.

When a tool returns private data, project its receipt to a record ID and resolve it under the current caller's authorization. Verify a custom TypeScript store with `verifyWriteSafetyStore`. See the [specification](../SPEC.md) for language support and store behavior.

## Added in v0.2.0

An unchanged request can conflict if the server's binding context changes. Keep the original key and check the existing write with the server's operator. Binding context comes from the server and is part of the hash.

TypeScript and Python servers can reject a replay through `onReplay` or `on_replay` if the current actor lacks access to the resolved result. TypeScript captures the callback when `execute` starts. For PostgreSQL, a per-request client can enforce tenant isolation on receipts through row-level security. Python supports concurrent request-owned connections. Set `schemaName` or `schema_name` when the receipt table belongs to a specific PostgreSQL schema. If PostgreSQL raises SQLSTATE `40001` on a concurrent claim at `REPEATABLE READ` or `SERIALIZABLE`, roll back and retry the whole transaction with the same idempotency key.

Operators can use `listStuck` / `list_stuck` on memory, SQLite, PostgreSQL, or MySQL. Redis stores do not implement them. To get the next page, pass the last record's `cursor` with the same filters. Pass the listed key, input hash, and `revision` to `reconcile`. Complete a confirmed write with a recovered JSON receipt. Without receipt hooks, wrap the recovered result in the default envelope `{"kind":"write_receipt","version":1,"value":<result>}` so later retries replay it. A placeholder such as JSON `null` blocks a second write until spent-key retention lapses. Retries return `replay_unavailable` while the receipt lifetime lasts (default 24 hours), then `expired` until retention lapses (default 7 days). After that, the next call runs the write again. Release a key only when the write never occurred and the earlier worker can no longer perform it. If the revision has changed, fetch the current attempt and verify its outcome. See the [operator contract](../SPEC.md#7-operator-reconciliation).
