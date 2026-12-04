# Changelog

## Unreleased (v0.2.0)

- Bind server-controlled JSON context to the canonical input hash in TypeScript, Python, and Rust. Omitted context keeps the original hash. Explicit JSON null is included, and changed context conflicts on a bound key.
- Add `onReplay` and `on_replay` on direct guards. These hooks can reject a resolved replay while preserving the stored receipt.
- Resolve a PostgreSQL client per store call in TypeScript and Python. Applications can provide a tenant-scoped connection.
- List and reconcile expired leases and unavailable receipt markers on TypeScript and Python memory, SQLite, and PostgreSQL stores.
- Add shared hash, replay, and reconciliation cases. Live PostgreSQL and Redis tests verify TypeScript and Python cross-replay in both directions. Live PostgreSQL tests exercise restricted tenant access under forced row-level security.

## 0.1.0 (2026-12-04)
- Initial `SPEC.md` wire contract and state machine with canonical SHA-256 input binding, authorization hooks, dry-run previews, lease ownership, scoped provider idempotency keys, fail-closed `outcome_unknown` handling, explicit pre-effect release (`PreEffectError` / `HandlerError::BeforeEffect`), and replayable write receipts.
- Shared `conformance/` fixtures (`canonical-hash.json`, `redis-keys.json`, `write-guard.json`) verified across TypeScript, Python, and Rust.
- `@stackdeck/mcp-writes` TypeScript package (Node 22+, Node 22.13+ for `node:sqlite`, zero runtime dependencies): core guard, `@modelcontextprotocol/sdk` + Zod adapter (`registerSafeWriteTool`, `withWriteEnvelope`), `verifyWriteSafetyStore` testing harness, and Memory, SQLite, PostgreSQL, and Redis stores.
- `stackdeck-mcp-writes` Python package (Python 3.10+, zero runtime dependencies): sync and async `WriteGuard`, `@safe_write_tool` decorator (FastMCP and official `mcp.server.fastmcp` with `async_tool=True`), approval and receipt hooks, and Memory, SQLite, PostgreSQL, and Redis stores.
- `stackdeck-mcp-writes` Rust crate (Rust 1.80+, zero dependencies): canonical JSON, FIPS 180-4 SHA-256, `WriteGuard` (`execute`, `execute_with_preview`, `execute_with_pre_effect`, `execute_with_preview_and_pre_effect`), `WriteStore` trait, `MemoryStore`, and SQL/Lua constants.
- Agent docs (`docs/llms.txt`, `docs/agents.md`, `docs/SKILL.md`), runnable examples, and multi-language GitHub Actions CI.
