# Changelog

## 0.1.0 (2026-12-04)
- Initial `SPEC.md` wire contract and state machine with canonical SHA-256 input binding, authorization hooks, dry-run previews, lease ownership, scoped provider idempotency keys, fail-closed `outcome_unknown` handling, explicit pre-effect release (`PreEffectError` / `HandlerError::BeforeEffect`), and replayable write receipts.
- Shared `conformance/` fixtures (`canonical-hash.json`, `redis-keys.json`, `write-guard.json`) verified across TypeScript, Python, and Rust.
- `@stackdeck/mcp-writes` TypeScript package (Node 22+, Node 22.13+ for `node:sqlite`, zero runtime dependencies): core guard, `@modelcontextprotocol/sdk` + Zod adapter (`registerSafeWriteTool`, `withWriteEnvelope`), `verifyWriteSafetyStore` testing harness, and Memory, SQLite, PostgreSQL, and Redis stores.
- `stackdeck-mcp-writes` Python package (Python 3.10+, zero runtime dependencies): sync and async `WriteGuard`, `@safe_write_tool` decorator (FastMCP and official `mcp.server.fastmcp` with `async_tool=True`), approval and receipt hooks, and Memory, SQLite, PostgreSQL, and Redis stores.
- `stackdeck-mcp-writes` Rust crate (Rust 1.80+, zero dependencies): canonical JSON, FIPS 180-4 SHA-256, `WriteGuard` (`execute`, `execute_with_preview`, `execute_with_pre_effect`, `execute_with_preview_and_pre_effect`), `WriteStore` trait, `MemoryStore`, and SQL/Lua constants.
- Agent docs (`docs/llms.txt`, `docs/agents.md`, `docs/SKILL.md`), runnable examples, and multi-language GitHub Actions CI.
