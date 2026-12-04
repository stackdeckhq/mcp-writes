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
| Authorization, provider idempotency key, and lease extension | Yes | Yes | Yes |
| Project and resolve compact receipts | Yes | Yes | Default receipts only |
| Human approval hooks | Yes | Yes | Application-managed |
| MCP adapter | MCP SDK with Zod | FastMCP, sync and async tools | Application-managed |
| Memory store | Included | Included | Included |
| SQLite and PostgreSQL stores | Included | Included | SQL schema constants |
| Redis store | Included | Included | Lua script and key encoding helpers |
| Runtime package dependencies | Zero | Zero | Zero |

## Adoption

1. Choose the package for the runtime. TypeScript uses `@stackdeck/mcp-writes`. Python and Rust use `stackdeck-mcp-writes`.
2. Choose a store from the matrix. Initialize SQLite or PostgreSQL before handling calls.
3. Derive scope from authenticated caller metadata. Add authorization before preview, execution, or replay.
4. For TypeScript MCP, pass a Zod input schema with `withWriteEnvelope` to `registerSafeWriteTool`. For Python, apply `safe_write_tool` before FastMCP registration.
5. Add a preview when a caller needs to check the proposed write. Pair receipt projection with resolution when the language supports them.
6. Pass the handler's provider key to the downstream provider or enforce deduplication in the business transaction. Extend the lease during long writes.
7. Run [conformance tests](../conformance). Use `verifyWriteSafetyStore` to check a custom TypeScript store. See the [agent rules](agents.md) for the retry and reconciliation behavior.
