# stackdeck-mcp-writes

Python package for [StackDeck MCP Writes](https://stackdeck.dev/mcp-writes). Safe writes for MCP and FastMCP servers with zero runtime dependencies.

```sh
pip install stackdeck-mcp-writes
```

```python
from stackdeck_mcp_writes import MemoryStore, WriteGuard, safe_write_tool

guard = WriteGuard(store=MemoryStore())
caller = {"workspace_id": "workspace_1"}

@safe_write_tool(guard, name="invoices.refund", resolve_scope=lambda _args, _ctx: caller["workspace_id"])
def refund_invoice(invoice_id: str, amount_cents: int) -> dict[str, object]:
    return {"refund_id": f"re_{invoice_id}", "amount_cents": amount_cents}

args = dict(invoice_id="invoice_42", amount_cents=500, idempotency_key="refund-42")
assert refund_invoice(**args)["replay"] is False
assert refund_invoice(**args)["replay"] is True
```

Use `await guard.execute_async(...)` for async handlers and `await ctx.extend_lease(...)` to extend their leases. For async SQLite, pass a database path or `":memory:"` to `SqliteStore` so it owns a connection that worker threads can use. Call `store.close()` when finished.

When registering a synchronous handler with the official Python MCP server, set `async_tool=True` on `safe_write_tool`. The wrapper is async and runs the handler and synchronous store calls on worker threads. With the default setting, a synchronous handler remains directly callable.

See [SPEC.md](https://github.com/stackdeckhq/mcp-writes/blob/main/SPEC.md) for the full contract.
