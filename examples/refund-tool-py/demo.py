"""
Simulates a Python MCP refund tool backed by SQLite where the first write
commits, the response drops, and the AI agent retries safely.

Run: python3 -B examples/refund-tool-py/demo.py
"""
from __future__ import annotations

import asyncio
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "packages" / "mcp-writes-py" / "src"))

from stackdeck_mcp_writes import (  # noqa: E402
    PreEffectError,
    SqliteStore,
    WriteContext,
    WriteGuard,
    WriteToolError,
    safe_write_tool,
)

store = SqliteStore(":memory:")
store.init()
guard = WriteGuard(store=store)

provider_calls = 0
provider_receipts: dict[str, dict[str, object]] = {}
caller = {"workspace_id": "ws_acme", "can_refund": True}


@safe_write_tool(
    guard,
    name="invoices.refund",
    resolve_scope=lambda _data, _ctx: str(caller["workspace_id"]),
    authorize=lambda _data, _ctx: bool(caller["can_refund"]),
    preview=lambda data, _ctx: {
        "summary": f"Will refund {data['amount_cents']} cents on {data['invoice_id']}",
        "reversible": False,
    },
)
async def refund_invoice(
    invoice_id: str,
    amount_cents: int,
    *,
    write_context: WriteContext,
) -> dict[str, object]:
    global provider_calls
    existing = provider_receipts.get(write_context.provider_key or "")
    if existing is not None:
        return existing
    provider_calls += 1
    receipt: dict[str, object] = {
        "refund_id": f"re_{invoice_id}_{provider_calls}",
        "amount_cents": amount_cents,
    }
    if write_context.provider_key is not None:
        provider_receipts[write_context.provider_key] = receipt
    return receipt


async def main() -> None:
    # 1. Agent previews the write with dry_run=True (supplying idempotency_key as FastMCP requires).
    preview = await refund_invoice(
        invoice_id="inv_42",
        amount_cents=2500,
        idempotency_key="refund-inv-42",
        dry_run=True,
    )
    assert preview["dry_run"] is True
    assert provider_calls == 0

    # 2. Agent executes the write, and we simulate the client missing the response.
    first = await refund_invoice(
        invoice_id="inv_42",
        amount_cents=2500,
        idempotency_key="refund-inv-42",
        intent="Customer canceled order",
    )
    assert first["replay"] is False
    assert provider_calls == 1

    # 3. Agent retries after the timeout with the same idempotency_key.
    retry = await refund_invoice(
        invoice_id="inv_42",
        amount_cents=2500,
        idempotency_key="refund-inv-42",
        intent="Retry after timeout",
    )
    assert retry["replay"] is True
    assert retry["result"] == first["result"]
    assert provider_calls == 1

    # 4. Reusing the same key with a different amount is rejected as a conflict.
    try:
        await refund_invoice(
            invoice_id="inv_42",
            amount_cents=9900,
            idempotency_key="refund-inv-42",
        )
    except WriteToolError as err:
        assert err.payload["error"]["code"] == "conflict"
    except Exception as err:
        assert '"code": "conflict"' in str(err) or '"code":"conflict"' in str(err)
    else:
        raise AssertionError("Expected conflict error on payload mismatch")
    assert provider_calls == 1

    # 5. A PreEffectError before any side effect releases the lock so retry succeeds.
    def failing_handler(_data: dict[str, object], _ctx: WriteContext) -> dict[str, object]:
        raise PreEffectError("Gateway unreachable before write")

    try:
        guard.execute(
            scope="ws_acme",
            operation="invoices.refund",
            idempotency_key="refund-inv-43",
            input_value={"invoice_id": "inv_43", "amount_cents": 1200},
            handler=failing_handler,
        )
    except PreEffectError:
        pass
    else:
        raise AssertionError("Expected PreEffectError")

    recovered = await refund_invoice(
        invoice_id="inv_43",
        amount_cents=1200,
        idempotency_key="refund-inv-43",
    )
    assert recovered["replay"] is False
    assert provider_calls == 2

    print("refund-tool-py demo passed: 1 refund executed on retry, conflict blocked, pre-effect lock released.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    finally:
        store.close()
