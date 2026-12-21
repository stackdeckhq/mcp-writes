from __future__ import annotations

import asyncio
import json
import sys
import unittest
from pathlib import Path

PACKAGE_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PACKAGE_ROOT / "src"))

from stackdeck_mcp_writes import (  # noqa: E402
    MemoryStore, WriteContext, WriteGuard, WriteGuardEvent, WriteSafetyError, safe_write_tool,
)


def public_error(raised: BaseException) -> dict:
    return json.loads(str(raised))["error"]


class RetryGuidance(unittest.TestCase):
    def test_outcome_unknown_and_conflict_forbid_a_new_idempotency_key(self):
        @safe_write_tool(WriteGuard(store=MemoryStore()), name="refund", scope="tenant")
        def refund(cents: int, fail: bool = False):
            if fail:
                raise RuntimeError("provider timeout")
            return cents

        with self.assertRaises(Exception) as raised:
            refund(cents=1, fail=True, idempotency_key="a")
        unknown = public_error(raised.exception)
        self.assertEqual(unknown["code"], "outcome_unknown")
        self.assertIn("Stop automatic retries", unknown["message"])
        self.assertIn("do not retry with a new idempotency key", unknown["message"])
        self.assertTrue(unknown["message"].endswith("Reconcile its outcome first."))
        self.assertNotIn("provider timeout", str(raised.exception))

        refund(cents=1, idempotency_key="b")
        with self.assertRaises(Exception) as raised:
            refund(cents=2, idempotency_key="b")
        conflict = public_error(raised.exception)
        self.assertEqual(conflict["code"], "conflict")
        self.assertIn("already used with different input", conflict["message"])
        self.assertIn("Do not generate a new idempotency key without confirming the intended write.", conflict["message"])

    def test_resolve_correlation_id_reuses_upstream_trace_ids_and_validates_them(self):
        trace: object = None
        seen: list[str] = []
        errors: list[str] = []

        @safe_write_tool(WriteGuard(store=MemoryStore()), name="op", scope="tenant",
                         resolve_correlation_id=lambda payload, ctx: trace,
                         on_error=lambda error, cid: errors.append(cid))
        def write(value: int, ctx: WriteContext):
            seen.append(ctx.correlation_id)
            return value

        trace = "trace-123"
        self.assertEqual(write(value=1, idempotency_key="k")["correlation_id"], "trace-123")
        self.assertEqual(seen, ["trace-123"])
        trace = None
        self.assertRegex(write(value=1, idempotency_key="k")["correlation_id"], r"^corr_[0-9a-f]{32}$")
        max_utf8 = "😀" * 50
        trace = max_utf8
        self.assertEqual(write(value=1, idempotency_key="k")["correlation_id"], max_utf8)
        for invalid in ("", "   ", "x" * 201, "😀" * 51, "\ud800", 42):
            trace = invalid
            with self.subTest(trace=invalid), self.assertRaises(Exception) as raised:
                write(value=1, idempotency_key="k")
            error = public_error(raised.exception)
            self.assertEqual((error["code"], error["details"]), ("validation", {"field": "correlation_id"}))
            self.assertRegex(error["correlation_id"], r"^corr_")
            self.assertEqual(errors[-1], error["correlation_id"])
        self.assertEqual(seen, ["trace-123"])

    def test_async_tool_uses_sync_resolve_correlation_id_and_rejects_awaitable(self):
        @safe_write_tool(WriteGuard(store=MemoryStore()), name="op", scope="tenant",
                         resolve_correlation_id=lambda payload, ctx: f"trace-{payload['value']}")
        async def write(value: int):
            return value

        self.assertEqual(asyncio.run(write(value=7, idempotency_key="k"))["correlation_id"], "trace-7")

        async def bad_resolve(payload, ctx):
            return "trace-async"

        @safe_write_tool(WriteGuard(store=MemoryStore()), name="op", scope="tenant",
                         resolve_correlation_id=bad_resolve)
        async def rejected(value: int):
            return value

        with self.assertRaises(Exception) as raised:
            asyncio.run(rejected(value=7, idempotency_key="k2"))
        error = public_error(raised.exception)
        self.assertEqual((error["code"], error["details"]), ("validation", {"field": "correlation_id"}))

    def test_events_carry_only_allowlisted_outcome_unknown_reasons(self):
        now = [1_000]
        events: list[WriteGuardEvent] = []
        guard = WriteGuard(store=MemoryStore(), clock=lambda: now[0], on_event=events.append)
        base = dict(operation="op", scope="tenant", input_value={"secret": "s3cr3t"})

        def fail(*_):
            raise RuntimeError("s3cr3t")

        with self.assertRaises(WriteSafetyError):
            guard.execute(**base, idempotency_key="fail", handler=fail)
        self.assertEqual([(e.type, e.reason) for e in events], [("claim", None), ("outcome_unknown", "handler_failed")])

        def forged(*_):
            raise WriteSafetyError("outcome_unknown", "forged", details={"reason": "s3cr3t"})

        with self.assertRaises(WriteSafetyError):
            guard.execute(**base, idempotency_key="forged", authorize=forged, handler=lambda *_: True)
        self.assertEqual((events[-1].type, events[-1].reason), ("outcome_unknown", None))

        def slow(*_):
            now[0] += 20
            with self.assertRaises(WriteSafetyError) as raised:
                guard.execute(**base, idempotency_key="slow", lease_ms=10, handler=lambda *_: True)
            self.assertEqual(raised.exception.code, "outcome_unknown")
            return True

        try:
            guard.execute(**base, idempotency_key="slow", lease_ms=10, handler=slow)
        except WriteSafetyError:
            pass
        self.assertIn(("outcome_unknown", "lease_expired"), [(e.type, e.reason) for e in events])
        self.assertTrue(all(e.reason is None for e in events if e.type != "outcome_unknown"))
        self.assertNotIn("s3cr3t", repr(events))


if __name__ == "__main__":
    unittest.main()
