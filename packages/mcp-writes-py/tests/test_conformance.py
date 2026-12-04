from __future__ import annotations

import json
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

_PARENTS = Path(__file__).resolve().parents
PACKAGE_ROOT = _PARENTS[1]
REPO_CONFORMANCE = (_PARENTS[3] / "conformance") if len(_PARENTS) > 3 else None
FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(PACKAGE_ROOT / "src"))


def load_fixture(name: str) -> dict[str, Any]:
    bundled = FIXTURES_DIR / name
    monorepo = (REPO_CONFORMANCE / name) if REPO_CONFORMANCE is not None else None
    if monorepo is not None and monorepo.is_file():
        assert bundled.read_text("utf-8") == monorepo.read_text("utf-8"), (
            f"Bundled sdist fixture {bundled} drifted from {monorepo}"
        )
    return json.loads(bundled.read_text("utf-8"))

from stackdeck_mcp_writes import (  # noqa: E402
    MemoryStore,
    SqliteStore,
    WriteGuard,
    WriteSafetyError,
    canonical_binding_json,
    canonical_hash,
    canonical_json,
    safe_write_tool,
)


class ConformanceTests(unittest.TestCase):
    def test_canonical_hash_vectors(self) -> None:
        data = load_fixture("canonical-hash.json")
        for case in data["cases"]:
            with self.subTest(case=case["name"]):
                actual_json = canonical_binding_json(case["operation"], case["scope"], case["input"])
                self.assertEqual(actual_json, case["expectedCanonicalJson"])
                actual_hash = canonical_hash(case["operation"], case["scope"], case["input"])
                self.assertEqual(actual_hash, case["expectedSha256"])
                parsed = json.loads(actual_json)
                self.assertEqual(canonical_json(parsed), actual_json)
                self.assertEqual(canonical_hash(parsed["operation"], parsed["scope"], parsed["input"]), actual_hash)

    def test_hashing_and_execution_allow_exactly_128_nested_input_containers(self):
        input_value = []
        for _ in range(127):
            input_value = [input_value]
        guard = WriteGuard(store=MemoryStore())
        options = dict(operation="write", scope="test", idempotency_key="depth", handler=lambda *_: "saved")
        self.assertEqual(guard.execute(**options, input_value=input_value).input_hash,
                         canonical_hash("write", "test", input_value))
        with self.assertRaises(WriteSafetyError):
            canonical_hash("write", "test", [input_value])
        with self.assertRaises(WriteSafetyError):
            guard.execute(**options, input_value=[input_value])

    def _run_scenarios_against(self, make_store: Any) -> None:
        data = load_fixture("write-guard.json")
        for scenario in data["scenarios"]:
            with self.subTest(scenario=scenario["name"]):
                now_ms = 0
                store = make_store()
                guard = WriteGuard(
                    store=store,
                    default_lease_ms=scenario["leaseMs"],
                    default_ttl_ms=scenario["ttlMs"],
                    clock=lambda: now_ms,
                )
                handler_calls = 0

                for step in scenario["steps"]:
                    now_ms = step["atMs"]
                    preview_fn = (
                        (lambda _inp, _ctx, res=step["previewResult"]: res)
                        if "previewResult" in step
                        else None
                    )

                    def _handler(_inp: Any, _ctx: Any, s: dict[str, Any] = step) -> Any:
                        nonlocal handler_calls
                        handler_calls += 1
                        if "handlerThrows" in s:
                            raise RuntimeError(s["handlerThrows"])
                        return s.get("handlerResult")

                    expect = step["expect"]
                    if expect["ok"]:
                        outcome = guard.execute(
                            operation=step["operation"],
                            scope=step.get("scope", "default"),
                            idempotency_key=step.get("idempotencyKey"),
                            dry_run=step.get("dryRun", False),
                            intent=step.get("intent"),
                            input_value=step["input"],
                            preview=preview_fn,
                            handler=_handler,
                        )
                        self.assertTrue(outcome.ok)
                        if "dryRun" in expect:
                            self.assertEqual(outcome.dry_run, expect["dryRun"])
                        if "replay" in expect:
                            self.assertEqual(outcome.replay, expect["replay"])
                        if "result" in expect:
                            self.assertEqual(outcome.result, expect["result"])
                        if "preview" in expect:
                            self.assertEqual(outcome.preview, expect["preview"])
                    else:
                        with self.assertRaises(Exception) as raised:
                            guard.execute(
                                operation=step["operation"],
                                scope=step.get("scope", "default"),
                                idempotency_key=step.get("idempotencyKey"),
                                dry_run=step.get("dryRun", False),
                                intent=step.get("intent"),
                                input_value=step["input"],
                                preview=preview_fn,
                                handler=_handler,
                            )
                        err = raised.exception
                        if "errorCode" in expect:
                            self.assertIsInstance(err, WriteSafetyError)
                            assert isinstance(err, WriteSafetyError)
                            self.assertEqual(err.code, expect["errorCode"])
                            if "retryable" in expect:
                                self.assertEqual(err.retryable, expect["retryable"])
                        if "rawErrorMessage" in expect:
                            self.assertEqual(str(err), expect["rawErrorMessage"])

                self.assertEqual(handler_calls, scenario["expectHandlerCalls"])

    def test_write_guard_scenarios_memory(self) -> None:
        self._run_scenarios_against(MemoryStore)

    def test_write_guard_scenarios_sqlite(self) -> None:
        def make_sqlite() -> SqliteStore:
            conn = sqlite3.connect(":memory:")
            self.addCleanup(conn.close)
            store = SqliteStore(conn)
            store.init()
            return store

        self._run_scenarios_against(make_sqlite)

    def test_safe_write_tool_decorator(self) -> None:
        guard = WriteGuard(store=MemoryStore(), clock=lambda: 1_000)
        calls = 0

        @safe_write_tool(
            guard,
            name="invoices.refund",
            scope="ws_py",
            preview=lambda data, _ctx: {"will_refund": data["amount_cents"]},
        )
        def refund(invoice_id: str, amount_cents: int) -> dict[str, Any]:
            nonlocal calls
            calls += 1
            return {"refund_id": f"re_{calls}", "invoice_id": invoice_id, "amount_cents": amount_cents}

        dry = refund(dry_run=True, invoice_id="inv_1", amount_cents=500)
        self.assertEqual(dry["dry_run"], True)
        self.assertEqual(calls, 0)

        first = refund(idempotency_key="py-k-1", invoice_id="inv_1", amount_cents=500)
        self.assertEqual(first["replay"], False)
        self.assertEqual(calls, 1)

        second = refund(idempotency_key="py-k-1", invoice_id="inv_1", amount_cents=500)
        self.assertEqual(second["replay"], True)
        self.assertEqual(second["result"]["refund_id"], "re_1")
        self.assertEqual(calls, 1)

        with self.assertRaisesRegex(Exception, '"code": "conflict"'):
            refund(idempotency_key="py-k-1", invoice_id="inv_1", amount_cents=999)

    def test_scope_resolver_requires_a_scope_and_injects_both_context_types(self):
        store = MemoryStore()
        guard = WriteGuard(store=store)
        for module in ("fastmcp.server.context", "mcp.server.fastmcp.server"):
            Context = type("Context", (), {"__module__": module})
            request = Context()

            def tool(cents, ctx):
                self.assertIs(ctx, request)
                return cents

            tool.__annotations__["ctx"] = Context

            def resolve(data, ctx):
                self.assertIs(ctx, request)
                self.assertEqual(data, {"cents": 100})
                return scope

            wrapped = safe_write_tool(guard, name=module, resolve_scope=resolve)(tool)
            for scope in (None, "", "  "):
                with self.subTest(module=module, scope=scope), self.assertRaisesRegex(Exception, '"code": "validation"'):
                    wrapped(100, request, idempotency_key="key")
            scope = "workspace"
            self.assertFalse(wrapped(100, request, idempotency_key="key")["replay"])
        self.assertEqual(store.size(), 2)


if __name__ == "__main__":
    unittest.main()
