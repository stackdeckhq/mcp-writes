from __future__ import annotations

import json
import sqlite3
import sys
import unittest
from dataclasses import asdict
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


def binding_options(item: dict[str, Any]) -> dict[str, Any]:
    return {"binding_context": item["bindingContext"]} if "bindingContext" in item else {}

from stackdeck_mcp_writes import (  # noqa: E402
    MemoryStore,
    PostgresStore,
    ReconcilableWriteStore,
    SqliteStore,
    WriteGuard,
    WriteSafetyError,
    canonical_binding_json,
    canonical_hash,
    canonical_json,
    safe_write_tool,
)


def check_stale_revision(case: unittest.TestCase, store: ReconcilableWriteStore) -> None:
    vectors = load_fixture("operator-replay.json")
    vector = vectors["staleRevision"]
    scope_and_operation = dict(scope=vector["scope"], operation=vector["operation"])
    key = dict(**scope_and_operation, idempotency_key=vector["idempotencyKey"], input_hash=vector["inputHash"])
    claim = dict(**key, now_ms=vector["createdAtMs"], lease_ms=vector["leaseMs"])
    query = dict(**scope_and_operation, now_ms=claim["now_ms"] + claim["lease_ms"])
    owner_a, owner_b = vector["claimTokens"]
    case.assertEqual(store.claim(**claim, claim_token=owner_a).outcome, "claimed")
    first, = store.list_stuck(**query)
    case.assertEqual(store.list_stuck(**query), [first])
    case.assertTrue(store.reconcile(**key, action="release", revision=first.revision, now_ms=query["now_ms"]))
    case.assertEqual(store.claim(**claim, claim_token=owner_b).outcome, "claimed")
    new_attempt, = store.list_stuck(**query)
    stale = dict(**key, revision=first.revision, now_ms=query["now_ms"])
    case.assertEqual([store.reconcile(**stale, action="release"),
                      store.reconcile(**stale, action="complete", receipt=None)], vector["expectedStaleUpdates"])
    case.assertNotEqual(new_attempt.revision, first.revision)
    case.assertNotIn(owner_a, repr(first))
    case.assertNotIn(owner_b, repr(new_attempt))
    case.assertEqual(store.list_stuck(**query), [new_attempt])

    fields = {"nowMs": "now_ms", "ttlMs": "ttl_ms", "spentKeyRetentionMs": "spent_key_retention_ms"}
    for invalid in vectors["invalidReconcile"]:
        supplied = dict(key, now_ms=query["now_ms"])
        if not invalid.get("omitRevision"):
            supplied["revision"] = new_attempt.revision
        supplied.update((fields.get(field, field), value) for field, value in invalid.items()
                        if field not in ("code", "omitRevision"))
        with case.assertRaises(WriteSafetyError) as error:
            store.reconcile(**supplied)
        case.assertEqual(error.exception.code, invalid["code"])
        case.assertEqual(store.list_stuck(**query), [new_attempt])
    case.assertTrue(store.reconcile(**dict(stale, revision=new_attempt.revision), action="complete", receipt=None, ttl_ms=800_000_000))


def check_operator_pagination(case: unittest.TestCase, store: ReconcilableWriteStore) -> None:
    vector = load_fixture("operator-replay.json")["pagination"]
    for scope, operation, key in vector["claims"]:
        case.assertEqual(store.claim(scope=scope, operation=operation, idempotency_key=key, input_hash="page",
                                     claim_token="owner", now_ms=vector["createdAtMs"], lease_ms=vector["leaseMs"]).outcome,
                         "claimed")
    query = dict(now_ms=vector["createdAtMs"] + vector["leaseMs"], limit=vector["limit"])
    cursor = None
    for expected in vector["expectedPages"]:
        page = store.list_stuck(**query, cursor=cursor)
        case.assertEqual([[row.scope, row.operation, row.idempotency_key] for row in page], expected)
        cursor = page[-1].cursor
        case.assertTrue(cursor)
    case.assertEqual(store.list_stuck(**query, cursor=cursor), [])
    for invalid in vector["invalidCursors"]:
        with case.assertRaises(WriteSafetyError) as error:
            store.list_stuck(**query, cursor=invalid)
        case.assertEqual(error.exception.code, "validation")

    bulk = vector["bulk"]
    filters = dict(scope=bulk["scope"], operation=bulk["operation"])
    keys = [f"{index:04d}" for index in range(bulk["count"])]
    for key in reversed(keys):
        case.assertEqual(store.claim(**filters, idempotency_key=key, input_hash="page", claim_token="owner",
                                     now_ms=vector["createdAtMs"], lease_ms=vector["leaseMs"]).outcome, "claimed")
    limit = bulk["limit"]
    query = dict(**filters, now_ms=query["now_ms"], limit=limit)
    first_page = store.list_stuck(**query)
    case.assertEqual([row.idempotency_key for row in first_page], keys[:limit])
    last_page = store.list_stuck(**query, cursor=first_page[-1].cursor)
    case.assertEqual([row.idempotency_key for row in last_page], keys[limit:])
    case.assertEqual(store.list_stuck(**query, cursor=last_page[-1].cursor), [])


class ReplayConformanceTests(unittest.IsolatedAsyncioTestCase):
    async def test_replay_hook_vector(self) -> None:
        vector = load_fixture("operator-replay.json")["replay"]
        guard = WriteGuard(store=MemoryStore())
        events: list[str] = []
        allowed = False

        def handler(*_: Any) -> Any:
            events.append("handler")
            return "original result"

        def project(*_: Any) -> Any:
            events.append("project")
            return vector["receipt"]

        def resolve(receipt: Any, *_: Any) -> Any:
            events.append("resolve")
            self.assertEqual(receipt, vector["receipt"])
            return vector["resolved"]

        def check(result: Any, data: Any, ctx: Any) -> None:
            events.append("onReplay")
            self.assertEqual(result, vector["resolved"])
            self.assertEqual(data, vector["input"])
            self.assertEqual(ctx.input_hash, original.input_hash)
            if not allowed:
                raise WriteSafetyError(vector["deniedCode"], "denied")

        async def async_check(result: Any, data: Any, ctx: Any) -> None:
            check(result, data, ctx)

        args = dict(scope=vector["scope"], operation=vector["operation"], idempotency_key=vector["idempotencyKey"],
                    input_value=vector["input"], handler=handler, project_receipt=project, resolve_receipt=resolve)
        original = guard.execute(**args, on_replay=check)
        self.assertFalse(original.replay)
        with self.assertRaises(WriteSafetyError) as denied:
            guard.execute(**args, on_replay=check)
        self.assertEqual(denied.exception.code, vector["deniedCode"])
        allowed = True
        replay = await guard.execute_async(**args, on_replay=async_check)
        self.assertTrue(replay.replay)
        self.assertEqual(replay.result, vector["resolved"])
        self.assertEqual(events, vector["expectedEvents"])


class ConformanceTests(unittest.TestCase):
    def test_operator_revision_and_pagination_vectors(self) -> None:
        sqlite = SqliteStore(":memory:")
        self.addCleanup(sqlite.close)
        sqlite.init()
        for store in (MemoryStore(), sqlite):
            with self.subTest(store=type(store).__name__):
                check_stale_revision(self, store)
                check_operator_pagination(self, store)

    def test_postgres_schema_name(self) -> None:
        queries: list[str] = []

        def query(sql, _params):
            queries.append(sql)
            return []

        store = PostgresStore(query, table_name="receipts", schema_name="dotlet")
        store.init()
        store.list_stuck()
        self.assertIn('CREATE TABLE IF NOT EXISTS "dotlet"."receipts"', queries[0])
        self.assertIn('CREATE INDEX IF NOT EXISTS retention_receipts ON "dotlet"."receipts"', store.schema_sql)
        self.assertIn('FROM "dotlet"."receipts"', queries[-1])
        with self.assertRaises(WriteSafetyError) as error:
            PostgresStore(query, schema_name="public.injected")
        self.assertEqual(error.exception.code, "validation")

    def test_reconcile_vectors(self) -> None:
        vector = load_fixture("operator-replay.json")["reconcile"]
        key = dict(scope=vector["scope"], operation=vector["operation"])
        now = vector["nowMs"]
        sqlite = SqliteStore(":memory:")
        self.addCleanup(sqlite.close)
        sqlite.init()
        for store in (MemoryStore(), sqlite):
            with self.subTest(store=type(store).__name__):
                for claim in vector["claims"]:
                    item_key = dict(key, operation=claim.get("operation", key["operation"]),
                                    idempotency_key=claim["idempotencyKey"])
                    store.claim(**item_key, input_hash=claim["inputHash"], claim_token="owner",
                                now_ms=claim["createdAtMs"], lease_ms=claim["leaseMs"])
                    if "terminalAtMs" in claim:
                        store.complete(**item_key, claim_token="owner", now_ms=claim["terminalAtMs"],
                                       ttl_ms=100, receipt=None, replay_unavailable=True)

                listed = store.list_stuck(**key, now_ms=now)
                self.assertEqual([{field: value for field, value in asdict(row).items() if field not in ("revision", "cursor")}
                                  for row in listed], [
                    dict(key, idempotency_key=row["idempotencyKey"], input_hash=row["inputHash"],
                         status=row["status"], reason=row["reason"], created_at_ms=row["createdAtMs"],
                         lease_expires_at_ms=row.get("leaseExpiresAtMs"), completed_at_ms=row.get("completedAtMs"))
                    for row in vector["expectedStuck"]
                ])
                self.assertEqual(store.list_stuck(**key, now_ms=now, limit=1), listed[:1])
                revisions = {row.idempotency_key: row.revision for row in listed}
                for action in vector["actions"]:
                    self.assertEqual(store.reconcile(**key, idempotency_key=action["idempotencyKey"],
                                                     input_hash=action["inputHash"], action=action["action"], now_ms=now,
                                                     revision=revisions.get(action["idempotencyKey"], listed[0].revision),
                                                     **({"receipt": action["receipt"]} if "receipt" in action else {})),
                                     action["updated"])
                self.assertEqual(store.list_stuck(**key, now_ms=now), [])
                completed = store.claim(**key, idempotency_key="expired", input_hash="h-expired",
                                        claim_token="next", now_ms=now, lease_ms=10)
                self.assertEqual(completed.record["receipt"], vector["actions"][2]["receipt"])
                self.assertFalse(store.complete(**key, idempotency_key="expired", claim_token="owner",
                                                now_ms=now, ttl_ms=100, receipt="stale"))
                self.assertEqual(store.claim(**key, idempotency_key="unavailable", input_hash="h-terminal",
                                             claim_token="next", now_ms=now, lease_ms=10).outcome, "claimed")

    def test_canonical_hash_vectors(self) -> None:
        data = load_fixture("canonical-hash.json")
        for case in data["cases"]:
            with self.subTest(case=case["name"]):
                actual_json = canonical_binding_json(case["operation"], case["scope"], case["input"], **binding_options(case))
                self.assertEqual(actual_json, case["expectedCanonicalJson"])
                actual_hash = canonical_hash(case["operation"], case["scope"], case["input"], **binding_options(case))
                self.assertEqual(actual_hash, case["expectedSha256"])
                parsed = json.loads(actual_json)
                self.assertEqual(canonical_json(parsed), actual_json)
                self.assertEqual(canonical_hash(parsed["operation"], parsed["scope"], parsed["input"],
                                                **binding_options(parsed)), actual_hash)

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
                            **binding_options(step),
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
                                **binding_options(step),
                                preview=preview_fn,
                                handler=_handler,
                            )
                        err = raised.exception
                        if "errorCode" in expect:
                            self.assertIsInstance(err, WriteSafetyError)
                            assert isinstance(err, WriteSafetyError)
                            self.assertEqual(err.code, expect["errorCode"])
                            if "status" in expect:
                                self.assertEqual(err.status, expect["status"])
                            if "retryable" in expect:
                                self.assertEqual(err.retryable, expect["retryable"])
                            if "errorMessage" in expect:
                                self.assertEqual(err.message, expect["errorMessage"])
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
        now_ms = 1_000
        guard = WriteGuard(store=MemoryStore(), clock=lambda: now_ms, default_ttl_ms=5)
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

        now_ms += 5
        with self.assertRaisesRegex(Exception, '"code": "expired"') as raised:
            refund(idempotency_key="py-k-1", invoice_id="inv_1", amount_cents=500)
        error = json.loads(str(raised.exception))["error"]
        self.assertEqual(error["status"], 409)
        self.assertIs(error["retryable"], False)
        self.assertEqual(
            error["message"],
            "The write already completed and its replay receipt expired. "
            "Check current state. Do not resend the write, even with a new idempotency key.",
        )
        self.assertEqual(calls, 1)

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

            wrapped = safe_write_tool(guard, name=module, resolve_scope=resolve, allow_default_scope=True,
                                      authorize=lambda data, write, ctx: ctx is request,
                                      preview=lambda data, write, ctx: ctx is request)(tool)
            for scope in (None, "", "  "):
                with self.subTest(module=module, scope=scope), self.assertRaisesRegex(Exception, '"code": "forbidden".*"status": 403'):
                    wrapped(100, request, idempotency_key="key")
            scope = "workspace"
            self.assertTrue(wrapped(100, request, dry_run=True)["preview"])
            self.assertFalse(wrapped(100, request, idempotency_key="key")["replay"])
        self.assertEqual(store.size(), 2)

    def test_scope_before_oversized_payload(self):
        guard = WriteGuard(store=MemoryStore(), max_input_bytes=10)

        @safe_write_tool(guard, name="refund", resolve_scope=lambda *_: None)
        def refund(order: str):
            self.fail("unresolved tenant reached handler")

        with self.assertRaisesRegex(Exception, '"code": "forbidden".*"status": 403'):
            refund("oversized", idempotency_key="key")


if __name__ == "__main__":
    unittest.main()
