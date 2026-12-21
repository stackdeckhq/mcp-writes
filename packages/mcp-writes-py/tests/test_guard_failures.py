from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

PACKAGE_ROOT = Path(__file__).resolve().parents[1]
FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(PACKAGE_ROOT / "src"))

from stackdeck_mcp_writes import (
    ApprovalHook, WriteContext, safe_write_tool, MemoryStore, PostgresStore, PreEffectError, RedisStore, SqliteStore, WriteGuard, WriteSafetyError, build_redis_store_key,
    canonical_json, validate_idempotency_key,
)


REQUEST = dict(operation="refund!", scope="tenant:é 😀", idempotency_key="refund!", input_value={"cents": 10})


class GuardFailures(unittest.TestCase):
    def test_sqlite_stuck_plan(self):
        db = sqlite3.connect(":memory:")
        try:
            store = SqliteStore(db)
            db.executescript(store.schema_sql)
            statements = []
            db.set_trace_callback(statements.append)
            store.list_stuck(now_ms=1)
            query = next(sql for sql in statements if "ORDER BY" in sql)
            plan = " ".join(row[-1] for row in db.execute("EXPLAIN QUERY PLAN " + query))
            self.assertIn("USING INDEX mcp_write_receipts_stuck_idx", plan)
            self.assertNotIn("TEMP B-TREE", plan)
        finally:
            db.close()

    def test_limits(self):
        store = MemoryStore(max_entries=1)
        dag = None
        for _ in range(12):
            dag = [dag, dag]
        for data, limits in [(dag, dict(max_input_nodes=16)), ("é", dict(max_input_bytes=3))]:
            with self.assertRaises(WriteSafetyError) as error:
                WriteGuard(store=store, **limits).execute(**{**REQUEST, "input_value": data}, handler=lambda *_: self.fail())
            self.assertEqual(error.exception.code, "validation")
        guard = WriteGuard(store=store, max_receipt_nodes=3)
        for key, code in [("a", "replay_unavailable"), ("b", "store_error"), ("a", "replay_unavailable")]:
            with self.assertRaises(WriteSafetyError) as error:
                guard.execute(**{**REQUEST, "idempotency_key": key}, handler=lambda *_: True)
            self.assertEqual(error.exception.code, code)
        self.assertEqual(len(store.list_stuck()), 1)

    def test_recovery_retries(self):
        times = []

        class Flaky(MemoryStore):
            def complete(self, **kwargs):
                times.append(kwargs["now_ms"])
                if len(times) < 4:
                    raise ConnectionError()
                return super().complete(**kwargs)

        guard = WriteGuard(store=Flaky(), clock=iter(range(30)).__next__, completion_retry_delays_ms=[0, 1, 1, 1])
        guard.execute(**REQUEST, ttl_ms=800_000_000, handler=lambda *_: True)
        self.assertEqual(len(set(times)), 4)
        self.assertTrue(guard.execute(**REQUEST, handler=lambda *_: self.fail()).replay)

    def test_recovery_marker(self):
        failure = RuntimeError("private")

        def fail(*_):
            raise failure

        with patch.object(MemoryStore, "complete", side_effect=ConnectionError()):
            with self.assertRaises(WriteSafetyError) as caught:
                WriteGuard(store=MemoryStore(), completion_retry_delays_ms=[0]).execute(**REQUEST, handler=fail)
        self.assertEqual(caught.exception.code, "outcome_unknown")
        self.assertIs(caught.exception.__cause__, failure)

    def test_recovery_events_and_approval(self):
        events = []
        failure = RuntimeError("private")

        async def observe(event):
            events.append(event.type)
            raise failure

        async def fail(*_):
            raise failure

        guard = WriteGuard(store=MemoryStore(), on_event=observe)
        for check in (fail, lambda _: {"status": "required"}):
            with self.assertRaises(WriteSafetyError) as caught:
                asyncio.run(guard.execute_async(**REQUEST, handler=fail, approval=ApprovalHook(check, fail)))
            self.assertEqual((caught.exception.code, caught.exception.retryable), ("store_error", True))
            self.assertIs(caught.exception.__cause__, failure)
        for replay in (False, True):
            self.assertEqual(asyncio.run(guard.execute_async(**REQUEST, handler=lambda *_: True)).replay, replay)
        self.assertEqual(events, ["claim", "release", "store_error"] * 2 + ["claim", "complete", "replay"])

    def test_strict_scope_and_invocation_ids(self):
        guard = WriteGuard(store=MemoryStore())
        args = dict(operation="op", input_value={}, handler=lambda _, ctx: ctx.scope, idempotency_key="key")
        for execute in (guard.execute, lambda **kw: asyncio.run(guard.execute_async(**kw))):
            with self.assertRaises(WriteSafetyError) as raised:
                execute(**args, correlation_id="trace")
            self.assertEqual(raised.exception.correlation_id, "trace")
            self.assertEqual(execute(**args, scope="tenant", correlation_id="trace").correlation_id, "trace")
        tool = safe_write_tool(guard, name="op")(lambda: True)
        with self.assertRaisesRegex(Exception, "validation"):
            tool(idempotency_key="key")
        default = WriteGuard(store=MemoryStore(), allow_default_scope=True)
        self.assertEqual(default.execute(**args).result, "default")

    def test_adapter_correlation_replay_binding_and_pre_effect_release(self):
        seen, errors, replays = [], [], []
        revision = 1

        @safe_write_tool(WriteGuard(store=MemoryStore()), name="alias", operation="actual", scope="tenant",
                         resolve_binding_context=lambda data, ctx: revision,
                         on_replay=lambda result, data, ctx: replays.append((result, ctx.operation)),
                         on_error=lambda error, cid: errors.append((error.code, error.correlation_id, cid)))
        def write(ctx: WriteContext):
            seen.append(ctx.correlation_id)
            if len(seen) == 1:
                raise PreEffectError("blocked", code="forbidden")
            return ctx.operation

        with self.assertRaises(Exception) as raised:
            write(idempotency_key="key")
        self.assertEqual(errors, [("forbidden", seen[0], seen[0])])
        self.assertEqual(json.loads(str(raised.exception))["error"]["correlation_id"], seen[0])
        self.assertFalse(write(idempotency_key="key")["replay"])
        self.assertTrue(write(idempotency_key="key")["replay"])
        self.assertEqual(replays, [("actual", "actual")])
        revision = 2
        with self.assertRaisesRegex(Exception, "conflict"):
            write(idempotency_key="key")

    def test_plain_json_and_fullmatch(self):
        for value in ({"x": "\ud800"}, {"\udfff": 0}, (1, 2), 10**400, float("inf")):
            with self.subTest(value=ascii(value)), self.assertRaisesRegex(WriteSafetyError, "JSON|integer|surrogate"):
                canonical_json(value)
        with self.assertRaises(WriteSafetyError):
            validate_idempotency_key("key\n")
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        with self.assertRaises(WriteSafetyError):
            SqliteStore(conn, "receipts\n")
        bundled = FIXTURES_DIR / "redis-keys.json"
        parents = Path(__file__).resolve().parents
        monorepo = (parents[3] / "conformance" / "redis-keys.json") if len(parents) > 3 else None
        if monorepo is not None and monorepo.is_file():
            self.assertEqual(bundled.read_text("utf-8"), monorepo.read_text("utf-8"))
        cases = json.loads(bundled.read_text("utf-8"))["cases"]
        for case in cases:
            self.assertEqual(build_redis_store_key(case["prefix"], case["scope"], case["operation"], case["key"]),
                             case["expected"])

    def test_postgres_store_accepts_autocommit_connection_and_rejects_transactional(self):
        executed: list[tuple[str, object]] = []

        class FakeCursor:
            description = [("ok",)]

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql, params=None):
                executed.append((sql, params))

            def fetchall(self):
                return [(1,)]

        class FakeConnection:
            def __init__(self, autocommit: bool) -> None:
                self.autocommit = autocommit

            def cursor(self):
                return FakeCursor()

        with self.assertRaises(WriteSafetyError) as bad_type:
            PostgresStore("not-a-connection")
        self.assertEqual(bad_type.exception.code, "validation")

        with self.assertRaises(WriteSafetyError) as bad_mode:
            PostgresStore(FakeConnection(autocommit=False))
        self.assertEqual(bad_mode.exception.code, "validation")

        conn = FakeConnection(autocommit=True)
        store = PostgresStore(conn)
        result = store.claim(operation="refund", scope="ws", idempotency_key="k1",
                             input_hash="h1", claim_token="t1", lease_ms=1_000, now_ms=10)
        self.assertEqual(result.outcome, "claimed")
        self.assertEqual(len(executed), 1)

        conn.autocommit = False
        with self.assertRaises(WriteSafetyError) as toggled:
            store.release(operation="refund", scope="ws", idempotency_key="k1", claim_token="t1")
        self.assertEqual(toggled.exception.code, "store_error")

    def test_non_boolean_dry_run_rejected_before_auth_or_store(self):
        store = MemoryStore()
        guard = WriteGuard(store=store)
        for bad in ("true", "false", 1, 0, None):
            with self.subTest(dry_run=bad), self.assertRaises(WriteSafetyError) as failure:
                guard.execute(
                    **REQUEST,
                    dry_run=bad,  # type: ignore[arg-type]
                    authorize=lambda *_: self.fail("authorize must not run"),
                    handler=lambda *_: self.fail("handler must not run"),
                )
            self.assertEqual(failure.exception.code, "validation")
        self.assertEqual(store.size(), 0)

    def test_claim_exception_and_completion_failure(self):
        class Offline(MemoryStore):
            def claim(self, **kwargs):
                raise ConnectionError("private claim error")

        with self.assertRaises(WriteSafetyError) as failure:
            WriteGuard(store=Offline()).execute(**REQUEST, handler=lambda *_: self.fail("store offline"))
        self.assertEqual((failure.exception.code, failure.exception.status), ("store_error", 503))

        class Completion(MemoryStore):
            attempts = 0

            def complete(self, **kwargs):
                self.attempts += 1
                raise ConnectionError("private completion error")

        store = Completion()
        with self.assertRaises(WriteSafetyError) as failure:
            WriteGuard(store=store, clock=lambda: 1, completion_retry_delays_ms=[0, 1, 1]).execute(**REQUEST, handler=lambda *_: "done")
        self.assertEqual((failure.exception.code, failure.exception.status, failure.exception.retryable),
                         ("outcome_unknown", 500, False))
        self.assertEqual(store.attempts, 3)
        self.assertEqual(store.size(), 1)

    def test_completion_retry_is_idempotent_and_lost_lease_is_unknown(self):
        class Unacknowledged(MemoryStore):
            attempts = 0

            def complete(self, **kwargs):
                result = super().complete(**kwargs)
                self.attempts += 1
                if self.attempts == 1:
                    raise ConnectionError("lost acknowledgment")
                return result

        store = Unacknowledged()
        guard = WriteGuard(store=store, clock=lambda: 1)
        self.assertFalse(guard.execute(**REQUEST, handler=lambda *_: "ok").replay)
        self.assertEqual(store.attempts, 2)
        self.assertTrue(guard.execute(**REQUEST, handler=lambda *_: self.fail("wrote twice")).replay)

        class Lost(MemoryStore):
            def complete(self, **kwargs):
                return False

        with self.assertRaises(WriteSafetyError) as failure:
            WriteGuard(store=Lost()).execute(**REQUEST, handler=lambda *_: "result")
        self.assertEqual(failure.exception.code, "outcome_unknown")
        self.assertEqual(failure.exception.details, {"reason": "lease_lost"})

    def test_projection_failure_and_unpaired_hooks(self):
        store = MemoryStore()
        guard = WriteGuard(store=store, clock=lambda: 1)
        writes = 0

        def handler(*_):
            nonlocal writes
            writes += 1
            return "very private result"

        def projection(*_):
            raise ValueError("private projection error")

        with self.assertRaises(WriteSafetyError) as failure:
            guard.execute(**REQUEST, handler=handler, project_receipt=projection)
        self.assertEqual(failure.exception.code, "validation")
        self.assertEqual(writes, 0)
        for _ in range(2):
            with self.assertRaises(WriteSafetyError) as failure:
                guard.execute(**REQUEST, handler=handler, project_receipt=projection, resolve_receipt=self.fail)
            self.assertEqual(failure.exception.code, "replay_unavailable")
        self.assertEqual(writes, 1)
        from stackdeck_mcp_writes import canonical_hash
        key = {name: REQUEST[name] for name in ("scope", "operation", "idempotency_key")}
        claim = store.claim(**key, input_hash=canonical_hash(REQUEST["operation"], REQUEST["scope"], REQUEST["input_value"]),
                            claim_token="inspect", lease_ms=1, now_ms=2)
        self.assertTrue(claim.record["replayUnavailable"])
        self.assertIsNone(claim.record["receipt"])
        self.assertNotIn("private", repr(claim.record))

    def test_authorization_and_resolver_failure(self):
        guard = WriteGuard(store=MemoryStore(), clock=lambda: 1)
        options = {**REQUEST, "handler": lambda *_: "done", "project_receipt": lambda *_: "ref"}
        guard.execute(**options, resolve_receipt=lambda *_: "done")
        for dry_run in (True, False):
            with self.assertRaises(WriteSafetyError) as failure:
                guard.execute(**options, resolve_receipt=self.fail, authorize=lambda *_: False,
                              dry_run=dry_run, preview=self.fail)
            self.assertEqual(failure.exception.code, "forbidden")

        def missing(*_):
            raise LookupError("private")

        with self.assertRaises(WriteSafetyError) as failure:
            guard.execute(**options, resolve_receipt=missing)
        self.assertEqual(failure.exception.code, "replay_unavailable")
        self.assertTrue(guard.execute(**options, resolve_receipt=lambda *_: "done").replay)

    def test_approval_failures_release_and_check_release_result(self):
        store = MemoryStore()
        guard = WriteGuard(store=store, clock=lambda: 1)

        def unavailable(_):
            raise ConnectionError("approval offline")

        with self.assertRaises(WriteSafetyError) as outage:
            guard.execute(**REQUEST, handler=self.fail, approval=ApprovalHook(unavailable, self.fail))
        self.assertEqual(outage.exception.code, "store_error")
        self.assertIsInstance(outage.exception.__cause__, ConnectionError)
        self.assertEqual(store.size(), 0)
        with self.assertRaises(WriteSafetyError) as failure:
            guard.execute(**REQUEST, handler=self.fail, approval=ApprovalHook(
                lambda _: {"status": "rejected", "approval_id": "human-1"}, self.fail))
        self.assertEqual(failure.exception.code, "forbidden")
        with self.assertRaises(WriteSafetyError) as failure:
            guard.execute(**REQUEST, handler=self.fail, approval=ApprovalHook(lambda _: {"status": "pending"}, self.fail))
        self.assertEqual(failure.exception.code, "store_error")
        self.assertEqual(store.size(), 0)

        class CannotRelease(MemoryStore):
            def release(self, **kwargs):
                return False

        with self.assertRaises(WriteSafetyError) as failure:
            WriteGuard(store=CannotRelease()).execute(**REQUEST, handler=self.fail, approval=ApprovalHook(
                lambda _: {"status": "required"}, lambda _: {"status": "pending", "approval_id": "human-1"}))
        self.assertEqual(failure.exception.code, "store_error")

    def test_sqlite_transaction_and_expired_claim_ownership(self):
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        store = SqliteStore(conn)
        store.init()
        conn.execute("CREATE TABLE application (data INTEGER)")
        key = {name: REQUEST[name] for name in ("scope", "operation", "idempotency_key")}
        store.claim(**key, claim_token="a", input_hash="bound", lease_ms=1, now_ms=10)
        conn.execute("INSERT INTO application VALUES (1)")
        with self.assertRaises(WriteSafetyError) as failure:
            store.complete(**key, claim_token="a", receipt="unsafe", ttl_ms=10, now_ms=10)
        self.assertEqual(failure.exception.code, "store_error")
        conn.rollback()
        self.assertIsNone(conn.execute("SELECT data FROM application").fetchone())
        mismatch = store.claim(**key, claim_token="b", input_hash="changed", lease_ms=1, now_ms=11)
        self.assertEqual((mismatch.outcome, mismatch.record["inputHash"]), ("in_progress", "bound"))
        same = store.claim(**key, claim_token="b", input_hash="bound", lease_ms=10, now_ms=11)
        self.assertEqual((same.outcome, same.record["claimToken"]), ("in_progress", "a"))
        self.assertFalse(store.extend_lease(**key, claim_token="a", lease_ms=10, now_ms=12))
        self.assertFalse(store.extend_lease(**key, claim_token="b", lease_ms=10, now_ms=12))
        self.assertFalse(store.complete(**key, claim_token="b", receipt=None, ttl_ms=2, spent_key_retention_ms=25, now_ms=13))
        self.assertTrue(store.complete(**key, claim_token="a", receipt=None, ttl_ms=2, spent_key_retention_ms=25, now_ms=13))
        self.assertEqual(store.purge_expired(37), 0)
        self.assertEqual(store.purge_expired(38), 1)

    def test_handler_lease_error_and_pre_effect_release(self):
        class FailingHeartbeat(MemoryStore):
            def extend_lease(self, **_):
                raise WriteSafetyError("store_error", "offline")

        store = FailingHeartbeat()
        guard = WriteGuard(store=store, clock=lambda: 1)
        with self.assertRaises(WriteSafetyError) as failure:
            guard.execute(**REQUEST, handler=lambda _, ctx: ctx.extend_lease())
        self.assertEqual((failure.exception.code, failure.exception.status, failure.exception.retryable),
                         ("outcome_unknown", 500, False))
        with self.assertRaises(WriteSafetyError) as replay:
            guard.execute(**REQUEST, handler=lambda *_: self.fail("wrote twice"))
        self.assertEqual(replay.exception.code, "replay_unavailable")

        fresh = {**REQUEST, "idempotency_key": "pre-effect"}

        def validate(*_):
            raise PreEffectError("provider was never called")

        with self.assertRaises(PreEffectError):
            guard.execute(**fresh, handler=validate)
        self.assertFalse(guard.execute(**fresh, handler=lambda *_: "done").replay)
        self.assertTrue(guard.execute(**fresh, handler=lambda *_: self.fail("wrote twice")).replay)

    def test_invalid_timing_has_no_effect(self):
        guard = WriteGuard(store=MemoryStore(), clock=lambda: 100)
        for timing in ({"lease_ms": True}, {"lease_ms": 1.5}, {"ttl_ms": 0},
                       {"spent_key_retention_ms": 1}, {"lease_ms": 2**53 - 1}):
            with self.subTest(timing=timing), self.assertRaises(WriteSafetyError) as failure:
                guard.execute(**REQUEST, handler=self.fail, **timing)
            self.assertEqual(failure.exception.code, "validation")

    def test_sqlite_postgres_and_redis_refuse_invalid_stored_receipts(self):
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        sqlite = SqliteStore(conn)
        sqlite.init()
        guard = WriteGuard(store=sqlite, clock=lambda: 10)
        guard.execute(**REQUEST, handler=lambda *_: "saved")
        input_hash = conn.execute("SELECT input_hash FROM mcp_write_receipts").fetchone()[0]

        class RedisClient:
            def eval(self, *_):
                return ["existing", "10", input_hash, "9", "9", "20", "30", "0", receipt]

        redis = WriteGuard(store=RedisStore(RedisClient()), clock=lambda: 10)

        def query(sql, _):
            return [("succeeded", None, input_hash, receipt, 9, 9, None, 20, 30, 10)] if sql.startswith("SELECT status") else []

        postgres = WriteGuard(store=PostgresStore(query), clock=lambda: 10)
        for receipt in ('{"value":NaN}', '{"value":Infinity}', '{"value":-Infinity}', '[1e400]', '{"broken":}',
                        r'"\ud800"', '[' * 129 + 'null' + ']' * 129):
            conn.execute("UPDATE mcp_write_receipts SET receipt_json = ?", (receipt,))
            conn.commit()
            for adapter in (guard, redis, postgres):
                with self.subTest(receipt=receipt, adapter=adapter):
                    with self.assertRaises(WriteSafetyError) as failure:
                        adapter.execute(**REQUEST, handler=lambda *_: self.fail("rewrote corrupt receipt"),
                                        project_receipt=self.fail, resolve_receipt=self.fail)
                    self.assertEqual(failure.exception.code, "store_error")

    def test_memory_refuses_to_save_an_invalid_receipt(self):
        key = {k: REQUEST[k] for k in ("scope", "operation", "idempotency_key")}
        for text in ('1e400', r'"\ud800"', '[' * 129 + 'null' + ']' * 129):
            with self.subTest(receipt=text):
                store = MemoryStore()
                store.claim(**key, input_hash="hash", claim_token="owner", lease_ms=10, now_ms=1)
                with self.assertRaises(WriteSafetyError) as failure:
                    store.complete(**key, claim_token="owner", now_ms=2, ttl_ms=10, receipt=json.loads(text))
                self.assertEqual(failure.exception.code, "validation")


class AsyncGuardFailures(unittest.IsolatedAsyncioTestCase):
    async def test_async_adapter_id_and_two_argument_hooks(self):
        errors, seen = [], []

        async def report(error, cid):
            errors.append((error.correlation_id, cid))

        async def binding(data, server):
            return {"revision": 1}

        @safe_write_tool(WriteGuard(store=MemoryStore()), name="write", allow_default_scope=True,
                         authorize=lambda data, ctx: ctx.scope == "default", preview=lambda data, ctx: ctx.operation,
                         resolve_binding_context=binding, on_error=report)
        async def write(ctx: WriteContext):
            seen.append(ctx.correlation_id)
            raise RuntimeError("private")

        self.assertEqual((await write(dry_run=True))["preview"], "write")
        with self.assertRaisesRegex(Exception, "outcome_unknown") as raised:
            await write(idempotency_key="key")
        self.assertEqual(errors, [(seen[0], seen[0])])
        self.assertEqual(json.loads(str(raised.exception))["error"]["correlation_id"], seen[0])

    async def test_cancellation_during_hanging_projection_marks_receipt_unavailable(self):
        entered, unresolved = asyncio.Event(), asyncio.Event()
        guard = WriteGuard(store=MemoryStore())

        async def project(result, *_):
            entered.set()
            await unresolved.wait()
            return result

        options = {**REQUEST, "project_receipt": project, "resolve_receipt": lambda receipt, *_: receipt}
        call = asyncio.create_task(guard.execute_async(**options, handler=lambda *_: "saved"))
        await asyncio.wait_for(entered.wait(), 1)
        call.cancel()
        done, _ = await asyncio.wait({call}, timeout=0.5)
        if not done:
            unresolved.set()
            await asyncio.gather(call, return_exceptions=True)
            self.fail("Cancellation waited for receipt projection")
        with self.assertRaises(asyncio.CancelledError):
            await call
        with self.assertRaises(WriteSafetyError) as failure:
            await guard.execute_async(**options, handler=lambda *_: self.fail("wrote twice"))
        self.assertEqual(failure.exception.code, "replay_unavailable")

    async def test_cancellation_during_blocking_sync_projection_marks_receipt_unavailable(self):
        from concurrent.futures import ThreadPoolExecutor

        entered = asyncio.Event()
        release_thread = threading.Event()
        loop = asyncio.get_running_loop()
        guard = WriteGuard(store=MemoryStore())

        def blocking_project(result, *_):
            loop.call_soon_threadsafe(entered.set)
            release_thread.wait(5)
            return result

        # Even a saturated 1-worker default executor must not starve sync store persistence.
        single_worker = ThreadPoolExecutor(max_workers=1)
        loop.set_default_executor(single_worker)
        options = {**REQUEST, "project_receipt": blocking_project, "resolve_receipt": lambda receipt, *_: receipt}
        call = asyncio.create_task(guard.execute_async(**options, handler=lambda *_: "saved"))
        try:
            await asyncio.wait_for(entered.wait(), 1)
            call.cancel()
            done, _ = await asyncio.wait({call}, timeout=0.5)
            self.assertTrue(done, "Cancellation blocked on synchronous receipt projection")
            with self.assertRaises(asyncio.CancelledError):
                await call
            with self.assertRaises(WriteSafetyError) as failure:
                await guard.execute_async(**options, handler=lambda *_: self.fail("wrote twice"))
            self.assertEqual(failure.exception.code, "replay_unavailable")
        finally:
            release_thread.set()
            single_worker.shutdown(wait=True)

    async def test_cancellation_with_ready_async_projection_preserves_receipt_through_slow_complete(self):
        ready = asyncio.Event()
        complete_started = asyncio.Event()
        resume_complete = asyncio.Event()

        class SlowAsyncCompleteStore(MemoryStore):
            async def complete(self, **kwargs):
                complete_started.set()
                await resume_complete.wait()
                return super().complete(**kwargs)

        guard = WriteGuard(store=SlowAsyncCompleteStore())

        async def fast_project(result, *_):
            ready.set()
            await asyncio.sleep(0.01)
            return {"ref": result}

        options = {**REQUEST, "project_receipt": fast_project, "resolve_receipt": lambda receipt, *_: receipt["ref"]}
        call = asyncio.create_task(guard.execute_async(**options, handler=lambda *_: "saved"))
        await asyncio.wait_for(ready.wait(), 1)
        call.cancel()
        await asyncio.wait_for(complete_started.wait(), 1)
        await asyncio.sleep(1.15)
        self.assertFalse(call.done())
        resume_complete.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(call, 1)
        replay = await guard.execute_async(**options, handler=lambda *_: self.fail("wrote twice"))
        self.assertTrue(replay.replay)
        self.assertEqual(replay.result, "saved")

    async def test_sync_store_executor_preserves_caller_contextvars(self):
        import contextvars

        request_id: contextvars.ContextVar[str] = contextvars.ContextVar("request_id")
        seen: list[str] = []

        class ContextAwareStore(MemoryStore):
            def claim(self, **kwargs):
                seen.append(request_id.get())
                return super().claim(**kwargs)

        token = request_id.set("req_ctx_42")
        try:
            guard = WriteGuard(store=ContextAwareStore())
            outcome = await guard.execute_async(**REQUEST, handler=lambda *_: "saved")
        finally:
            request_id.reset(token)
        self.assertEqual(outcome.result, "saved")
        self.assertEqual(seen, ["req_ctx_42"])

    async def test_cancellation_during_failing_claim_still_propagates_cancelled_error(self):
        entered = asyncio.Event()
        resume = threading.Event()
        loop = asyncio.get_running_loop()

        class FailingClaim(MemoryStore):
            def claim(self, **kwargs):
                loop.call_soon_threadsafe(entered.set)
                resume.wait(2)
                raise OSError("db disconnected")

        guard = WriteGuard(store=FailingClaim())
        call = asyncio.create_task(guard.execute_async(**REQUEST, handler=lambda *_: self.fail("cancelled handler ran")))
        await asyncio.wait_for(entered.wait(), 1)
        call.cancel()
        await asyncio.sleep(0.02)
        resume.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(call, 2)

    async def test_cancellation_during_slow_claim_releases_without_truncation(self):
        entered = asyncio.Event()
        resume = threading.Event()
        loop = asyncio.get_running_loop()

        class VerySlowClaim(MemoryStore):
            def claim(self, **kwargs):
                loop.call_soon_threadsafe(entered.set)
                resume.wait(2)
                return super().claim(**kwargs)

        guard = WriteGuard(store=VerySlowClaim())
        call = asyncio.create_task(guard.execute_async(**REQUEST, handler=lambda *_: self.fail("cancelled handler ran")))
        await asyncio.wait_for(entered.wait(), 1)
        call.cancel()
        await asyncio.sleep(0.06)
        self.assertFalse(call.done())
        resume.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(call, 2)
        first = await guard.execute_async(**REQUEST, handler=lambda *_: "saved")
        self.assertFalse(first.replay)
        self.assertEqual(first.result, "saved")

    async def test_cancellation_during_completion_backoff_preserves_receipt(self):
        entered, resume = asyncio.Event(), asyncio.Event()

        class RetryOnce(MemoryStore):
            attempts = 0

            def complete(self, **kwargs):
                self.attempts += 1
                if self.attempts == 1:
                    raise OSError("temporary outage")
                return super().complete(**kwargs)

        sleep = asyncio.sleep

        async def pause(delay):
            self.assertEqual(delay, 0.005)
            entered.set()
            await resume.wait()

        store = RetryOnce()
        guard = WriteGuard(store=store, completion_retry_delays_ms=[0, 5])
        with patch("stackdeck_mcp_writes.guard.asyncio.sleep", pause):
            call = asyncio.create_task(guard.execute_async(**REQUEST, handler=lambda *_: "saved"))
            await asyncio.wait_for(entered.wait(), 1)
            call.cancel()
            await sleep(0)
            call.cancel()
            await sleep(0)
            self.assertFalse(call.done())
            resume.set()
            with self.assertRaises(asyncio.CancelledError):
                await call
        self.assertEqual(store.attempts, 2)
        replay = await guard.execute_async(**REQUEST, handler=lambda *_: self.fail("wrote twice"))
        self.assertTrue(replay.replay)
        self.assertEqual(replay.result, "saved")

    async def test_synchronous_store_io_does_not_block_the_loop(self):
        entered = asyncio.Event()
        resume = threading.Event()
        loop = asyncio.get_running_loop()

        class SlowClaim(MemoryStore):
            def claim(self, **kwargs):
                loop.call_soon_threadsafe(entered.set)
                if not resume.wait(0.5):
                    raise OSError("the loop could not make progress")
                return super().claim(**kwargs)

        guard = WriteGuard(store=SlowClaim())
        call = asyncio.create_task(guard.execute_async(**REQUEST, handler=lambda *_: "saved"))
        await asyncio.wait_for(entered.wait(), 1)
        resume.set()
        self.assertEqual((await call).result, "saved")

    async def test_cancellation_during_offloaded_claim_releases_before_handler(self):
        entered, claimed = asyncio.Event(), asyncio.Event()
        resume = threading.Event()
        loop = asyncio.get_running_loop()

        class SlowClaim(MemoryStore):
            def claim(self, **kwargs):
                loop.call_soon_threadsafe(entered.set)
                if not resume.wait(1):
                    raise OSError("claim never resumed")
                result = super().claim(**kwargs)
                loop.call_soon_threadsafe(claimed.set)
                return result

        guard = WriteGuard(store=SlowClaim())
        call = asyncio.create_task(guard.execute_async(**REQUEST, handler=lambda *_: self.fail("cancelled handler ran")))
        try:
            await asyncio.wait_for(entered.wait(), 1)
            call.cancel()
            await asyncio.sleep(0)
        finally:
            resume.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(call, 2)
        await asyncio.wait_for(claimed.wait(), 1)
        writes = []
        write = lambda *_: writes.append("saved") or "saved"
        first = await guard.execute_async(**REQUEST, handler=write)
        replay = await guard.execute_async(**REQUEST, handler=write)
        self.assertFalse(first.replay)
        self.assertTrue(replay.replay)
        self.assertEqual(writes, ["saved"])

    async def test_awaitable_store_methods_and_sqlite_worker_connection(self):
        backing = MemoryStore()
        loop = asyncio.get_running_loop()

        class AsyncStore:
            async def claim(self, **kwargs):
                self_loop = asyncio.get_running_loop()
                if self_loop is not loop:
                    raise AssertionError("store should run on the event loop")
                return backing.claim(**kwargs)

            async def complete(self, **kwargs):
                return backing.complete(**kwargs)

            async def release(self, **kwargs):
                return backing.release(**kwargs)

            async def extend_lease(self, **kwargs):
                return backing.extend_lease(**kwargs)

        async def validate(*_):
            raise PreEffectError("no write attempted")

        async def write(_, ctx):
            self.assertTrue(await ctx.extend_lease())
            return "saved"

        sqlite = SqliteStore(":memory:")
        self.addCleanup(sqlite.close)
        sqlite.init()
        for store in (AsyncStore(), sqlite):
            with self.subTest(store=type(store).__name__):
                guard = WriteGuard(store=store)
                with self.assertRaises(PreEffectError):
                    await guard.execute_async(**REQUEST, handler=validate)
                self.assertFalse((await guard.execute_async(**REQUEST, handler=write)).replay)
                self.assertTrue((await guard.execute_async(**REQUEST, handler=write)).replay)

    async def test_snapshot_provider_key_lease_and_async_preview(self):
        now = 10
        guard = WriteGuard(store=MemoryStore(), clock=lambda: now, default_lease_ms=10)
        payload = {"nested": [10]}
        entered = asyncio.Event()
        release = asyncio.Event()

        async def handler(data, ctx):
            nonlocal now
            self.assertEqual(data, {"nested": [10]})
            with self.assertRaises(TypeError):
                data["nested"].append(42)
            self.assertRegex(ctx.provider_key, r"^mcpw_[0-9a-f]{64}$")
            now = 18
            self.assertTrue(await ctx.extend_lease(20))
            entered.set()
            await release.wait()
            return 1

        options = {**REQUEST, "input_value": payload, "handler": handler}
        pending = guard.execute_async(**options)
        payload["nested"][0] = 40
        task = asyncio.create_task(pending)
        await entered.wait()
        now = 22
        with self.assertRaises(WriteSafetyError) as failure:
            await guard.execute_async(**{**options, "input_value": {"nested": [10]}})
        self.assertEqual(failure.exception.code, "in_progress")
        release.set()
        self.assertEqual((await task).result, 1)

        async def preview(data, _):
            return data["nested"]

        self.assertEqual((await guard.execute_async(**options, dry_run=True, preview=preview)).preview, [40])

    async def test_approval_held_during_async_request(self):
        guard = WriteGuard(store=MemoryStore(), clock=lambda: 100)
        entered = asyncio.Event()
        release = asyncio.Event()
        keys = []

        async def request(binding):
            keys.append(binding["approval_key"])
            entered.set()
            await release.wait()
            return {"status": "pending", "approval_id": "approval-1"}

        approval = ApprovalHook(lambda _: {"status": "required"}, request)
        options = {**REQUEST, "approval": approval, "handler": self.fail}
        first = asyncio.create_task(guard.execute_async(**options))
        await entered.wait()
        with self.assertRaises(WriteSafetyError) as failure:
            await guard.execute_async(**options)
        self.assertEqual(failure.exception.code, "in_progress")
        release.set()
        with self.assertRaises(WriteSafetyError) as failure:
            await first
        self.assertEqual(failure.exception.code, "approval_required")
        with self.assertRaises(WriteSafetyError):
            await guard.execute_async(**options)
        self.assertEqual(len(keys), 2)
        self.assertEqual(keys[0], keys[1])

    def test_safe_write_tool_preserves_default_and_varargs_hook_parameters(self):
        guard = WriteGuard(store=MemoryStore())
        seen_defaults: list[object] = []
        seen_varargs: list[int] = []

        def auth_with_default(_data, _write, require_admin=True):
            seen_defaults.append(require_admin)
            return require_admin is True

        def preview_with_varargs(*args):
            seen_varargs.append(len(args))
            return {"count": len(args)}

        @safe_write_tool(guard, name="items.create", scope="ws_1", authorize=auth_with_default, preview=preview_with_varargs)
        def create_item(name: str) -> dict[str, str]:
            return {"name": name}

        dry = create_item(name="a", idempotency_key="k1", dry_run=True)
        self.assertEqual(dry["preview"], {"count": 2})
        created = create_item(name="a", idempotency_key="k1")
        self.assertEqual(created["result"], {"name": "a"})
        self.assertEqual(seen_defaults, [True, True])
        self.assertEqual(seen_varargs, [2])

        captured_tenant = "ws_1"
        @safe_write_tool(
            guard, name="items.capture", scope="ws_1",
            authorize=lambda _d, _w, tenant=captured_tenant: tenant == "ws_1",
        )
        def capture_item(name: str) -> dict[str, str]:
            return {"name": name}

        self.assertEqual(capture_item(name="b", idempotency_key="k2")["result"], {"name": "b"})

    def test_sync_interrupt_with_on_event_does_not_raise_runtime_error(self):
        events: list[str] = []

        class InterruptOnComplete(MemoryStore):
            def complete(self, **kwargs):
                raise KeyboardInterrupt("ctrl-c")

        guard = WriteGuard(store=InterruptOnComplete(), on_event=lambda e: events.append(e.type))
        with self.assertRaises(KeyboardInterrupt):
            guard.execute(**REQUEST, handler=lambda *_: "ok")

    def test_reconcile_with_default_envelope_restores_replay(self):
        for receipt, replays in (({"kind": "write_receipt", "version": 1, "value": {"refund": "re_1"}}, True), (None, False)):
            store = MemoryStore()
            guard = WriteGuard(store=store)

            def fail(*_):
                raise RuntimeError("timeout")

            with self.assertRaises(WriteSafetyError) as unknown:
                guard.execute(**REQUEST, handler=fail)
            self.assertEqual(unknown.exception.code, "outcome_unknown")
            stuck, = store.list_stuck()
            self.assertTrue(store.reconcile(
                scope=stuck.scope, operation=stuck.operation, idempotency_key=stuck.idempotency_key,
                input_hash=stuck.input_hash, revision=stuck.revision, action="complete", receipt=receipt))
            runs = []
            handler = lambda *_: runs.append(1) or {"refund": "re_2"}  # noqa: E731
            if replays:
                outcome = guard.execute(**REQUEST, handler=handler)
                self.assertTrue(outcome.replay)
                self.assertEqual(outcome.result, {"refund": "re_1"})
            else:
                with self.assertRaises(WriteSafetyError) as unavailable:
                    guard.execute(**REQUEST, handler=handler)
                self.assertEqual(unavailable.exception.code, "replay_unavailable")
            self.assertEqual(runs, [])

    def test_invalid_correlation_id_rejected(self):
        guard = WriteGuard(store=MemoryStore())
        for bad in ("", "   ", "x" * 201, 123):
            with self.assertRaises(WriteSafetyError) as failure:
                guard.execute(**REQUEST, correlation_id=bad, handler=lambda *_: "ok")
            self.assertEqual(failure.exception.code, "validation")
