from __future__ import annotations

import os
import sys
import time
import unittest
import uuid
from asyncio import run
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from stackdeck_mcp_writes import PostgresStore, RedisStore, WriteGuard, WriteSafetyError, build_redis_store_key, canonical_hash

PG_URL = os.environ.get("MCP_WRITES_POSTGRES_URL")
REDIS_URL = os.environ.get("MCP_WRITES_REDIS_URL")


class LivePythonStores(unittest.TestCase):
    def exercise(self, store):
        key = dict(operation="refund!", scope="tenant:é 😀", idempotency_key="refund!")
        claimed = store.claim(**key, input_hash="same", claim_token="first", lease_ms=1, now_ms=5)
        self.assertEqual(claimed.outcome, "claimed")
        mismatch = store.claim(**key, input_hash="changed", claim_token="wrong", lease_ms=10, now_ms=6)
        self.assertEqual((mismatch.outcome, mismatch.record["inputHash"]), ("in_progress", "same"))
        same = store.claim(**key, input_hash="same", claim_token="second", lease_ms=10, now_ms=6)
        self.assertEqual((same.outcome, same.record["claimToken"]), ("in_progress", "first"))
        self.assertFalse(store.extend_lease(**key, claim_token="first", lease_ms=25, now_ms=7))
        self.assertFalse(store.extend_lease(**key, claim_token="second", lease_ms=25, now_ms=7))
        self.assertFalse(store.release(**key, claim_token="second"))
        self.assertTrue(store.release(**key, claim_token="first"))

        now = time.time_ns() // 1_000_000
        guard = WriteGuard(store=store, default_ttl_ms=1_000, default_spent_key_retention_ms=10_000)
        args = dict(**key, input_value={"cents": 10}, binding_context={"region": "eu", "policy": None},
                    handler=lambda *_: "refund_1",
                    project_receipt=lambda result, *_: result, resolve_receipt=lambda receipt, *_: receipt)
        self.assertFalse(guard.execute(**args).replay)
        self.assertEqual(guard.execute(**args).receipt, "refund_1")
        with self.assertRaises(WriteSafetyError) as conflict:
            guard.execute(**dict(args, binding_context=None))
        self.assertEqual(conflict.exception.code, "conflict")
        observed = store.claim(**key, input_hash="irrelevant", claim_token="clock", lease_ms=5)
        self.assertGreaterEqual(observed.record["completedAtMs"], now - 1_000)
        self.assertGreaterEqual(observed.now_ms, observed.record["completedAtMs"])

    @unittest.skipUnless(PG_URL, "PostgreSQL URL is required.")
    def test_postgres_python_write_replay_and_purge(self):
        import psycopg
        table = "py_" + uuid.uuid4().hex
        with psycopg.connect(PG_URL, autocommit=True) as conn:
            store = PostgresStore(conn, table_name=table)
            try:
                store.init()
                self.exercise(store)
                self.assertEqual(store.purge_expired(time.time_ns() // 1_000_000), 0)
                self.assertEqual(store.purge_expired(time.time_ns() // 1_000_000 + 15_000), 1)
                # Verify query_fn callable remains supported alongside direct DB-API connections.
                def query(sql, params):
                    cursor = conn.execute(sql, params or None)
                    return cursor.fetchall() if cursor.description is not None else []

                callable_store = PostgresStore(query, table_name=table)
                self.assertEqual(callable_store.purge_expired(time.time_ns() // 1_000_000 + 15_000), 0)
            finally:
                conn.execute(f"DROP TABLE IF EXISTS {table}")

    @unittest.skipUnless(PG_URL, "PostgreSQL URL is required.")
    def test_postgres_request_resolver_and_forced_rls(self):
        import psycopg

        suffix = uuid.uuid4().hex
        table = f"py_rls_{suffix}"
        role = f"py_role_{suffix}"
        request_connection = ContextVar("request_connection")
        store = PostgresStore(client=request_connection.get, table_name=table)
        guard = WriteGuard(store=store, clock=lambda: 200)
        key = dict(scope="tenant_b", operation="ship", idempotency_key="complete")
        release_key = dict(key, idempotency_key="release")
        binding_context = {"region": "eu"}
        input_value = {"id": 7}
        input_hash = canonical_hash("ship", "tenant_b", input_value, binding_context=binding_context)
        receipt = dict(kind="write_receipt", version=1, value="shipped")
        complete = dict(key, input_hash=input_hash, action="complete", receipt=receipt, now_ms=200)
        release = dict(release_key, input_hash=input_hash, action="release", now_ms=200)

        def unexpected(*_):
            self.fail("the handler must never run while checking replay")

        options = dict(key, input_value=input_value, binding_context=binding_context, handler=unexpected)

        @contextmanager
        def as_tenant(tenant):
            with psycopg.connect(PG_URL) as conn:
                conn.execute(f"SET LOCAL ROLE {role}")
                if tenant is not None:
                    conn.execute("SELECT set_config('mcp_writes.tenant', %s, true)", (tenant,))
                token = request_connection.set(conn)
                try:
                    yield conn
                finally:
                    request_connection.reset(token)

        with psycopg.connect(PG_URL, autocommit=True) as admin:
            try:
                PostgresStore(client=admin, table_name=table).init()
                admin.execute(f"""CREATE ROLE {role} NOLOGIN NOSUPERUSER NOBYPASSRLS;
                    GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO {role};
                    ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE {table} FORCE ROW LEVEL SECURITY;
                    CREATE POLICY tenant_receipts ON {table} TO {role}
                    USING (scope = NULLIF(current_setting('mcp_writes.tenant', true), ''))
                    WITH CHECK (scope = NULLIF(current_setting('mcp_writes.tenant', true), ''))""")

                with as_tenant("tenant_b") as conn:
                    identity = conn.execute("""SELECT r.rolsuper, r.rolbypassrls, c.relforcerowsecurity, c.relowner = r.oid
                        FROM pg_roles r, pg_class c WHERE r.rolname = current_user AND c.oid = %s::regclass""",
                        (table,)).fetchone()
                    self.assertEqual(identity, (False, False, True, False))
                    self.assertEqual(store.claim(**key, input_hash=input_hash, claim_token="old",
                                                 lease_ms=50, now_ms=100).outcome, "claimed")
                    self.assertEqual(store.claim(**release_key, input_hash=input_hash, claim_token="marker",
                                                 lease_ms=50, now_ms=101).outcome, "claimed")
                    self.assertTrue(store.complete(**release_key, claim_token="marker", receipt=None,
                                                   replay_unavailable=True, ttl_ms=1_000, now_ms=120))

                with as_tenant("tenant_a"):
                    self.assertEqual(store.claim(**dict(key, scope="tenant_a"), input_hash=input_hash,
                                                 claim_token="tenant-a", lease_ms=50, now_ms=100).outcome, "claimed")
                    self.assertEqual([row.scope for row in store.list_stuck(now_ms=200)], ["tenant_a"])
                    self.assertEqual(store.list_stuck(scope="tenant_b", now_ms=200), [])
                    self.assertFalse(store.reconcile(**complete))
                    self.assertFalse(store.reconcile(**release))

                with as_tenant("tenant_b"):
                    self.assertEqual([(row.idempotency_key, row.reason) for row in store.list_stuck(now_ms=200)],
                                     [("complete", "lease_expired"), ("release", "replay_unavailable")])
                    self.assertFalse(store.reconcile(**dict(complete, input_hash="wrong")))
                    self.assertTrue(store.reconcile(**complete))
                    self.assertFalse(store.complete(**key, claim_token="old", receipt="stale", ttl_ms=1_000, now_ms=210))
                    self.assertTrue(store.reconcile(**release))
                    self.assertEqual(store.list_stuck(now_ms=200), [])
                    self.assertEqual(store.claim(**release_key, input_hash=input_hash, claim_token="fresh",
                                                 lease_ms=50, now_ms=200).outcome, "claimed")
                    replay = run(guard.execute_async(**options))
                    self.assertTrue(replay.replay)
                    self.assertEqual(replay.result, "shipped")

                with self.assertRaises(WriteSafetyError) as denied, as_tenant("tenant_a"):
                    guard.execute(**options)
                self.assertEqual(denied.exception.code, "store_error")
                self.assertIsInstance(denied.exception.__cause__, psycopg.errors.InsufficientPrivilege)

                with self.assertRaises(WriteSafetyError) as missing, as_tenant(None):
                    self.assertEqual(store.list_stuck(now_ms=300), [])
                    self.assertFalse(store.reconcile(**dict(release, now_ms=300)))
                    guard.execute(**options)
                self.assertEqual(missing.exception.code, "store_error")
                self.assertIsInstance(missing.exception.__cause__, psycopg.errors.InsufficientPrivilege)
                with self.assertRaises(psycopg.errors.InsufficientPrivilege), as_tenant(None):
                    store.claim(**dict(key, idempotency_key="missing-tenant"), input_hash=input_hash,
                                claim_token="missing", lease_ms=50)
            finally:
                admin.execute(f"DROP TABLE IF EXISTS {table}; DROP ROLE IF EXISTS {role}")

    @unittest.skipUnless(REDIS_URL, "Redis URL is required.")
    def test_redis_python_write_replay_and_malformed_record(self):
        import redis
        prefix = "mcp-writes-test:" + uuid.uuid4().hex + ":"
        with redis.Redis.from_url(REDIS_URL) as client:
            store = RedisStore(client, key_prefix=prefix)
            try:
                self.exercise(store)
                key = build_redis_store_key(prefix, "tenant:é 😀", "refund!", "bad")
                client.hset(key, mapping={"status": "in_progress", "inputHash": "hash", "createdAtMs": "bad", "claimToken": "a"})
                with self.assertRaises(WriteSafetyError) as failure:
                    store.claim(operation="refund!", scope="tenant:é 😀", idempotency_key="bad",
                                input_hash="hash", claim_token="new", lease_ms=10)
                self.assertEqual(failure.exception.code, "store_error")
                self.assertEqual(client.hget(key, "claimToken"), b"a")
            finally:
                keys = list(client.scan_iter(match=prefix + "*"))
                if keys:
                    client.delete(*keys)
