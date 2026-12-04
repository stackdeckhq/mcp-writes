from __future__ import annotations

import os
import sys
import time
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from stackdeck_mcp_writes import PostgresStore, RedisStore, WriteGuard, WriteSafetyError, build_redis_store_key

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
        args = dict(**key, input_value={"cents": 10}, handler=lambda *_: "refund_1",
                    project_receipt=lambda result, *_: result, resolve_receipt=lambda receipt, *_: receipt)
        self.assertFalse(guard.execute(**args).replay)
        self.assertEqual(guard.execute(**args).receipt, "refund_1")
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
