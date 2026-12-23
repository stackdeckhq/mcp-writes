import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, NonCallableMock, call

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from stackdeck_mcp_writes import MYSQL_SCHEMA_SQL, MysqlStore, WriteSafetyError, mysql_schema_sql

KEY = dict(scope="tenant", operation="ship", idempotency_key="a")
OWNED = dict(**KEY, claim_token="owner")
CLAIM = dict(**OWNED, input_hash="hash", lease_ms=10)


class MysqlTests(unittest.TestCase):
    def test_schema_and_identifiers(self):
        migration = (ROOT.parents[1] / "migrations/mysql/0001_init.sql") if len(ROOT.parents) > 1 else None
        if migration is not None and migration.is_file():
            self.assertEqual(MYSQL_SCHEMA_SQL.encode(), migration.read_bytes())
        else:
            self.assertIn("CREATE TABLE IF NOT EXISTS `mcp_write_receipts`", MYSQL_SCHEMA_SQL)
            self.assertIn("stuck_mcp_write_receipts", MYSQL_SCHEMA_SQL)
        self.assertIn("`select`.`order`", mysql_schema_sql("order", "select"))
        for bad in ("", "x\n", "db.table", "x`", "A", "x" * 64):
            self.assertRaises(WriteSafetyError, mysql_schema_sql, bad)
            self.assertRaises(WriteSafetyError, mysql_schema_sql, "ok", bad)
        query = Mock()
        MysqlStore(query_fn=query).init()
        query.assert_called_once_with(MYSQL_SCHEMA_SQL, ())

    def test_resolver_once_for_contended_claim(self):
        ours = ("in_progress", "owner", "hash", None, 100, None, 110, None, None)
        query = Mock(side_effect=[[("100",)], 0, [], 1, [ours]])
        resolver = Mock(return_value=query)
        store = MysqlStore(client=resolver)
        self.assertEqual(store.claim(**CLAIM).outcome, "claimed")
        resolver.assert_called_once_with()
        self.assertIn("UTC_TIMESTAMP(3)", query.call_args_list[0].args[0])
        with self.assertRaises(WriteSafetyError) as bad_surrogate:
            store.claim(scope="ws_\ud800", operation="op", idempotency_key="k", input_hash="h", claim_token="t", lease_ms=1000)
        self.assertEqual(bad_surrogate.exception.code, "validation")
        self.assertEqual(query.call_args_list[1].args[1][-2:], (100, 110))
        self.assertIn("FOR SHARE", query.call_args_list[2].args[0])
        self.assertEqual(query.call_args_list[1], query.call_args_list[3])
        for overrides in ({"scope": "x "}, {"claim_token": "x" * 129}, {"operation": "x" * 192}):
            self.assertRaises(WriteSafetyError, store.claim, **(CLAIM | overrides))
        resolver.assert_called_once_with()

    def test_duplicate_reported_as_one_row_is_not_a_claim(self):
        for affected, row, outcome in (
            (0, ("in_progress", "owner", "hash", None, 100, None, 110, None, None), "in_progress"),
            (1, ("in_progress", "other", "hash", None, 100, None, 110, None, None), "in_progress"),
            (1, ("in_progress", "owner", "hash", None, 99, None, 110, None, None), "in_progress"),
            (1, ("in_progress", "owner", "different", None, 100, None, 110, None, None), "in_progress"),
            (1, ("succeeded", "owner", "hash", "{}", 100, 100, None, 200, 300), "existing"),
        ):
            with self.subTest(affected=affected, row=row):
                query = Mock(side_effect=[affected, [row]])
                self.assertEqual(MysqlStore(query).claim(**CLAIM, now_ms=100).outcome, outcome)
                self.assertIn("ON DUPLICATE KEY UPDATE", query.call_args_list[0].args[0])

    def test_expired_key_is_reclaimed_by_a_guarded_update(self):
        expired = ("succeeded", "old", "hash", "{}", 1, 2, None, 3, 4)
        query = Mock(side_effect=[1, [expired], 1])
        self.assertEqual(MysqlStore(query).claim(**CLAIM, now_ms=100).outcome, "claimed")
        self.assertIn("retain_until_ms <=", query.call_args.args[0])

    def test_marker_and_owner_checks(self):
        marker = ("succeeded", "owner", "hash", None, 1, 2, None, 3, 4)
        query = Mock(side_effect=[0, [marker], 0, [(1,)], 0, [(1,)], 1, 3])
        store = MysqlStore(query)
        self.assertTrue(store.claim(**CLAIM, now_ms=100).record["replayUnavailable"])
        self.assertTrue(store.complete(**OWNED, receipt=None, ttl_ms=1, now_ms=100))
        self.assertEqual(query.call_args_list[2].args[1][0], "null")
        self.assertTrue(store.extend_lease(**OWNED, lease_ms=1, now_ms=100))
        self.assertTrue(store.release(**OWNED))
        self.assertEqual(store.purge_expired(100), 3)
        self.assertIn("receipt_json IS NOT NULL", query.call_args.args[0])

    def test_cursor_and_revision(self):
        row = ("tenant", "ship", "a", "hash", "in_progress", 100, 110, None, "owner")
        query = Mock(side_effect=[[row], [], 0, 1])
        store = MysqlStore(query)
        record, = store.list_stuck(now_ms=110)
        self.assertEqual(store.list_stuck(now_ms=110, cursor=record.cursor, limit=1), [])
        self.assertEqual(query.call_args.args[1], (110, 100, "tenant", "ship", "a", 1))
        self.assertFalse(store.reconcile(**KEY, input_hash="hash", action="release",
                                         revision="rev1:" + "0" * 64, now_ms=110))
        self.assertTrue(store.reconcile(**KEY, input_hash="hash", action="complete",
                                        revision=record.revision, receipt=None, now_ms=110))
        for statement in query.call_args_list[2:]:
            self.assertIn("SHA2(CONCAT", statement.args[0])
            self.assertIn("lease_expires_at_ms <=", statement.args[0])

    def test_dbapi_autocommit_and_transaction_ownership(self):
        connection = NonCallableMock(spec=["autocommit", "cursor", "commit", "rollback"], autocommit=False)
        self.assertRaises(WriteSafetyError, MysqlStore, connection)
        cursor = connection.cursor.return_value
        cursor.description = None
        cursor.rowcount = 1
        self.assertTrue(MysqlStore(client=lambda: connection).release(**OWNED))
        connection.autocommit = True
        store = MysqlStore(client=connection)
        cursor.description = [("now_ms",)]
        cursor.fetchall.return_value = []
        self.assertEqual(store.list_stuck(now_ms=10), [])
        self.assertEqual(cursor.close.call_args_list, [call(), call()])
        connection.autocommit = False
        self.assertRaises(WriteSafetyError, store.release, **OWNED)
        connection.commit.assert_not_called()
        connection.rollback.assert_not_called()
