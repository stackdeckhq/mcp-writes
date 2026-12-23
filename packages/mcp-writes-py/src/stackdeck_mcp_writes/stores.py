from __future__ import annotations

import base64
import copy
import hashlib
import json
import math
import re
import sqlite3
import threading
from _thread import LockType
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from os import PathLike
from typing import Any, ContextManager, Literal, NoReturn, Protocol
from urllib.parse import quote

from .canonical import _FrozenDict, _FrozenList, MAX_SAFE_INTEGER, _OMITTED, snapshot_json
from .errors import WriteSafetyError
from .redis_script import REDIS_CLAIM_LUA, REDIS_COMPLETE_LUA, REDIS_EXTEND_LEASE_LUA, REDIS_RELEASE_LUA
from .timing import DEFAULT_SPENT_KEY_RETENTION_MS, DEFAULT_TTL_MS, current_ms, deadline, duration, retention, timestamp

TABLE_NAME_PATTERN = re.compile(r"[a-z_][a-z0-9_]{0,62}")
DEFAULT_TABLE_NAME = "mcp_write_receipts"
_PG_NOW = "floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint"
_SQL_FIELDS = """status, claim_token, input_hash, {receipt} AS receipt_json, created_at_ms,
    completed_at_ms, lease_expires_at_ms, expires_at_ms, retain_until_ms"""
_STUCK_FIELDS = """scope, operation, idempotency_key, input_hash, status,
    created_at_ms, lease_expires_at_ms, completed_at_ms, claim_token"""
_STUCK_WHERE = """receipt_json IS NULL AND ((status = 'in_progress' AND lease_expires_at_ms <= {now})
    OR (status = 'succeeded' AND receipt_json IS NULL))"""
_SQLITE_STUCK_ORDER = "created_at_ms, scope COLLATE BINARY, operation COLLATE BINARY, idempotency_key COLLATE BINARY"
_PG_STUCK_ORDER = 'created_at_ms, scope COLLATE "C", operation COLLATE "C", idempotency_key COLLATE "C"'
_PG_REVISION = """'rev1:' || pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(
    pg_catalog.concat(status, ':', created_at_ms, ':', lease_expires_at_ms, ':', completed_at_ms, ':', ':' || claim_token),
    'UTF8')), 'hex')"""
_REVISION_PATTERN = re.compile(r"rev1:[0-9a-f]{64}")
_CURSOR_PATTERN = re.compile(r"[A-Za-z0-9_-]+")

StuckReason = Literal["lease_expired", "replay_unavailable"]
ReconcileAction = Literal["complete", "release"]
StuckKey = tuple[int, str, str, str]


@dataclass(frozen=True)
class StuckWriteRecord:
    scope: str
    operation: str
    idempotency_key: str
    input_hash: str
    status: Literal["in_progress", "succeeded"]
    reason: StuckReason
    created_at_ms: int
    revision: str
    cursor: str
    lease_expires_at_ms: int | None = None
    completed_at_ms: int | None = None


def _validate_table_name(name: str) -> str:
    if not isinstance(name, str) or not TABLE_NAME_PATTERN.fullmatch(name):
        raise WriteSafetyError("validation", "Table name must use lowercase letters, digits, and underscores.")
    return name


def _table_sql(table_name: str, clock_type: str, receipt_type: str) -> str:
    return f"""CREATE TABLE IF NOT EXISTS {table_name} (
  scope TEXT NOT NULL,
  operation TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('in_progress', 'succeeded')),
  claim_token TEXT,
  input_hash TEXT NOT NULL,
  receipt_json {receipt_type},
  created_at_ms {clock_type} NOT NULL,
  completed_at_ms {clock_type},
  lease_expires_at_ms {clock_type},
  expires_at_ms {clock_type},
  retain_until_ms {clock_type},
  PRIMARY KEY (scope, operation, idempotency_key)
);"""


def sqlite_schema_sql(table_name: str = DEFAULT_TABLE_NAME) -> str:
    return _table_sql(_validate_table_name(table_name), "INTEGER", "TEXT") + (
        f"\nCREATE INDEX IF NOT EXISTS {table_name}_expires_at_idx ON {table_name}(expires_at_ms);"
        f"\nCREATE INDEX IF NOT EXISTS {table_name}_retain_until_idx ON {table_name}(retain_until_ms);"
        f"\nCREATE INDEX IF NOT EXISTS {table_name}_stuck_idx ON {table_name} ({_SQLITE_STUCK_ORDER}) WHERE receipt_json IS NULL;"
    )


def _postgres_table(table_name: str, schema_name: str | None) -> str:
    _validate_table_name(table_name)
    if schema_name is None:
        return table_name
    if not isinstance(schema_name, str) or not TABLE_NAME_PATTERN.fullmatch(schema_name):
        raise WriteSafetyError("validation", "Invalid Postgres schema_name.", details={"field": "schema_name"})
    return f'"{schema_name}"."{table_name}"'


def postgres_schema_sql(table_name: str = DEFAULT_TABLE_NAME, schema_name: str | None = None) -> str:
    table = _postgres_table(table_name, schema_name)
    return _table_sql(table, "BIGINT", "JSONB") + (
        f"\nCREATE INDEX IF NOT EXISTS expiry_{table_name} ON {table}(expires_at_ms);"
        f"\nCREATE INDEX IF NOT EXISTS retention_{table_name} ON {table}(retain_until_ms);"
        f"\nCREATE INDEX IF NOT EXISTS stuck_{table_name} ON {table} ({_PG_STUCK_ORDER}) WHERE receipt_json IS NULL;"
    )


SQLITE_SCHEMA_SQL = sqlite_schema_sql()
POSTGRES_SCHEMA_SQL = postgres_schema_sql()


@dataclass(frozen=True)
class ClaimResult:
    outcome: Literal["claimed", "in_progress", "existing"]
    record: dict[str, Any] | None = None
    took_over_expired_lease: bool = False
    now_ms: int | None = None


class WriteStore(Protocol):
    def claim(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
              claim_token: str, lease_ms: int, now_ms: int | None = None) -> ClaimResult: ...

    def complete(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                 receipt: Any, ttl_ms: int, now_ms: int | None = None,
                 spent_key_retention_ms: int | None = None,
                 replay_unavailable: bool = False) -> bool: ...

    def release(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str) -> bool: ...

    def extend_lease(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                     lease_ms: int, now_ms: int | None = None) -> bool: ...


class AsyncWriteStore(Protocol):
    async def claim(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
                    claim_token: str, lease_ms: int, now_ms: int | None = None) -> ClaimResult: ...

    async def complete(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                       receipt: Any, ttl_ms: int, now_ms: int | None = None,
                       spent_key_retention_ms: int | None = None,
                       replay_unavailable: bool = False) -> bool: ...

    async def release(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str) -> bool: ...

    async def extend_lease(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                           lease_ms: int, now_ms: int | None = None) -> bool: ...


class ReconcilableWriteStore(WriteStore, Protocol):
    def list_stuck(self, *, scope: str | None = None, operation: str | None = None,
                   now_ms: int | None = None, limit: int = 100, cursor: str | None = None) -> list[StuckWriteRecord]: ...

    def reconcile(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
                  action: ReconcileAction, revision: str, receipt: Any = _OMITTED, now_ms: int | None = None,
                  ttl_ms: int = DEFAULT_TTL_MS, spent_key_retention_ms: int | None = None) -> bool: ...


def _now(now_ms: int | None) -> int:
    return timestamp(current_ms() if now_ms is None else now_ms)


def _receipt_json(receipt: Any, unavailable: bool) -> str | None:
    if unavailable:
        return None
    # Guard snapshots have already passed the caller's configured limits.
    if type(receipt) is str:
        snapshot_json(receipt, MAX_SAFE_INTEGER, 1)
    elif type(receipt) not in (_FrozenDict, _FrozenList):
        receipt = snapshot_json(receipt)
    return json.dumps(receipt, ensure_ascii=False, allow_nan=False)


def _reject_non_finite(_: str) -> NoReturn:
    raise ValueError("Non-finite JSON number.")


def _receipt_float(token: str) -> float:
    value = float(token)
    if not math.isfinite(value):
        _reject_non_finite(token)
    return value


def _receipt_int(token: str) -> int | float:
    value = int(token)
    return value if abs(value) <= MAX_SAFE_INTEGER else _receipt_float(token)


def _decode_receipt(encoded: str | None) -> Any:
    if encoded is None:
        return None
    try:
        receipt = json.loads(encoded, parse_constant=_reject_non_finite, parse_float=_receipt_float, parse_int=_receipt_int)
        snapshot_json(receipt, MAX_SAFE_INTEGER, len(encoded))
        return receipt
    except (ValueError, RecursionError, WriteSafetyError) as exc:
        raise WriteSafetyError("store_error", "Store returned an invalid receipt.") from exc


def _record_ms(value: Any) -> int:
    try:
        if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
            value = int(value)
        return timestamp(value)
    except (ValueError, WriteSafetyError) as exc:
        raise WriteSafetyError("store_error", "Store returned an invalid timestamp.") from exc


def _stuck_limit(limit: int) -> int:
    if type(limit) is not int or not 1 <= limit <= 1_000:
        raise WriteSafetyError("validation", "limit must be an integer between 1 and 1000.", details={"field": "limit"})
    return limit


def _stuck_cursor(key: StuckKey) -> str:
    encoded = json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(encoded).decode("ascii").rstrip("=")


def _parse_stuck_cursor(cursor: str | None) -> StuckKey | None:
    if cursor is None:
        return None
    if isinstance(cursor, str) and _CURSOR_PATTERN.fullmatch(cursor):
        try:
            raw = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
            parts = json.loads(raw.decode("utf-8"))
            if isinstance(parts, list) and len(parts) == 4:
                created, scope, operation, key = parts
                if (type(created) is int and 0 <= created <= MAX_SAFE_INTEGER
                        and all(isinstance(value, str) for value in (scope, operation, key))):
                    position = (created, scope, operation, key)
                    if _stuck_cursor(position) == cursor:
                        return position
        except (ValueError, RecursionError):
            pass
    raise WriteSafetyError("validation", "Invalid stuck write cursor.", details={"field": "cursor"})


def _stuck_filters(sql: str, scope: str | None, operation: str | None, placeholder: str,
                   order: str, after: StuckKey | None) -> tuple[str, list[str | int]]:
    params: list[str | int] = []
    for column, value in (("scope", scope), ("operation", operation)):
        if value is not None:
            sql += f" AND {column} = {placeholder}"
            params.append(value)
    if after is not None:
        sql += f" AND ({order}) > ({', '.join([placeholder] * 4)})"
        params.extend(after)
    return sql, params


def _attempt_revision(status: str, created: int, lease: int | None, completed: int | None, token: str | None) -> str:
    # Keep this encoding in sync with the Postgres predicate and TypeScript stores.
    fields = (status, str(created), "" if lease is None else str(lease),
              "" if completed is None else str(completed), "" if token is None else ":" + token)
    return "rev1:" + hashlib.sha256(":".join(fields).encode("utf-8")).hexdigest()


def _decode_stuck(row: Sequence[Any]) -> StuckWriteRecord:
    scope, operation, key, input_hash, status, created, lease, completed, token = row
    if (not all(isinstance(value, str) for value in (scope, operation, key, input_hash))
            or (token is not None and not isinstance(token, str))):
        raise WriteSafetyError("store_error", "Store returned an invalid stuck record.")
    created = _record_ms(created)
    lease = None if lease is None else _record_ms(lease)
    completed = None if completed is None else _record_ms(completed)
    cursor = _stuck_cursor((created, scope, operation, key))
    revision = _attempt_revision(status, created, lease, completed, token)
    if status == "in_progress":
        return StuckWriteRecord(scope, operation, key, input_hash, "in_progress", "lease_expired",
                                created, revision, cursor,
                                lease_expires_at_ms=_record_ms(lease))
    if status == "succeeded":
        return StuckWriteRecord(scope, operation, key, input_hash, "succeeded", "replay_unavailable",
                                created, revision, cursor,
                                completed_at_ms=_record_ms(completed))
    raise WriteSafetyError("store_error", "Store returned an invalid stuck record status.")


def _validate_reconcile(action: ReconcileAction, revision: str, receipt: Any, now_ms: int | None,
                        ttl_ms: int, spent_key_retention_ms: int | None) -> tuple[int, int]:
    if action not in ("complete", "release"):
        raise WriteSafetyError("validation", "action must be complete or release.", details={"field": "action"})
    if not isinstance(revision, str) or not _REVISION_PATTERN.fullmatch(revision):
        raise WriteSafetyError("validation", "Invalid stuck write revision.", details={"field": "revision"})
    if action == "complete" and receipt is _OMITTED:
        raise WriteSafetyError("validation", "Completing reconciliation requires a receipt.", details={"field": "receipt"})
    now = _now(now_ms)
    retain = retention(ttl_ms, spent_key_retention_ms)
    if action == "complete":
        deadline(now, retain, "spent_key_retention_ms")
    return now, retain


def _decode_claim(row: Sequence[Any], now_ms: int) -> ClaimResult:
    status, token, input_hash, receipt, created, completed, lease, expires, retain = row
    if not isinstance(input_hash, str) or not input_hash:
        raise WriteSafetyError("store_error", "Store returned an invalid input hash.")
    record = {"status": status, "inputHash": input_hash, "createdAtMs": _record_ms(created)}
    if status == "in_progress" and isinstance(token, str) and token:
        record.update(claimToken=token, leaseExpiresAtMs=_record_ms(lease))
        return ClaimResult("in_progress", record, now_ms=now_ms)
    if status == "succeeded" and (receipt is None or isinstance(receipt, str)):
        record.update(receipt=_decode_receipt(receipt),
                      completedAtMs=_record_ms(completed), expiresAtMs=_record_ms(expires),
                      retainUntilMs=_record_ms(retain))
        if record["expiresAtMs"] <= record["completedAtMs"] or record["retainUntilMs"] < record["expiresAtMs"]:
            raise WriteSafetyError("store_error", "Store returned an invalid receipt lifetime.")
        if receipt is None:
            record["replayUnavailable"] = True
        return ClaimResult("existing", record, now_ms=now_ms)
    raise WriteSafetyError("store_error", "Store returned an invalid write record.")


class MemoryStore:
    def __init__(self, *, max_entries: int | None = None) -> None:
        self._capacity = None if max_entries is None else duration(max_entries, "max_entries")
        self._lock = threading.Lock()
        self._records: dict[tuple[str, str, str], dict[str, Any]] = {}

    def claim(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
              claim_token: str, lease_ms: int, now_ms: int | None = None) -> ClaimResult:
        key = (scope, operation, idempotency_key)
        now = _now(now_ms)
        expires = deadline(now, lease_ms, "lease_ms")
        with self._lock:
            existing = self._records.get(key)
            if existing is not None and existing["status"] == "succeeded":
                if existing.get("replayUnavailable") or now < existing["retainUntilMs"]:
                    return ClaimResult("existing", copy.deepcopy(existing), now_ms=now)
                existing = None
            if existing is not None:
                return ClaimResult("in_progress", copy.deepcopy(existing), now_ms=now)
            if self._capacity is not None and len(self._records) >= self._capacity:
                self._purge_locked(now)
                if len(self._records) >= self._capacity:
                    raise WriteSafetyError("store_error", "Memory store is at capacity.")
            self._records[key] = dict(status="in_progress", claimToken=claim_token, inputHash=input_hash,
                                      createdAtMs=now, leaseExpiresAtMs=expires)
            return ClaimResult("claimed")

    def complete(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                 receipt: Any, ttl_ms: int, now_ms: int | None = None,
                 spent_key_retention_ms: int | None = None,
                 replay_unavailable: bool = False) -> bool:
        key = (scope, operation, idempotency_key)
        now = _now(now_ms)
        expires = deadline(now, ttl_ms, "ttl_ms")
        retain = deadline(now, retention(ttl_ms, spent_key_retention_ms), "spent_key_retention_ms")
        with self._lock:
            existing = self._records.get(key)
            if existing is None or existing["claimToken"] != claim_token:
                return False
            if existing["status"] == "succeeded":
                return True
            encoded = _receipt_json(receipt, replay_unavailable)
            self._records[key] = dict(status="succeeded", claimToken=claim_token,
                                      inputHash=existing["inputHash"], createdAtMs=existing["createdAtMs"],
                                      receipt=_decode_receipt(encoded), completedAtMs=now,
                                      expiresAtMs=expires, retainUntilMs=retain)
            if replay_unavailable:
                self._records[key]["replayUnavailable"] = True
            return True

    def release(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str) -> bool:
        key = (scope, operation, idempotency_key)
        with self._lock:
            existing = self._records.get(key)
            if existing is None or existing["status"] != "in_progress" or existing["claimToken"] != claim_token:
                return False
            del self._records[key]
            return True

    def extend_lease(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                     lease_ms: int, now_ms: int | None = None) -> bool:
        now = _now(now_ms)
        expires = deadline(now, lease_ms, "lease_ms")
        with self._lock:
            existing = self._records.get((scope, operation, idempotency_key))
            if (existing is None or existing["status"] != "in_progress" or existing["claimToken"] != claim_token
                    or existing["leaseExpiresAtMs"] <= now):
                return False
            existing["leaseExpiresAtMs"] = max(expires, existing["leaseExpiresAtMs"])
            return True

    def purge_expired(self, before_ms: int) -> int:
        timestamp(before_ms, "before_ms")
        with self._lock:
            return self._purge_locked(before_ms)

    def _purge_locked(self, before_ms: int) -> int:
        keys = [key for key, rec in self._records.items()
                if rec["status"] == "succeeded" and not rec.get("replayUnavailable") and rec["retainUntilMs"] <= before_ms]
        for key in keys:
            del self._records[key]
        return len(keys)

    def size(self) -> int:
        with self._lock:
            return len(self._records)

    @staticmethod
    def _is_stuck(record: dict[str, Any], now: int) -> bool:
        if record["status"] == "in_progress":
            return record["leaseExpiresAtMs"] <= now
        return record.get("replayUnavailable", False)

    def list_stuck(self, *, scope: str | None = None, operation: str | None = None,
                   now_ms: int | None = None, limit: int = 100, cursor: str | None = None) -> list[StuckWriteRecord]:
        now = _now(now_ms)
        limit = _stuck_limit(limit)
        after = _parse_stuck_cursor(cursor)
        with self._lock:
            found = [
                _decode_stuck((*key, row["inputHash"], row["status"], row["createdAtMs"],
                               row.get("leaseExpiresAtMs"), row.get("completedAtMs"), row.get("claimToken")))
                for key, row in self._records.items()
                if (scope is None or key[0] == scope) and (operation is None or key[1] == operation)
                and self._is_stuck(row, now)
                and (after is None or (row["createdAtMs"], *key) > after)
            ]
        return sorted(found, key=lambda row: (row.created_at_ms, row.scope, row.operation, row.idempotency_key))[:limit]

    def reconcile(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
                  action: ReconcileAction, revision: str = "", receipt: Any = _OMITTED, now_ms: int | None = None,
                  ttl_ms: int = DEFAULT_TTL_MS, spent_key_retention_ms: int | None = None) -> bool:
        now, retain = _validate_reconcile(action, revision, receipt, now_ms, ttl_ms, spent_key_retention_ms)
        key = (scope, operation, idempotency_key)
        with self._lock:
            row = self._records.get(key)
            if row is None or row["inputHash"] != input_hash or not self._is_stuck(row, now):
                return False
            if _attempt_revision(row["status"], row["createdAtMs"], row.get("leaseExpiresAtMs"),
                                 row.get("completedAtMs"), row.get("claimToken")) != revision:
                return False
            if action == "release":
                del self._records[key]
                return True
            self._records[key] = dict(status="succeeded", claimToken=None, inputHash=input_hash,
                                      receipt=_decode_receipt(_receipt_json(receipt, False)), createdAtMs=row["createdAtMs"],
                                      completedAtMs=now, expiresAtMs=deadline(now, ttl_ms, "ttl_ms"),
                                      retainUntilMs=deadline(now, retain, "spent_key_retention_ms"))
            return True


class SqliteStore:
    _key_where = "scope = ? AND operation = ? AND idempotency_key = ?"
    _owned_where = _key_where + " AND status = 'in_progress' AND claim_token = ?"

    def __init__(self, conn: sqlite3.Connection | str | PathLike[str], table_name: str = DEFAULT_TABLE_NAME) -> None:
        self._table = _validate_table_name(table_name)
        self.schema_sql = sqlite_schema_sql(self._table)
        self._lock = threading.Lock()
        self._owns_connection = not isinstance(conn, sqlite3.Connection)
        self._conn = conn if isinstance(conn, sqlite3.Connection) else sqlite3.connect(conn, check_same_thread=False)

    def close(self) -> None:
        """Close a connection opened by this store."""
        with self._lock:
            if self._owns_connection:
                self._conn.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            if self._conn.in_transaction:
                raise WriteSafetyError("store_error", "SQLite write store requires a connection outside application transactions.")
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def init(self) -> None:
        with self._transaction() as db:
            create, *indexes = self.schema_sql.split(";")
            db.execute(create)
            if not db.execute(f"SELECT name FROM pragma_table_info('{self._table}') WHERE name = 'retain_until_ms'").fetchone():
                db.execute(f"ALTER TABLE {self._table} ADD COLUMN retain_until_ms INTEGER")
            db.execute(f"""UPDATE {self._table}
                SET retain_until_ms = MAX(expires_at_ms, completed_at_ms + {DEFAULT_SPENT_KEY_RETENTION_MS})
                WHERE status = 'succeeded' AND retain_until_ms IS NULL""")
            for statement in indexes:
                if statement.strip():
                    db.execute(statement)

    def claim(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
              claim_token: str, lease_ms: int, now_ms: int | None = None) -> ClaimResult:
        key = (scope, operation, idempotency_key)
        with self._transaction() as db:
            now = _now(now_ms)
            expires = deadline(now, lease_ms, "lease_ms")
            fields = _SQL_FIELDS.format(receipt="receipt_json")
            row = db.execute(f"SELECT {fields} FROM {self._table} WHERE {self._key_where}", key).fetchone()
            if row is not None:
                existing = _decode_claim(row, now)
                assert existing.record is not None
                if (existing.outcome != "existing" or existing.record.get("replayUnavailable")
                        or now < existing.record["retainUntilMs"]):
                    return existing
                db.execute(f"DELETE FROM {self._table} WHERE {self._key_where}", key)
            db.execute(f"""INSERT INTO {self._table} (scope, operation, idempotency_key, status,
                claim_token, input_hash, created_at_ms, lease_expires_at_ms)
                VALUES (?, ?, ?, 'in_progress', ?, ?, ?, ?)""", (*key, claim_token, input_hash, now, expires))
            return ClaimResult("claimed")

    def complete(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                 receipt: Any, ttl_ms: int, now_ms: int | None = None,
                 spent_key_retention_ms: int | None = None,
                 replay_unavailable: bool = False) -> bool:
        owned = (scope, operation, idempotency_key, claim_token)
        with self._transaction() as db:
            now = _now(now_ms)
            expires = deadline(now, ttl_ms, "ttl_ms")
            retain = deadline(now, retention(ttl_ms, spent_key_retention_ms), "spent_key_retention_ms")
            result = db.execute(f"""UPDATE {self._table} SET status = 'succeeded', receipt_json = ?,
                completed_at_ms = ?, expires_at_ms = ?, retain_until_ms = ?, lease_expires_at_ms = NULL
                WHERE {self._owned_where}""", (_receipt_json(receipt, replay_unavailable), now, expires, retain, *owned))
            return result.rowcount > 0 or db.execute(f"""SELECT 1 FROM {self._table} WHERE {self._key_where}
                AND status = 'succeeded' AND claim_token = ?""", owned).fetchone() is not None

    def release(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str) -> bool:
        with self._transaction() as db:
            return db.execute(f"DELETE FROM {self._table} WHERE {self._owned_where}",
                              (scope, operation, idempotency_key, claim_token)).rowcount > 0

    def extend_lease(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                     lease_ms: int, now_ms: int | None = None) -> bool:
        with self._transaction() as db:
            now = _now(now_ms)
            return db.execute(f"""UPDATE {self._table}
                SET lease_expires_at_ms = MAX(lease_expires_at_ms, ?)
                WHERE {self._owned_where} AND lease_expires_at_ms > ?""",
                (deadline(now, lease_ms, "lease_ms"), scope, operation, idempotency_key, claim_token, now)).rowcount > 0

    def purge_expired(self, before_ms: int) -> int:
        with self._transaction() as db:
            return db.execute(f"""DELETE FROM {self._table}
                              WHERE status = 'succeeded' AND receipt_json IS NOT NULL AND retain_until_ms <= ?""",
                              (timestamp(before_ms, "before_ms"),)).rowcount

    def list_stuck(self, *, scope: str | None = None, operation: str | None = None,
                   now_ms: int | None = None, limit: int = 100, cursor: str | None = None) -> list[StuckWriteRecord]:
        limit = _stuck_limit(limit)
        order = _SQLITE_STUCK_ORDER
        where, filters = _stuck_filters(_STUCK_WHERE.format(now="?"), scope, operation, "?", order, _parse_stuck_cursor(cursor))
        with self._transaction() as db:
            rows = db.execute(f"""SELECT {_STUCK_FIELDS} FROM {self._table}
                WHERE {where} ORDER BY {order} LIMIT ?""", (_now(now_ms), *filters, limit)).fetchall()
        return [_decode_stuck(row) for row in rows]

    def reconcile(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
                  action: ReconcileAction, revision: str = "", receipt: Any = _OMITTED, now_ms: int | None = None,
                  ttl_ms: int = DEFAULT_TTL_MS, spent_key_retention_ms: int | None = None) -> bool:
        key = (scope, operation, idempotency_key)
        where = f"{self._key_where} AND input_hash = ? AND {_STUCK_WHERE.format(now='?')}"
        with self._transaction() as db:
            now, retain = _validate_reconcile(action, revision, receipt, now_ms, ttl_ms, spent_key_retention_ms)
            row = db.execute(f"SELECT {_STUCK_FIELDS} FROM {self._table} WHERE {where}", (*key, input_hash, now)).fetchone()
            if row is None or _decode_stuck(row).revision != revision:
                return False
            # BEGIN IMMEDIATE holds the write lock until the change commits.
            if action == "release":
                return db.execute(f"DELETE FROM {self._table} WHERE {self._key_where}", key).rowcount > 0
            return db.execute(f"""UPDATE {self._table} SET status = 'succeeded', claim_token = NULL,
                receipt_json = ?, completed_at_ms = ?, expires_at_ms = ?, retain_until_ms = ?,
                lease_expires_at_ms = NULL WHERE {self._key_where}""",
                (_receipt_json(receipt, False), now, deadline(now, ttl_ms, "ttl_ms"),
                 deadline(now, retain, "spent_key_retention_ms"), *key)).rowcount > 0


PostgresQuery = Callable[[str, tuple[Any, ...]], Sequence[Sequence[Any]]]


class PostgresCursor(Protocol):
    @property
    def description(self) -> Sequence[Any] | None: ...

    def execute(self, sql: str, params: tuple[Any, ...] | None, /) -> Any: ...

    def fetchall(self) -> Sequence[Sequence[Any]]: ...


class PostgresConnection(Protocol):
    @property
    def autocommit(self) -> bool: ...

    def cursor(self) -> ContextManager[PostgresCursor]: ...


PostgresClient = PostgresConnection | PostgresQuery
PostgresClientResolver = Callable[[], PostgresClient]


def _pg_query_adapter(source: PostgresClient, lock: LockType | None = None) -> PostgresQuery:
    if callable(source):
        return source
    cursor_fn = getattr(source, "cursor", None)
    if not callable(cursor_fn):
        raise WriteSafetyError("validation", "PostgresStore requires a query callable or an autocommit DB-API connection.")
    if lock is not None and getattr(source, "autocommit", None) is not True:
        raise WriteSafetyError("validation", "PostgresStore requires a connection with autocommit=True.")

    def run(sql: str, params: tuple[Any, ...]) -> Sequence[Sequence[Any]]:
        with lock if lock is not None else nullcontext():
            if lock is not None and getattr(source, "autocommit", None) is not True:
                raise WriteSafetyError("store_error", "PostgresStore connection must stay in autocommit=True mode.")
            with source.cursor() as cur:
                cur.execute(sql, params or None)
                return cur.fetchall() if cur.description is not None else []

    return run


def _mysql_table(table_name: str, schema_name: str | None) -> str:
    table = f"`{_validate_table_name(table_name)}`"
    return table if schema_name is None else f"`{_validate_table_name(schema_name)}`.{table}"


def mysql_schema_sql(table_name: str = DEFAULT_TABLE_NAME, schema_name: str | None = None) -> str:
    table = _mysql_table(table_name, schema_name)
    return f"""CREATE TABLE IF NOT EXISTS {table} (
  scope VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  operation VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  idempotency_key VARCHAR(200) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  status VARCHAR(32) NOT NULL CHECK (status IN ('in_progress', 'succeeded')),
  claim_token VARCHAR(128),
  input_hash CHAR(64) NOT NULL,
  receipt_json LONGTEXT,
  created_at_ms BIGINT NOT NULL,
  completed_at_ms BIGINT,
  lease_expires_at_ms BIGINT,
  expires_at_ms BIGINT,
  retain_until_ms BIGINT,
  PRIMARY KEY (scope, operation, idempotency_key),
  INDEX `retention_{table_name[:54]}` (retain_until_ms),
  INDEX `stuck_{table_name[:54]}` (status, created_at_ms, scope, operation, idempotency_key)
) ENGINE=InnoDB DEFAULT CHARACTER SET=utf8mb4 COLLATE=utf8mb4_bin;
"""


MYSQL_SCHEMA_SQL = mysql_schema_sql()
_MYSQL_ORDER = "created_at_ms, scope, operation, idempotency_key"
_MYSQL_REVISION = """CONCAT('rev1:', SHA2(CONCAT(status, ':', created_at_ms, ':',
    COALESCE(lease_expires_at_ms, ''), ':', COALESCE(completed_at_ms, ''), ':',
    COALESCE(CONCAT(':', claim_token), '')), 256))"""
_MYSQL_STUCK = _STUCK_WHERE.format(now="%s")
_MYSQL_EXPIRED = "status = 'succeeded' AND receipt_json IS NOT NULL AND retain_until_ms <= %s"
_MYSQL_FINISH = """status = 'succeeded', receipt_json = %s, completed_at_ms = %s,
    expires_at_ms = %s, retain_until_ms = %s, lease_expires_at_ms = NULL"""


class MysqlCursor(PostgresCursor, Protocol):
    @property
    def rowcount(self) -> int: ...

    def close(self) -> None: ...


class MysqlConnection(Protocol):
    def cursor(self) -> MysqlCursor: ...


MysqlQuery = Callable[[str, tuple[Any, ...]], Sequence[Sequence[Any]] | int]
MysqlClient = MysqlConnection | MysqlQuery
MysqlClientResolver = Callable[[], MysqlClient]


def _mysql_query_adapter(source: MysqlClient, lock: LockType | None = None) -> MysqlQuery:
    if callable(source):
        return source

    def autocommit() -> bool:
        getter = getattr(source, "get_autocommit", None)
        return (getter() if callable(getter) else getattr(source, "autocommit", None)) is True

    if not callable(getattr(source, "cursor", None)) or (lock is not None and not autocommit()):
        raise WriteSafetyError("validation", "Use an autocommit MySQL connection or a transaction resolver.")

    def run(sql: str, params: tuple[Any, ...]) -> Sequence[Sequence[Any]] | int:
        with lock if lock is not None else nullcontext():
            if lock is not None and not autocommit():
                raise WriteSafetyError("store_error", "MysqlStore connection must stay in autocommit mode.")
            cursor = source.cursor()
            try:
                cursor.execute(sql, params)
                return cursor.fetchall() if cursor.description is not None else cursor.rowcount
            finally:
                cursor.close()

    return run


def _mysql_rows(query: MysqlQuery, sql: str, params: tuple[Any, ...]) -> Sequence[Sequence[Any]]:
    rows = query(sql, params)
    if isinstance(rows, int):
        raise WriteSafetyError("store_error", "MySQL query must return rows for SELECT.")
    return rows


def _mysql_count(query: MysqlQuery, sql: str, params: tuple[Any, ...]) -> int:
    count = query(sql, params)
    if type(count) is not int or count < 0:
        raise WriteSafetyError("store_error", "MySQL query must return an affected row count for writes.")
    return count


def _mysql_now(query: MysqlQuery, now_ms: int | None) -> int:
    if now_ms is not None:
        return timestamp(now_ms)
    rows = _mysql_rows(query, "SELECT CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(3)) DIV 1000 AS SIGNED)", ())
    return _record_ms(rows[0][0])


def _mysql_key(scope: str, operation: str, key: str) -> tuple[str, str, str]:
    # utf8mb4_bin pads comparisons with spaces. Reject aliases before INSERT.
    if any(
        len(s) > limit or s.endswith(" ") or any(0xD800 <= ord(ch) <= 0xDFFF for ch in s)
        for s, limit in ((scope, 191), (operation, 191), (key, 200))
    ):
        raise WriteSafetyError("validation", "Invalid MySQL key length, encoding or trailing space.")
    return scope, operation, key


class MysqlStore:
    """Queries return tuple rows for SELECT and an affected row count for writes."""

    _key_where = "scope = %s AND operation = %s AND idempotency_key = %s"
    _owned_where = _key_where + " AND status = 'in_progress' AND CAST(claim_token AS BINARY) = %s"

    def __init__(self, query_fn: MysqlClient | None = None, table_name: str = DEFAULT_TABLE_NAME,
                 *, client: MysqlConnection | MysqlClientResolver | None = None,
                 schema_name: str | None = None) -> None:
        if (query_fn is None) == (client is None):
            raise WriteSafetyError("validation", "Provide one MySQL client or query callable.")
        if callable(client):
            self._resolve_query = lambda: _mysql_query_adapter(client())
        else:
            source = query_fn if client is None else client
            assert source is not None
            query = _mysql_query_adapter(source, threading.Lock())
            self._resolve_query = lambda: query
        self._table = _mysql_table(table_name, schema_name)
        self.schema_sql = mysql_schema_sql(table_name, schema_name)

    def init(self) -> None:
        self._resolve_query()(self.schema_sql, ())

    def claim(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
              claim_token: str, lease_ms: int, now_ms: int | None = None) -> ClaimResult:
        key = _mysql_key(scope, operation, idempotency_key)
        if not claim_token or not input_hash or len(claim_token) > 128 or len(input_hash) > 64 or input_hash.endswith(" "):
            raise WriteSafetyError("validation", "Invalid MySQL claim token or input hash.")
        query = self._resolve_query()
        now = _mysql_now(query, now_ms)
        fields = (claim_token, input_hash, now, deadline(now, lease_ms, "lease_ms"))
        for _ in range(3):
            # INSERT IGNORE share-locks an existing row, so reclaiming it deadlocks concurrent transactions on the
            # S -> X upgrade. This no-op update takes the exclusive lock up front, at every isolation level.
            inserted = _mysql_count(query, f"""INSERT INTO {self._table}
                (scope, operation, idempotency_key, status, claim_token, input_hash, created_at_ms, lease_expires_at_ms)
                VALUES (%s, %s, %s, 'in_progress', %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE claim_token = {self._table}.claim_token""", (*key, *fields))
            rows = _mysql_rows(query, f"""SELECT {_SQL_FIELDS.format(receipt='receipt_json')} FROM {self._table}
                WHERE {self._key_where} FOR SHARE""", key)
            if not rows:
                continue
            # Drivers with CLIENT_FOUND_ROWS report one row for a duplicate too, so confirm the row is this claim.
            # That relies on each attempt having its own claim token.
            if inserted == 1 and tuple(rows[0][:3]) == ("in_progress", claim_token, input_hash) and int(rows[0][4]) == now:
                return ClaimResult("claimed")
            existing = _decode_claim(rows[0], now)
            if (existing.outcome != "existing" or not existing.record or existing.record.get("replayUnavailable")
                    or existing.record["retainUntilMs"] > now):
                return existing
            if _mysql_count(query, f"""UPDATE {self._table} SET status = 'in_progress', claim_token = %s,
                input_hash = %s, created_at_ms = %s, lease_expires_at_ms = %s, receipt_json = NULL,
                completed_at_ms = NULL, expires_at_ms = NULL, retain_until_ms = NULL
                WHERE {self._key_where} AND {_MYSQL_EXPIRED}""", (*fields, *key, now)):
                return ClaimResult("claimed")
        raise WriteSafetyError("store_error", "MySQL claim contended repeatedly.")

    def complete(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                 receipt: Any, ttl_ms: int, now_ms: int | None = None,
                 spent_key_retention_ms: int | None = None,
                 replay_unavailable: bool = False) -> bool:
        retain = retention(ttl_ms, spent_key_retention_ms)
        owned = (*_mysql_key(scope, operation, idempotency_key), claim_token)
        query = self._resolve_query()
        now = _mysql_now(query, now_ms)
        fields = (_receipt_json(receipt, replay_unavailable), now, now + ttl_ms,
                  deadline(now, retain, "spent_key_retention_ms"))
        if _mysql_count(query, f"UPDATE {self._table} SET {_MYSQL_FINISH} WHERE {self._owned_where}", (*fields, *owned)):
            return True
        return bool(_mysql_rows(query, f"""SELECT 1 FROM {self._table} WHERE {self._key_where}
            AND status = 'succeeded' AND CAST(claim_token AS BINARY) = %s FOR SHARE""", owned))

    def release(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str) -> bool:
        owned = (*_mysql_key(scope, operation, idempotency_key), claim_token)
        return bool(_mysql_count(self._resolve_query(), f"DELETE FROM {self._table} WHERE {self._owned_where}", owned))

    def extend_lease(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                     lease_ms: int, now_ms: int | None = None) -> bool:
        query = self._resolve_query()
        now = _mysql_now(query, now_ms)
        where = self._owned_where + " AND lease_expires_at_ms > %s"
        params = (*_mysql_key(scope, operation, idempotency_key), claim_token, now)
        changed = _mysql_count(query, f"""UPDATE {self._table}
            SET lease_expires_at_ms = GREATEST(lease_expires_at_ms, %s) WHERE {where}""",
            (deadline(now, lease_ms, "lease_ms"), *params))
        # Some drivers return zero for an unchanged, already longer lease.
        return bool(changed or _mysql_rows(query, f"SELECT 1 FROM {self._table} WHERE {where} FOR SHARE", params))

    def purge_expired(self, before_ms: int) -> int:
        return _mysql_count(self._resolve_query(), f"DELETE FROM {self._table} WHERE {_MYSQL_EXPIRED}",
                            (timestamp(before_ms, "before_ms"),))

    def list_stuck(self, *, scope: str | None = None, operation: str | None = None,
                   now_ms: int | None = None, limit: int = 100, cursor: str | None = None) -> list[StuckWriteRecord]:
        limit = _stuck_limit(limit)
        where, filters = _stuck_filters(_MYSQL_STUCK, scope, operation, "%s", _MYSQL_ORDER, _parse_stuck_cursor(cursor))
        query = self._resolve_query()
        rows = _mysql_rows(query, f"""SELECT {_STUCK_FIELDS} FROM {self._table}
            WHERE {where} ORDER BY {_MYSQL_ORDER} LIMIT %s""", (_mysql_now(query, now_ms), *filters, limit))
        return [_decode_stuck(row) for row in rows]

    def reconcile(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
                  action: ReconcileAction, revision: str = "", receipt: Any = _OMITTED, now_ms: int | None = None,
                  ttl_ms: int = DEFAULT_TTL_MS, spent_key_retention_ms: int | None = None) -> bool:
        _, retain = _validate_reconcile(action, revision, receipt, now_ms, ttl_ms, spent_key_retention_ms)
        key = _mysql_key(scope, operation, idempotency_key)
        query = self._resolve_query()
        now = _mysql_now(query, now_ms)
        where = (f"{self._key_where} AND CAST(input_hash AS BINARY) = %s AND {_MYSQL_STUCK}"
                 f" AND {_MYSQL_REVISION} = %s")
        params = (*key, input_hash, now, revision)
        if action == "release":
            return bool(_mysql_count(query, f"DELETE FROM {self._table} WHERE {where}", params))
        fields = (_receipt_json(receipt, False), now, now + ttl_ms, deadline(now, retain, "spent_key_retention_ms"))
        return bool(_mysql_count(query, f"UPDATE {self._table} SET {_MYSQL_FINISH}, claim_token = NULL WHERE {where}",
                                 (*fields, *params)))


class PostgresStore:
    """Accepts a static client or a resolver for a caller-owned request connection."""

    _key_where = "scope = %s AND operation = %s AND idempotency_key = %s"
    _owned_where = _key_where + " AND status = 'in_progress' AND claim_token = %s"

    def __init__(self, query_fn: PostgresClient | None = None, table_name: str = DEFAULT_TABLE_NAME,
                 *, client: PostgresConnection | PostgresClientResolver | None = None,
                 schema_name: str | None = None) -> None:
        if (query_fn is None) == (client is None):
            raise WriteSafetyError("validation", "Provide one Postgres client or query callable.")
        if callable(client):
            def resolve() -> PostgresQuery:
                # A request may need its connection while another waits on its row lock.
                return _pg_query_adapter(client())
            self._resolve_query = resolve
        else:
            source = query_fn if client is None else client
            assert source is not None
            query = _pg_query_adapter(source, threading.Lock())
            self._resolve_query = lambda: query
        self._table = _postgres_table(table_name, schema_name)
        self.schema_sql = postgres_schema_sql(table_name, schema_name)

    def init(self) -> None:
        query = self._resolve_query()
        create, *indexes = self.schema_sql.split(";")
        query(create, ())
        query(f"ALTER TABLE {self._table} ADD COLUMN IF NOT EXISTS retain_until_ms BIGINT", ())
        query(f"""UPDATE {self._table}
            SET retain_until_ms = GREATEST(expires_at_ms, completed_at_ms + {DEFAULT_SPENT_KEY_RETENTION_MS})
            WHERE status = 'succeeded' AND retain_until_ms IS NULL""", ())
        for statement in indexes:
            if statement.strip():
                query(statement.strip(), ())

    def claim(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
              claim_token: str, lease_ms: int, now_ms: int | None = None) -> ClaimResult:
        deadline(_now(now_ms), lease_ms, "lease_ms")
        query = self._resolve_query()
        observed = f"COALESCE(%s::bigint, {_PG_NOW})"
        key = (scope, operation, idempotency_key)
        for _ in range(3):
            rows = query(f"""WITH observed AS MATERIALIZED (SELECT {observed} AS now_ms)
            INSERT INTO {self._table} AS stored (
                scope, operation, idempotency_key, status, claim_token, input_hash, created_at_ms, lease_expires_at_ms
            ) SELECT %s, %s, %s, 'in_progress', %s, %s, observed.now_ms, observed.now_ms + %s::bigint
                FROM observed
                WHERE observed.now_ms BETWEEN 0 AND {MAX_SAFE_INTEGER} - %s::bigint
            ON CONFLICT (scope, operation, idempotency_key) DO UPDATE SET
                status = 'in_progress', claim_token = EXCLUDED.claim_token, input_hash = EXCLUDED.input_hash,
                created_at_ms = EXCLUDED.created_at_ms,
                lease_expires_at_ms = EXCLUDED.lease_expires_at_ms,
                receipt_json = NULL, completed_at_ms = NULL, expires_at_ms = NULL, retain_until_ms = NULL
            WHERE stored.status = 'succeeded' AND stored.receipt_json IS NOT NULL AND stored.retain_until_ms <= EXCLUDED.created_at_ms
            RETURNING 1""", (now_ms, *key, claim_token, input_hash, lease_ms, lease_ms))
            if rows:
                return ClaimResult("claimed")
            fields = _SQL_FIELDS.format(receipt="receipt_json::text")
            rows = query(f"""SELECT {fields}, {observed} AS now_ms FROM {self._table}
                WHERE {self._key_where}""", (now_ms, *key))
            if not rows:
                continue
            now = _record_ms(rows[0][-1])
            existing = _decode_claim(rows[0][:-1], now)
            assert existing.record is not None
            if (existing.outcome == "existing" and not existing.record.get("replayUnavailable")
                    and existing.record["retainUntilMs"] <= now):
                continue
            return existing
        raise WriteSafetyError("store_error", "Postgres claim contended repeatedly.")

    def complete(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                 receipt: Any, ttl_ms: int, now_ms: int | None = None,
                 spent_key_retention_ms: int | None = None,
                 replay_unavailable: bool = False) -> bool:
        retain = retention(ttl_ms, spent_key_retention_ms)
        deadline(_now(now_ms), retain, "spent_key_retention_ms")
        owned = (scope, operation, idempotency_key, claim_token)
        query = self._resolve_query()
        rows = query(f"""WITH observed AS MATERIALIZED (SELECT COALESCE(%s::bigint, {_PG_NOW}) AS now_ms)
            UPDATE {self._table} SET status = 'succeeded', receipt_json = %s::jsonb, completed_at_ms = observed.now_ms,
                expires_at_ms = observed.now_ms + %s::bigint, retain_until_ms = observed.now_ms + %s::bigint,
                lease_expires_at_ms = NULL FROM observed WHERE {self._owned_where}
                AND observed.now_ms BETWEEN 0 AND {MAX_SAFE_INTEGER} - %s::bigint RETURNING idempotency_key""",
            (now_ms, _receipt_json(receipt, replay_unavailable), ttl_ms, retain, *owned, retain))
        return bool(rows or query(f"""SELECT 1 FROM {self._table} WHERE {self._key_where}
            AND status = 'succeeded' AND claim_token = %s""", owned))

    def release(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str) -> bool:
        query = self._resolve_query()
        return bool(query(f"DELETE FROM {self._table} WHERE {self._owned_where} RETURNING idempotency_key",
                          (scope, operation, idempotency_key, claim_token)))

    def extend_lease(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                     lease_ms: int, now_ms: int | None = None) -> bool:
        deadline(_now(now_ms), lease_ms, "lease_ms")
        now = f"COALESCE(%s::bigint, {_PG_NOW})"
        query = self._resolve_query()
        return bool(query(f"""WITH observed AS MATERIALIZED (SELECT {now} AS now_ms)
            UPDATE {self._table} SET lease_expires_at_ms = GREATEST(lease_expires_at_ms, observed.now_ms + %s::bigint)
            FROM observed WHERE {self._owned_where} AND lease_expires_at_ms > observed.now_ms
            AND observed.now_ms BETWEEN 0 AND {MAX_SAFE_INTEGER} - %s::bigint RETURNING idempotency_key""",
            (now_ms, lease_ms, scope, operation, idempotency_key, claim_token, lease_ms)))

    def purge_expired(self, before_ms: int) -> int:
        query = self._resolve_query()
        rows = query(f"""WITH deleted AS (DELETE FROM {self._table}
            WHERE status = 'succeeded' AND receipt_json IS NOT NULL AND retain_until_ms <= %s RETURNING 1)
            SELECT count(*) FROM deleted""", (timestamp(before_ms, "before_ms"),))
        return int(rows[0][0])

    def list_stuck(self, *, scope: str | None = None, operation: str | None = None,
                   now_ms: int | None = None, limit: int = 100, cursor: str | None = None) -> list[StuckWriteRecord]:
        if now_ms is not None:
            timestamp(now_ms)
        limit = _stuck_limit(limit)
        order = _PG_STUCK_ORDER
        where, filters = _stuck_filters(_STUCK_WHERE.format(now="observed.now_ms"), scope, operation, "%s",
                                        order, _parse_stuck_cursor(cursor))
        query = self._resolve_query()
        rows = query(f"""WITH observed AS MATERIALIZED (SELECT COALESCE(%s::bigint, {_PG_NOW}) AS now_ms)
            SELECT {_STUCK_FIELDS} FROM {self._table}, observed
            WHERE {where} ORDER BY {order} LIMIT %s""", (now_ms, *filters, limit))
        return [_decode_stuck(row) for row in rows]

    def reconcile(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
                  action: ReconcileAction, revision: str = "", receipt: Any = _OMITTED, now_ms: int | None = None,
                  ttl_ms: int = DEFAULT_TTL_MS, spent_key_retention_ms: int | None = None) -> bool:
        _, retain = _validate_reconcile(action, revision, receipt, now_ms, ttl_ms, spent_key_retention_ms)
        where = (f"{self._key_where} AND input_hash = %s AND {_STUCK_WHERE.format(now='observed.now_ms')}"
                 f" AND ({_PG_REVISION}) = %s")
        observed = f"WITH observed AS MATERIALIZED (SELECT COALESCE(%s::bigint, {_PG_NOW}) AS now_ms)"
        key = (scope, operation, idempotency_key, input_hash, revision)
        query = self._resolve_query()
        if action == "release":
            return bool(query(f"""{observed} DELETE FROM {self._table} USING observed WHERE {where}
                RETURNING idempotency_key""", (now_ms, *key)))
        return bool(query(f"""{observed}
            UPDATE {self._table} SET status = 'succeeded', claim_token = NULL, receipt_json = %s::jsonb,
                completed_at_ms = observed.now_ms, expires_at_ms = observed.now_ms + %s::bigint,
                retain_until_ms = observed.now_ms + %s::bigint, lease_expires_at_ms = NULL
            FROM observed WHERE {where} AND observed.now_ms BETWEEN 0 AND {MAX_SAFE_INTEGER} - %s::bigint
            RETURNING idempotency_key""", (now_ms, _receipt_json(receipt, False), ttl_ms, retain, *key, retain)))


def build_redis_store_key(prefix: str, scope: str, operation: str, idempotency_key: str) -> str:
    return prefix + ":".join(quote(value, safe="") for value in (scope, operation, idempotency_key))


class RedisStore:
    """Atomic store using the redis-py eval(script, numkeys, key, *args) interface."""

    def __init__(self, client: Any, *, key_prefix: str = "mcp-writes:") -> None:
        self._client = client
        self._prefix = key_prefix

    def _eval(self, script: str, key: tuple[str, str, str], *args: str) -> Any:
        try:
            return self._client.eval(script, 1, build_redis_store_key(self._prefix, *key), *args)
        except Exception as exc:
            raise WriteSafetyError("store_error", "Redis write store operation failed.") from exc

    @staticmethod
    def _flag(value: Any) -> bool:
        if type(value) is not int or value not in (0, 1):
            raise WriteSafetyError("store_error", "Redis returned an invalid write status.")
        return value == 1

    def claim(self, *, scope: str, operation: str, idempotency_key: str, input_hash: str,
              claim_token: str, lease_ms: int, now_ms: int | None = None) -> ClaimResult:
        deadline(_now(now_ms), lease_ms, "lease_ms")
        raw = self._eval(REDIS_CLAIM_LUA, (scope, operation, idempotency_key), claim_token,
                         "" if now_ms is None else str(now_ms), str(lease_ms), input_hash)
        try:
            if isinstance(raw, (list, tuple)) and all(isinstance(field, (str, bytes)) for field in raw):
                fields = [field.decode("utf-8") if isinstance(field, bytes) else field for field in raw]
                if len(fields) == 2 and fields[0] == "claimed" and fields[1] in ("0", "1"):
                    return ClaimResult("claimed", took_over_expired_lease=fields[1] == "1")
                if len(fields) == 6 and fields[0] == "in_progress":
                    _, now, matched_hash, created, token, lease = fields
                    if _record_ms(lease) > _record_ms(created):
                        return _decode_claim(("in_progress", token, matched_hash, None, created, None, lease, None, None),
                                             _record_ms(now))
                if len(fields) == 9 and fields[0] == "existing":
                    _, now, matched_hash, created, completed, expires, retain, marker, receipt = fields
                    if (marker == "0" and receipt) or (marker == "1" and receipt == ""):
                        return _decode_claim(("succeeded", None, matched_hash, receipt if marker == "0" else None,
                                              created, completed, None, expires, retain), _record_ms(now))
        except UnicodeError as exc:
            raise WriteSafetyError("store_error", "Redis returned invalid UTF-8.") from exc
        raise WriteSafetyError("store_error", "Redis returned an invalid write record.")

    def complete(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                 receipt: Any, ttl_ms: int, now_ms: int | None = None,
                 spent_key_retention_ms: int | None = None,
                 replay_unavailable: bool = False) -> bool:
        retain = retention(ttl_ms, spent_key_retention_ms)
        deadline(_now(now_ms), retain, "spent_key_retention_ms")
        return self._flag(self._eval(REDIS_COMPLETE_LUA, (scope, operation, idempotency_key), claim_token,
                                    "" if now_ms is None else str(now_ms), str(ttl_ms), str(retain),
                                    "1" if replay_unavailable else "0", _receipt_json(receipt, replay_unavailable) or ""))

    def release(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str) -> bool:
        return self._flag(self._eval(REDIS_RELEASE_LUA, (scope, operation, idempotency_key), claim_token))

    def extend_lease(self, *, scope: str, operation: str, idempotency_key: str, claim_token: str,
                     lease_ms: int, now_ms: int | None = None) -> bool:
        deadline(_now(now_ms), lease_ms, "lease_ms")
        return self._flag(self._eval(REDIS_EXTEND_LEASE_LUA, (scope, operation, idempotency_key), claim_token,
                                    "" if now_ms is None else str(now_ms), str(lease_ms)))
