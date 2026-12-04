from __future__ import annotations

import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from stackdeck_mcp_writes import PostgresStore, RedisStore, WriteGuard, WriteSafetyError


def replay(store, values):
    guard = WriteGuard(store=store)
    binding_context = {"claims": [None, "refunds"], "tenant": {"id": 17, "region": "eu"}}
    key = dict(operation="refund!", scope="tenant:é 😀", binding_context=binding_context)
    written_hashes = []

    def unexpected(*_args):
        raise AssertionError("Python attempted to execute a TypeScript write")

    for index, value in enumerate(values):
        data = {"name": "返金", "index": index}
        replayed = guard.execute(**key, idempotency_key=f"refund!{index}", input_value=data, handler=unexpected,
                                 project_receipt=unexpected, resolve_receipt=lambda receipt, *_: receipt)
        assert replayed.replay and replayed.receipt == value and type(replayed.receipt) is type(value)
        written = guard.execute(**key, idempotency_key=f"python!{index}", input_value=data,
                                handler=lambda *_: value, project_receipt=lambda result, *_: result,
                                resolve_receipt=lambda receipt, *_: receipt)
        assert not written.replay and written.input_hash == replayed.input_hash
        written_hashes.append(written.input_hash)

    try:
        guard.execute(**key, idempotency_key="marker!",
                      input_value={"name": "返金", "index": -1}, handler=unexpected)
    except WriteSafetyError as error:
        assert error.code == "replay_unavailable"
    else:
        raise AssertionError("Terminal replay marker was ignored")
    print(json.dumps(dict(replayed=len(values), terminalMarker=True, writtenHashes=written_hashes)))


def main():
    backend, namespace, raw_values = sys.argv[1:]
    values = json.loads(raw_values)
    if backend == "postgres":
        import psycopg
        with psycopg.connect(os.environ["MCP_WRITES_POSTGRES_URL"], autocommit=True) as conn:
            def query(sql, values):
                cursor = conn.execute(sql, values or None)
                return cursor.fetchall() if cursor.description is not None else []
            replay(PostgresStore(query, table_name=namespace), values)
    elif backend == "redis":
        import redis
        with redis.Redis.from_url(os.environ["MCP_WRITES_REDIS_URL"]) as client:
            replay(RedisStore(client, key_prefix=namespace), values)
    else:
        raise ValueError(f"Unknown backend: {backend}")


if __name__ == "__main__":
    main()
