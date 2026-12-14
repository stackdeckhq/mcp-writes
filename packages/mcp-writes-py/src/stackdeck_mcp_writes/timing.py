from __future__ import annotations

import time

from .canonical import MAX_SAFE_INTEGER
from .errors import WriteSafetyError

DEFAULT_SPENT_KEY_RETENTION_MS = 604_800_000
DEFAULT_TTL_MS = 86_400_000


def current_ms() -> int:
    return time.time_ns() // 1_000_000


def timestamp(value: int, field: str = "now_ms") -> int:
    if type(value) is not int or not 0 <= value <= MAX_SAFE_INTEGER:
        raise WriteSafetyError("validation", f"{field} must be a non-negative safe integer.")
    return value


def duration(value: int, field: str) -> int:
    if type(value) is not int or not 0 < value <= MAX_SAFE_INTEGER:
        raise WriteSafetyError("validation", f"{field} must be a positive safe integer.")
    return value


def deadline(now_ms: int, value: int, field: str) -> int:
    return timestamp(timestamp(now_ms) + duration(value, field), field)


def retention(ttl_ms: int, spent_key_retention_ms: int | None = None, default: int = DEFAULT_SPENT_KEY_RETENTION_MS) -> int:
    duration(ttl_ms, "ttl_ms")
    if spent_key_retention_ms is None:
        return max(ttl_ms, default)
    if duration(spent_key_retention_ms, "spent_key_retention_ms") < ttl_ms:
        raise WriteSafetyError("validation", "spent_key_retention_ms must be greater than or equal to ttl_ms.")
    return spent_key_retention_ms
