from __future__ import annotations

import hashlib
import json
import math
import re
from typing import Any

from .errors import WriteSafetyError

IDEMPOTENCY_KEY_PATTERN = re.compile(r"^[\x21-\x7E]{1,200}$")
DEFAULT_JSON_BYTES = 16 * 1024 * 1024
DEFAULT_JSON_NODES = 1_000_000
MAX_SAFE_INTEGER = 2**53 - 1
_OMITTED = object()


def validate_idempotency_key(value: Any) -> str:
    if not isinstance(value, str) or not IDEMPOTENCY_KEY_PATTERN.fullmatch(value):
        raise WriteSafetyError(
            "validation",
            "Writes require an idempotency_key of 1 to 200 printable ASCII characters with no spaces.",
            details={"field": "idempotency_key"},
        )
    return value


def _immutable(*args: Any, **kwargs: Any) -> Any:
    raise TypeError("Write input is immutable.")


class _FrozenList(list):
    __slots__ = ()
    __init__ = _immutable
    __setitem__ = __delitem__ = __iadd__ = __imul__ = _immutable
    append = clear = extend = insert = pop = remove = reverse = sort = _immutable


class _FrozenDict(dict):
    __slots__ = ()
    __init__ = _immutable
    __setitem__ = __delitem__ = __ior__ = _immutable
    clear = pop = popitem = setdefault = update = _immutable


def _valid_string(value: str) -> str:
    if any(0xD800 <= ord(char) <= 0xDFFF for char in value):
        raise WriteSafetyError("validation", "Write input contains an unpaired Unicode surrogate.")
    return value


class _Budget:
    def __init__(self, max_bytes: int, max_nodes: int):
        self.remaining = max_bytes
        self.nodes = max_nodes

    def charge(self, size: int) -> None:
        self.remaining -= size
        if self.remaining < 0 or self.nodes < 0:
            raise WriteSafetyError("validation", "JSON exceeds the byte or node limit.")

    def string(self, value: str) -> str:
        self.charge(len(value) + 2)
        _valid_string(value)
        self.charge(len(_serialize(value).encode("utf-8")) - len(value) - 2)
        return value


def _snapshot(value: Any, seen: set[int], budget: _Budget) -> Any:
    budget.nodes -= 1
    budget.charge(0)
    if value is None or type(value) is bool:
        budget.charge(5 if value is False else 4)
        return value
    if type(value) is str:
        return budget.string(value)
    if type(value) is int:
        if abs(value) <= MAX_SAFE_INTEGER:
            budget.charge(len(str(value)))
            return value
        try:
            value = float(value)
        except OverflowError as exc:
            raise WriteSafetyError("validation", "Write input must contain only finite JSON numbers.") from exc
    if type(value) is float:
        if not math.isfinite(value):
            raise WriteSafetyError(
                "validation",
                "Write input must contain only finite JSON numbers.",
            )
        budget.charge(len(_float_json(value)))
        return value
    obj_id = id(value)
    if obj_id in seen:
        raise WriteSafetyError("validation", "Write input contains a circular reference.")
    if len(seen) >= 128:
        raise WriteSafetyError("validation", "Write input is nested too deeply.")
    seen.add(obj_id)
    try:
        if type(value) in (list, _FrozenList, dict, _FrozenDict):
            budget.charge(2 + max(0, len(value) - 1))
        if type(value) in (list, _FrozenList):
            items = list.__new__(_FrozenList)
            list.__init__(items, (_snapshot(item, seen, budget) for item in value))
            return items
        if type(value) in (dict, _FrozenDict):
            out = {}
            for key, item in value.items():
                if type(key) is not str:
                    raise WriteSafetyError("validation", "Object keys must be strings.")
                budget.charge(1)
                budget.string(key)
                out[key] = _snapshot(item, seen, budget)
            result = dict.__new__(_FrozenDict)
            dict.__init__(result, out)
            return result
        raise WriteSafetyError("validation", "Write input must contain only plain JSON values.")
    finally:
        seen.remove(obj_id)


def snapshot_json(value: Any, max_bytes: int = DEFAULT_JSON_BYTES, max_nodes: int = DEFAULT_JSON_NODES) -> Any:
    return _snapshot(value, set(), _Budget(max_bytes, max_nodes))


def _float_json(value: float) -> str:
    if value == 0:
        return "0"
    sign = "-" if value < 0 else ""
    mantissa, _, exponent = repr(abs(value)).partition("e")
    integer, _, fraction = mantissa.partition(".")
    digits = integer + fraction
    leading_zeroes = len(digits) - len(digits.lstrip("0"))
    digits = digits.strip("0")
    point = len(integer) + int(exponent or "0") - leading_zeroes
    if 0 < point <= 21:
        return sign + digits[:point].ljust(point, "0") + ("." + digits[point:] if point < len(digits) else "")
    if -6 < point <= 0:
        return sign + "0." + "0" * -point + digits
    fraction = "." + digits[1:] if len(digits) > 1 else ""
    return f"{sign}{digits[0]}{fraction}e{point - 1:+d}"


def _serialize(value: Any) -> str:
    if type(value) is float:
        return _float_json(value)
    if isinstance(value, list):
        return "[" + ",".join(_serialize(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{" + ",".join(_serialize(key) + ":" + _serialize(value[key]) for key in sorted(value)) + "}"
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def canonical_json(value: Any) -> str:
    return _serialize(snapshot_json(value))


def snapshot_binding_context(value: Any, max_bytes: int = DEFAULT_JSON_BYTES, max_nodes: int = DEFAULT_JSON_NODES) -> Any:
    return _OMITTED if value is _OMITTED else snapshot_json(value, max_bytes, max_nodes)


def canonical_binding_json(operation: str, scope: str, input_value: Any, *, binding_context: Any = _OMITTED) -> str:
    return _serialize_binding(operation, scope, snapshot_json(input_value), snapshot_binding_context(binding_context))


def canonical_hash(operation: str, scope: str, input_value: Any, *, binding_context: Any = _OMITTED) -> str:
    payload = canonical_binding_json(operation, scope, input_value, binding_context=binding_context)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def hash_snapshot(operation: str, scope: str, input_value: Any, binding_context: Any) -> str:
    payload = _serialize_binding(operation, scope, input_value, binding_context)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _serialize_binding(operation: str, scope: str, input_value: Any, binding_context: Any) -> str:
    envelope = {
        "version": 1,
        "operation": _valid_string(operation),
        "scope": _valid_string(scope),
        "input": input_value,
    }
    if binding_context is not _OMITTED:
        envelope["bindingContext"] = binding_context
    return _serialize(envelope)
