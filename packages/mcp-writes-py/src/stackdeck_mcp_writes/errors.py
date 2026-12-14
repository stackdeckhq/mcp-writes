from __future__ import annotations

import json
from typing import Any

WRITE_SAFETY_ERROR_CODES = (
    "validation",
    "forbidden",
    "conflict",
    "in_progress",
    "expired",
    "replay_unavailable",
    "outcome_unknown",
    "approval_required",
    "store_error",
)

HTTP_STATUS_BY_CODE: dict[str, int] = {
    "validation": 400,
    "forbidden": 403,
    "conflict": 409,
    "in_progress": 409,
    "expired": 409,
    "replay_unavailable": 409,
    "outcome_unknown": 500,
    "approval_required": 428,
    "store_error": 503,
}

DEFAULT_RETRYABLE_BY_CODE: dict[str, bool] = {
    "validation": False,
    "forbidden": False,
    "conflict": False,
    "in_progress": True,
    "expired": False,
    "replay_unavailable": False,
    "outcome_unknown": False,
    "approval_required": False,
    "store_error": True,
}


class WriteSafetyError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        retryable: bool | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        if code not in HTTP_STATUS_BY_CODE:
            raise ValueError(f"Unknown WriteSafetyError code: {code}")
        self.correlation_id: str | None = None
        self.store_error: WriteSafetyError | None = None
        self.code = code
        self.message = message
        self.status = HTTP_STATUS_BY_CODE[code]
        self.http_status = self.status
        self.retryable = DEFAULT_RETRYABLE_BY_CODE[code] if retryable is None else retryable
        self.details = details

    def to_payload(self) -> dict[str, Any]:
        error: dict[str, Any] = {
            "code": self.code,
            "message": self.message,
            "status": self.status,
            "retryable": self.retryable,
        }
        if self.details is not None:
            error["details"] = self.details
        return {"ok": False, "error": error}


class PreEffectError(WriteSafetyError):
    """The handler failed before attempting any external side effect."""

    def __init__(self, message: str, *, code: str = "validation") -> None:
        super().__init__(code, message)


class WriteToolError(Exception):
    """Sanitized MCP tool error when no FastMCP exception class is installed."""

    def __init__(self, payload: dict[str, Any]) -> None:
        super().__init__(json.dumps(payload))
        self.payload = payload
