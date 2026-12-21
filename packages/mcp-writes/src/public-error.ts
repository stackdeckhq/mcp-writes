import type { WriteSafetyError, WriteSafetyErrorCode, WriteSafetyErrorPayload } from "./errors.ts";
import { CONFLICT_MESSAGE, EXPIRED_RECEIPT_MESSAGE, OUTCOME_UNKNOWN_MESSAGE } from "./guard.ts";

/** Stable caller-facing messages. Server-side messages and causes never reach callers. */
const PUBLIC_MESSAGES: Record<WriteSafetyErrorCode, string> = {
  validation: "The write arguments are invalid.",
  forbidden: "This caller is not authorized to perform the write.",
  conflict: CONFLICT_MESSAGE,
  in_progress: "A write with this idempotency_key is in progress.",
  expired: EXPIRED_RECEIPT_MESSAGE,
  replay_unavailable: "The write may have run and its receipt is unavailable. Reconcile without writing again.",
  outcome_unknown: OUTCOME_UNKNOWN_MESSAGE,
  approval_required: "This write requires human approval before execution.",
  store_error: "The write store is unavailable. Retry with the same key and input when it recovers.",
};

const PUBLIC_DETAILS = new Set(["approval_id", "idempotency_key", "input_hash", "operation", "retry_after_ms", "field", "reason", "preview"]);

/** The safe public view of a typed error, shared by the MCP and HTTP adapters. */
export function publicWriteSafetyError(err: WriteSafetyError): WriteSafetyErrorPayload<WriteSafetyErrorCode>["error"] {
  const details = err.details
    ? Object.fromEntries(Object.entries(err.details).filter(([key]) => PUBLIC_DETAILS.has(key)))
    : {};
  return {
    code: err.code, message: PUBLIC_MESSAGES[err.code], status: err.status, retryable: err.retryable,
    ...(Object.keys(details).length > 0 ? { details } : {}),
  };
}
