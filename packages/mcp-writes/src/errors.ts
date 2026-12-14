/** Typed error codes defined by StackDeck MCP Writes SPEC.md section 6. */
export const WRITE_SAFETY_ERROR_CODES = [
  "validation",
  "forbidden",
  "conflict",
  "in_progress",
  "expired",
  "replay_unavailable",
  "outcome_unknown",
  "approval_required",
  "store_error",
] as const;

export type WriteSafetyErrorCode = (typeof WRITE_SAFETY_ERROR_CODES)[number];

const HTTP_STATUS_BY_CODE: Record<WriteSafetyErrorCode, number> = {
  validation: 400,
  forbidden: 403,
  conflict: 409,
  in_progress: 409,
  expired: 409,
  replay_unavailable: 409,
  outcome_unknown: 500,
  approval_required: 428,
  store_error: 503,
};

const DEFAULT_RETRYABLE_BY_CODE: Record<WriteSafetyErrorCode, boolean> = {
  validation: false,
  forbidden: false,
  conflict: false,
  in_progress: true,
  expired: false,
  replay_unavailable: false,
  outcome_unknown: false,
  approval_required: false,
  store_error: true,
};

export interface WriteSafetyErrorOptions {
  details?: Record<string, unknown> | undefined;
  retryable?: boolean | undefined;
  cause?: unknown;
}

export interface WriteSafetyErrorPayload<Code extends WriteSafetyErrorCode | "handler_error" = WriteSafetyErrorCode | "handler_error"> {
  ok: false;
  error: {
    code: Code;
    message: string;
    status: number;
    retryable: boolean;
    details?: Record<string, unknown>;
  };
}

const safetyBrand = Symbol.for("@stackdeck/mcp-writes/WriteSafetyError");
const preEffectBrand = Symbol.for("@stackdeck/mcp-writes/PreEffectError");

export class WriteSafetyError extends Error {
  readonly [safetyBrand] = true;
  declare readonly storeError?: unknown;
  correlationId?: string;
  readonly code: WriteSafetyErrorCode;
  readonly status: number;
  readonly httpStatus: number;
  readonly retryable: boolean;
  readonly details: Record<string, unknown> | undefined;

  constructor(
    code: WriteSafetyErrorCode,
    message: string,
    options: WriteSafetyErrorOptions = {},
  ) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = "WriteSafetyError";
    this.code = code;
    this.status = HTTP_STATUS_BY_CODE[code];
    this.httpStatus = this.status;
    this.retryable = options.retryable ?? DEFAULT_RETRYABLE_BY_CODE[code];
    this.details = options.details;
  }

  toPayload(): WriteSafetyErrorPayload<WriteSafetyErrorCode> {
    return {
      ok: false,
      error: {
        code: this.code,
        message: this.message,
        status: this.status,
        retryable: this.retryable,
        ...(this.details !== undefined ? { details: this.details } : {}),
      },
    };
  }
}

export function isWriteSafetyError(value: unknown): value is WriteSafetyError {
  return typeof value === "object" && value !== null && safetyBrand in value && value[safetyBrand] === true;
}

/** The handler failed before attempting any external side effect. */
export class PreEffectError extends WriteSafetyError {
  readonly [preEffectBrand] = true;
  constructor(message: string, options?: WriteSafetyErrorOptions & { code?: WriteSafetyErrorCode }) {
    super(options?.code ?? "validation", message, options);
    this.name = "PreEffectError";
  }
}

export function isPreEffectError(value: unknown): value is PreEffectError {
  return isWriteSafetyError(value) && preEffectBrand in value && value[preEffectBrand] === true;
}
