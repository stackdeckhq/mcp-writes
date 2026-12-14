/** Typed error codes defined by StackDeck MCP Writes SPEC.md section 6. */
export declare const WRITE_SAFETY_ERROR_CODES: readonly ["validation", "forbidden", "conflict", "in_progress", "expired", "replay_unavailable", "outcome_unknown", "approval_required", "store_error"];
export type WriteSafetyErrorCode = (typeof WRITE_SAFETY_ERROR_CODES)[number];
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
declare const safetyBrand: unique symbol;
declare const preEffectBrand: unique symbol;
export declare class WriteSafetyError extends Error {
    readonly [safetyBrand] = true;
    readonly storeError?: unknown;
    correlationId?: string;
    readonly code: WriteSafetyErrorCode;
    readonly status: number;
    readonly httpStatus: number;
    readonly retryable: boolean;
    readonly details: Record<string, unknown> | undefined;
    constructor(code: WriteSafetyErrorCode, message: string, options?: WriteSafetyErrorOptions);
    toPayload(): WriteSafetyErrorPayload<WriteSafetyErrorCode>;
}
export declare function isWriteSafetyError(value: unknown): value is WriteSafetyError;
/** The handler failed before attempting any external side effect. */
export declare class PreEffectError extends WriteSafetyError {
    readonly [preEffectBrand] = true;
    constructor(message: string, options?: WriteSafetyErrorOptions & {
        code?: WriteSafetyErrorCode;
    });
}
export declare function isPreEffectError(value: unknown): value is PreEffectError;
export {};
