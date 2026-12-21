import { isWriteSafetyError, WriteSafetyError } from "./errors.ts";
import type { WriteSafetyErrorPayload } from "./errors.ts";
import { defaultGenerateId } from "./guard.ts";
import { publicWriteSafetyError } from "./public-error.ts";
import type { DefaultWriteReceipt, ExecuteWriteOptions, ReceiptHooks, WriteGuard, WriteOutcome } from "./types.ts";

export type HttpHeaders = Headers | Request | Record<string, string | string[] | undefined>;

export function extractIdempotencyKey(headers: HttpHeaders, headerName = "idempotency-key"): string | undefined {
  const source = headers instanceof Request ? headers.headers : headers;
  const values = source instanceof Headers
    ? [source.get(headerName)]
    : Object.entries(source)
        .filter(([name]) => name.toLowerCase() === headerName.toLowerCase())
        .flatMap(([, value]) => value);
  // Fetch Headers and Node join repeated fields with ", ". Keys never contain whitespace,
  // so only a comma followed by whitespace separates values and a bare comma stays in the key.
  // Trim each field first, as Fetch Headers does, so raw records and Headers resolve the same key.
  const keys = new Set(
    values.flatMap(value => value?.trim().split(/,[ \t]+/) ?? []).map(key => key.trim()).filter(Boolean),
  );
  if (keys.size > 1) {
    throw new WriteSafetyError("validation", "Provide a single idempotency key.", {
      details: { field: "idempotency_key" },
    });
  }
  return keys.values().next().value;
}

export interface HttpWriteError {
  status: number;
  headers: Record<string, string>;
  body: WriteSafetyErrorPayload;
  outcome?: never;
}

function validCorrelationId(value: unknown): value is string {
  return typeof value === "string" && /^[!-~]{1,200}$/.test(value);
}

export function writeSafetyErrorToHttp(error: unknown, correlationId?: string): HttpWriteError {
  const typed = isWriteSafetyError(error);
  const body: WriteSafetyErrorPayload = typed ? { ok: false, error: publicWriteSafetyError(error) } : {
    ok: false,
    error: { code: "handler_error", status: 500, retryable: false, message: "Write execution failed." },
  };
  const headers: Record<string, string> = {};
  const id = correlationId ?? (typed ? error.correlationId : undefined);
  if (validCorrelationId(id)) headers["X-Correlation-Id"] = id;
  const delay = body.error.details?.retry_after_ms;
  if (body.error.code === "in_progress" && typeof delay === "number" && Number.isFinite(delay) && delay >= 0) {
    headers["Retry-After"] = String(Math.ceil(delay / 1000));
  }
  return { status: body.error.status, headers, body };
}

export function writeSafetyErrorResponse(error: unknown, correlationId?: string): Response {
  const { status, headers, body } = writeSafetyErrorToHttp(error, correlationId);
  return Response.json(body, { status, headers });
}

export type HttpWriteOptions<I, R, P = never, Receipt = DefaultWriteReceipt<R>> =
  Omit<ExecuteWriteOptions<I, R, P, Receipt>, "idempotencyKey" | keyof ReceiptHooks<I, R, Receipt>>
  & ReceiptHooks<I, R, Receipt>
  & ({ headers: HttpHeaders; request?: never } | { request: Request; headers?: never })
  & {
    headerName?: string;
    onError?: (error: unknown, context: { correlationId: string; operation: string }) => void | Promise<void>;
  };

export type HttpWriteResult<R, P, Receipt> = HttpWriteError | {
  status: 200;
  headers: Record<string, string>;
  body: R | P;
  outcome: WriteOutcome<R, P, Receipt>;
};

export async function executeHttpWrite<I, R, P = never, Receipt = DefaultWriteReceipt<R>>(
  guard: WriteGuard, options: HttpWriteOptions<I, R, P, Receipt>,
): Promise<HttpWriteResult<R, P, Receipt>> {
  const supplied = options.correlationId;
  const correlationId = validCorrelationId(supplied) ? supplied : defaultGenerateId("corr");
  try {
    if (supplied !== undefined && supplied !== correlationId) {
      throw new WriteSafetyError("validation", "Use 1 to 200 visible ASCII characters for correlationId.");
    }
    const idempotencyKey = extractIdempotencyKey(options.headers ?? options.request, options.headerName);
    const outcome = await guard.execute<I, R, P, Receipt>({ ...options, idempotencyKey, correlationId });
    const headers: Record<string, string> = { "X-Correlation-Id": correlationId };
    if (outcome.replay) headers["Idempotency-Replayed"] = "true";
    return { status: 200, headers, body: outcome.dryRun ? outcome.preview : outcome.result, outcome };
  } catch (error) {
    if (isWriteSafetyError(error)) error.correlationId = correlationId;
    try {
      await options.onError?.(error, { correlationId, operation: options.operation });
    } catch {
      // Diagnostics must not change the response.
    }
    return writeSafetyErrorToHttp(error, correlationId);
  }
}
