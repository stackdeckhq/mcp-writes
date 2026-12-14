import type { WriteSafetyErrorPayload } from "./errors.ts";
import type { DefaultWriteReceipt, ExecuteWriteOptions, ReceiptHooks, WriteGuard, WriteOutcome } from "./types.ts";
export type HttpHeaders = Headers | Request | Record<string, string | string[] | undefined>;
export declare function extractIdempotencyKey(headers: HttpHeaders, headerName?: string): string | undefined;
export interface HttpWriteError {
    status: number;
    headers: Record<string, string>;
    body: WriteSafetyErrorPayload;
    outcome?: never;
}
export declare function writeSafetyErrorToHttp(error: unknown, correlationId?: string): HttpWriteError;
export declare function writeSafetyErrorResponse(error: unknown, correlationId?: string): Response;
export type HttpWriteOptions<I, R, P = never, Receipt = DefaultWriteReceipt<R>> = Omit<ExecuteWriteOptions<I, R, P, Receipt>, "idempotencyKey" | keyof ReceiptHooks<I, R, Receipt>> & ReceiptHooks<I, R, Receipt> & ({
    headers: HttpHeaders;
    request?: never;
} | {
    request: Request;
    headers?: never;
}) & {
    headerName?: string;
    onError?: (error: unknown, context: {
        correlationId: string;
        operation: string;
    }) => void | Promise<void>;
};
export type HttpWriteResult<R, P, Receipt> = HttpWriteError | {
    status: 200;
    headers: Record<string, string>;
    body: R | P;
    outcome: WriteOutcome<R, P, Receipt>;
};
export declare function executeHttpWrite<I, R, P = never, Receipt = DefaultWriteReceipt<R>>(guard: WriteGuard, options: HttpWriteOptions<I, R, P, Receipt>): Promise<HttpWriteResult<R, P, Receipt>>;
