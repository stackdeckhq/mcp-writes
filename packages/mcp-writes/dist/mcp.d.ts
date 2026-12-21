import type { McpServer, ToolCallback } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { AnySchema, ShapeOutput, ZodRawShapeCompat } from "@modelcontextprotocol/sdk/server/zod-compat.js";
import type * as Zod3 from "zod/v3";
import type * as Zod4 from "zod/v4";
import type { ApprovalHook, DefaultWriteReceipt, HandlerWriteContext, ReceiptHooks, WriteContext, WriteGuard, WriteOutcome } from "./types.ts";
export interface McpToolResult {
    [key: string]: unknown;
    content: Array<{
        type: "text";
        text: string;
    }>;
    structuredContent?: Record<string, unknown>;
    isError?: boolean;
}
export interface McpToolAnnotations {
    readOnlyHint?: boolean;
    destructiveHint?: boolean;
    idempotentHint?: boolean;
    openWorldHint?: boolean;
}
type Shape = ZodRawShapeCompat;
type ObjectSchema = AnySchema & {
    readonly shape: Shape;
};
type ToolSchema = Shape | ObjectSchema;
export type McpToolExtra = Parameters<ToolCallback<Shape>>[1];
export type McpServerLike = Pick<McpServer, "registerTool">;
export interface McpToolRegistrationConfig {
    title?: string;
    description?: string;
    inputSchema?: ToolSchema;
    annotations?: McpToolAnnotations;
}
export type McpToolCallback<Args = Record<string, unknown>, Extra = unknown> = (args: Args, extra: Extra) => Promise<McpToolResult>;
export interface McpWriteEnvelope {
    idempotency_key?: string | undefined;
    dry_run?: boolean | undefined;
    intent?: string | undefined;
}
export type McpWriteArgs<I> = McpWriteEnvelope & {
    input?: I | undefined;
} & Record<string, unknown>;
export type SafeMcpWriteToolOptions<I, R, P = unknown, Receipt = DefaultWriteReceipt<R>, Extra = unknown> = ReceiptHooks<I, R, Receipt> & {
    name: string;
    operation?: string;
    scope?: string;
    allowDefaultScope?: boolean;
    resolveBindingContext?: (input: I, extra: Extra) => unknown;
    onReplay?: (result: R, input: I, ctx: WriteContext, extra: Extra) => Promise<void> | void;
    title?: string | undefined;
    description?: string | undefined;
    annotations?: McpToolAnnotations | undefined;
    leaseMs?: number | undefined;
    ttlMs?: number | undefined;
    spentKeyRetentionMs?: number | undefined;
    resolveScope?: ((args: Record<string, unknown>, extra: Extra) => Promise<string | null | undefined> | string | null | undefined) | undefined;
    /**
     * Reuse an upstream trace ID (for example a request header) as the correlation ID.
     * Return undefined to fall back to a generated `corr_` ID. Values must be non-empty and at most 200 UTF-8 bytes.
     */
    resolveCorrelationId?: ((args: Record<string, unknown>, extra: Extra) => Promise<string | undefined> | string | undefined) | undefined;
    parseInput?: ((args: Record<string, unknown>) => I) | undefined;
    preview?: ((input: I, ctx: WriteContext) => Promise<P> | P) | undefined;
    authorize?: ((input: I, ctx: WriteContext, extra: Extra) => Promise<boolean> | boolean) | undefined;
    approval?: ApprovalHook | undefined;
    handler: (input: I, ctx: HandlerWriteContext, extra: Extra) => Promise<R> | R;
    onError?: ((error: unknown, context: {
        correlationId: string;
        operation: string;
    }) => void | Promise<void>) | undefined;
};
export declare const MCP_WRITE_ENVELOPE_PROPERTIES: {
    readonly idempotency_key: {
        readonly type: "string";
        readonly description: "Required for writes unless dry_run is true. Reuse the same key when retrying a timed-out call.";
    };
    readonly dry_run: {
        readonly type: "boolean";
        readonly description: "When true, preview the write without mutating state.";
    };
    readonly intent: {
        readonly type: "string";
        readonly description: "Optional one-sentence reason for this write.";
    };
};
type ZodFactory = Pick<typeof Zod3, "string" | "boolean"> | Pick<typeof Zod4, "string" | "boolean">;
type Envelope<S, B> = {
    idempotency_key: S;
    dry_run: B;
    intent: S;
};
type EnvelopeFor<Z extends ZodFactory> = Z extends Pick<typeof Zod4, "string" | "boolean"> ? Envelope<Zod4.ZodOptional<Zod4.ZodString>, Zod4.ZodOptional<Zod4.ZodBoolean>> : Envelope<Zod3.ZodOptional<Zod3.ZodString>, Zod3.ZodOptional<Zod3.ZodBoolean>>;
export declare function writeEnvelope<Z extends ZodFactory>(z: Z): EnvelopeFor<Z>;
export declare function withWriteEnvelope<Z extends ZodFactory, A extends Record<string, unknown>>(z: Z, shape: A): Omit<A, keyof McpWriteEnvelope> & EnvelopeFor<Z>;
export declare function formatMcpWriteError(err: unknown, correlationId?: string): McpToolResult;
export declare function formatMcpWriteOutcome<R, P, Receipt>(outcome: WriteOutcome<R, P, Receipt>): McpToolResult;
export declare function wrapMcpWriteTool<I, R, P = unknown, Receipt = DefaultWriteReceipt<R>, Extra = unknown>(guard: WriteGuard, options: SafeMcpWriteToolOptions<I, R, P, Receipt, Extra>): McpToolCallback<Record<string, unknown>, Extra>;
type SchemaPayload<S extends ToolSchema> = Omit<ShapeOutput<S extends {
    readonly shape: infer A extends Shape;
} ? A : S extends Shape ? S : never>, keyof McpWriteEnvelope>;
export declare function registerSafeWriteTool<I, R, P = unknown, Receipt = DefaultWriteReceipt<R>>(server: McpServerLike, guard: WriteGuard, options: SafeMcpWriteToolOptions<I, R, P, Receipt, McpToolExtra> & {
    inputSchema: ToolSchema;
    parseInput: (args: Record<string, unknown>) => I;
}): void;
export declare function registerSafeWriteTool<S extends ToolSchema, R, P = unknown, Receipt = DefaultWriteReceipt<R>>(server: McpServerLike, guard: WriteGuard, options: SafeMcpWriteToolOptions<NoInfer<SchemaPayload<S>>, R, P, Receipt, McpToolExtra> & {
    inputSchema: S;
    parseInput?: undefined;
}): void;
export {};
