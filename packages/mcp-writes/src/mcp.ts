import type { McpServer, ToolCallback } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { AnySchema, ShapeOutput, ZodRawShapeCompat } from "@modelcontextprotocol/sdk/server/zod-compat.js";
import type * as Zod3 from "zod/v3";
import type * as Zod4 from "zod/v4";
import { snapshotJson } from "./canonical.ts";
import { WriteSafetyError, isWriteSafetyError } from "./errors.ts";
import type { WriteSafetyErrorCode } from "./errors.ts";
import { assertReceiptHooks } from "./guard.ts";
import type {
  ApprovalHook, DefaultWriteReceipt, HandlerWriteContext, ReceiptHooks, WriteContext, WriteGuard, WriteOutcome,
} from "./types.ts";

export interface McpToolResult {
  [key: string]: unknown;
  content: Array<{ type: "text"; text: string }>;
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
type ObjectSchema = AnySchema & { readonly shape: Shape };
type ToolSchema = Shape | ObjectSchema;
export type McpToolExtra = Parameters<ToolCallback<Shape>>[1];
export type McpServerLike = Pick<McpServer, "registerTool">;

export interface McpToolRegistrationConfig {
  title?: string;
  description?: string;
  inputSchema?: ToolSchema;
  annotations?: McpToolAnnotations;
}

export type McpToolCallback<Args = Record<string, unknown>, Extra = unknown> = (
  args: Args,
  extra: Extra,
) => Promise<McpToolResult>;

export interface McpWriteEnvelope {
  idempotency_key?: string | undefined;
  dry_run?: boolean | undefined;
  intent?: string | undefined;
}

export type McpWriteArgs<I> = McpWriteEnvelope & { input?: I | undefined } & Record<string, unknown>;

export type SafeMcpWriteToolOptions<I, R, P = unknown, Receipt = DefaultWriteReceipt<R>, Extra = unknown> =
  ReceiptHooks<I, R, Receipt> & {
    name: string;
    title?: string | undefined;
    description?: string | undefined;
    annotations?: McpToolAnnotations | undefined;
    leaseMs?: number | undefined;
    ttlMs?: number | undefined;
    spentKeyRetentionMs?: number | undefined;
    resolveScope?: ((args: Record<string, unknown>, extra: Extra) => Promise<string | null | undefined> | string | null | undefined) | undefined;
    parseInput?: ((args: Record<string, unknown>) => I) | undefined;
    preview?: ((input: I, ctx: WriteContext) => Promise<P> | P) | undefined;
    authorize?: ((input: I, ctx: WriteContext, extra: Extra) => Promise<boolean> | boolean) | undefined;
    approval?: ApprovalHook | undefined;
    handler: (input: I, ctx: HandlerWriteContext, extra: Extra) => Promise<R> | R;
    onError?: ((error: unknown, context: { correlationId: string; operation: string }) => void | Promise<void>) | undefined;
  };

export const MCP_WRITE_ENVELOPE_PROPERTIES = {
  idempotency_key: {
    type: "string",
    description: "Required for writes unless dry_run is true. Reuse the same key when retrying a timed-out call.",
  },
  dry_run: {
    type: "boolean",
    description: "When true, preview the write without mutating state.",
  },
  intent: {
    type: "string",
    description: "Optional one-sentence reason for this write.",
  },
} as const;

type ZodFactory = Pick<typeof Zod3, "string" | "boolean"> | Pick<typeof Zod4, "string" | "boolean">;
type Envelope<S, B> = { idempotency_key: S; dry_run: B; intent: S };
type EnvelopeFor<Z extends ZodFactory> = Z extends Pick<typeof Zod4, "string" | "boolean">
  ? Envelope<Zod4.ZodOptional<Zod4.ZodString>, Zod4.ZodOptional<Zod4.ZodBoolean>>
  : Envelope<Zod3.ZodOptional<Zod3.ZodString>, Zod3.ZodOptional<Zod3.ZodBoolean>>;

export function writeEnvelope<Z extends ZodFactory>(z: Z): EnvelopeFor<Z> {
  return {
    idempotency_key: z.string().optional().describe(MCP_WRITE_ENVELOPE_PROPERTIES.idempotency_key.description),
    dry_run: z.boolean().optional().describe(MCP_WRITE_ENVELOPE_PROPERTIES.dry_run.description),
    intent: z.string().optional().describe(MCP_WRITE_ENVELOPE_PROPERTIES.intent.description),
  } as EnvelopeFor<Z>;
}

export function withWriteEnvelope<Z extends ZodFactory, A extends Record<string, unknown>>(
  z: Z, shape: A,
): Omit<A, keyof McpWriteEnvelope> & EnvelopeFor<Z> {
  return { ...shape, ...writeEnvelope(z) };
}

function stripEnvelopeFields(args: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(args).filter(([key]) => !Object.hasOwn(MCP_WRITE_ENVELOPE_PROPERTIES, key)));
}

const PUBLIC_MESSAGES: Record<WriteSafetyErrorCode, string> = {
  validation: "The write arguments are invalid.",
  forbidden: "This caller is not authorized to perform the write.",
  conflict: "This idempotency_key was already used with different input.",
  in_progress: "A write with this idempotency_key is in progress.",
  expired: "The receipt expired. Verify current state before using a new key.",
  replay_unavailable: "The write may have run and its receipt is unavailable. Reconcile without writing again.",
  outcome_unknown: "The write may have executed. Reconcile its outcome before retrying.",
  approval_required: "This write requires human approval before execution.",
  store_error: "The write store is unavailable. Retry with the same key and input when it recovers.",
};
const PUBLIC_DETAILS = new Set(["approval_id", "idempotency_key", "input_hash", "operation", "retry_after_ms", "field", "reason", "preview"]);

export function formatMcpWriteError(err: unknown, correlationId = globalThis.crypto.randomUUID()): McpToolResult {
  const typed = isWriteSafetyError(err);
  const details = typed && err.details
    ? Object.fromEntries(Object.entries(err.details).filter(([key]) => PUBLIC_DETAILS.has(key)))
    : {};
  const error = typed
    ? {
        code: err.code, message: PUBLIC_MESSAGES[err.code], status: err.status, retryable: err.retryable,
        ...(Object.keys(details).length > 0 ? { details } : {}),
      }
    : { code: "handler_error", message: "Write execution failed.", retryable: false };
  const body = { ok: false, error: { ...error, correlation_id: correlationId } };
  return { isError: true, content: [{ type: "text", text: JSON.stringify(body) }], structuredContent: body };
}

export function formatMcpWriteOutcome<R, P, Receipt>(outcome: WriteOutcome<R, P, Receipt>): McpToolResult {
  const body = {
    ok: true, dry_run: outcome.dryRun, replay: outcome.replay,
    ...(outcome.dryRun ? { preview: outcome.preview } : { result: outcome.result }),
    correlation_id: outcome.correlationId, input_hash: outcome.inputHash,
  };
  return { content: [{ type: "text", text: JSON.stringify(body) }], structuredContent: body };
}

export function wrapMcpWriteTool<I, R, P = unknown, Receipt = DefaultWriteReceipt<R>, Extra = unknown>(
  guard: WriteGuard, options: SafeMcpWriteToolOptions<I, R, P, Receipt, Extra>,
): McpToolCallback<Record<string, unknown>, Extra> {
  const { name, resolveScope, parseInput, authorize, handler, onError, projectReceipt, resolveReceipt } = options;
  assertReceiptHooks(projectReceipt, resolveReceipt);
  const receiptHooks: ReceiptHooks<I, R, Receipt> = projectReceipt === undefined ? {} : { projectReceipt, resolveReceipt };
  return async (args, extra) => {
    try {
      const rawDryRun = args["dry_run"];
      if (rawDryRun !== undefined && typeof rawDryRun !== "boolean") {
        throw new WriteSafetyError("validation", "dry_run must be a boolean.", { details: { field: "dry_run" } });
      }
      const rawKey = args["idempotency_key"];
      if (rawKey !== undefined && typeof rawKey !== "string") {
        throw new WriteSafetyError("validation", "idempotency_key must be a string.", { details: { field: "idempotency_key" } });
      }
      const rawIntent = args["intent"];
      if (rawIntent !== undefined && typeof rawIntent !== "string") {
        throw new WriteSafetyError("validation", "intent must be a string.", { details: { field: "intent" } });
      }
      const input = snapshotJson(parseInput ? parseInput(args) : stripEnvelopeFields(args) as I);
      let scope: string | undefined;
      if (resolveScope) {
        const resolved = await resolveScope(args, extra);
        if (typeof resolved !== "string" || resolved.trim() === "") {
          throw new WriteSafetyError("validation", "The scope resolver must return a non-empty scope.", { details: { field: "scope" } });
        }
        scope = resolved;
      }
      return formatMcpWriteOutcome(await guard.execute<I, R, P, Receipt>({
        ...receiptHooks, operation: name, scope, idempotencyKey: rawKey, dryRun: rawDryRun, intent: rawIntent, input,
        leaseMs: options.leaseMs, ttlMs: options.ttlMs, spentKeyRetentionMs: options.spentKeyRetentionMs,
        preview: options.preview, approval: options.approval,
        authorize: authorize && ((data, ctx) => authorize(data, ctx, extra)),
        handler: (data, ctx) => handler(data, ctx, extra),
      }));
    } catch (error) {
      const correlationId = globalThis.crypto.randomUUID();
      try {
        await onError?.(error, { correlationId, operation: name });
      } catch {
        // A diagnostics hook cannot replace the public response.
      }
      return formatMcpWriteError(error, correlationId);
    }
  };
}

type SchemaPayload<S extends ToolSchema> = Omit<ShapeOutput<S extends { readonly shape: infer A extends Shape }
  ? A : S extends Shape ? S : never>, keyof McpWriteEnvelope>;

function hasWriteEnvelope(schema: unknown): boolean {
  if (typeof schema !== "object" || schema === null) return false;
  const shape = "safeParse" in schema && typeof schema.safeParse === "function" && "shape" in schema
    ? schema.shape : schema;
  if (typeof shape !== "object" || shape === null) return false;
  return Object.keys(MCP_WRITE_ENVELOPE_PROPERTIES).every((key) => {
    const field: unknown = Reflect.get(shape, key);
    return Object.hasOwn(shape, key) && typeof field === "object" && field !== null &&
      ("_zod" in field || "_def" in field);
  });
}

export function registerSafeWriteTool<I, R, P = unknown, Receipt = DefaultWriteReceipt<R>>(
  server: McpServerLike, guard: WriteGuard,
  options: SafeMcpWriteToolOptions<I, R, P, Receipt, McpToolExtra> & { inputSchema: ToolSchema; parseInput: (args: Record<string, unknown>) => I },
): void;
export function registerSafeWriteTool<S extends ToolSchema, R, P = unknown, Receipt = DefaultWriteReceipt<R>>(
  server: McpServerLike, guard: WriteGuard,
  options: SafeMcpWriteToolOptions<NoInfer<SchemaPayload<S>>, R, P, Receipt, McpToolExtra> & { inputSchema: S; parseInput?: undefined },
): void;
export function registerSafeWriteTool<I, R, P, Receipt>(
  server: McpServerLike, guard: WriteGuard,
  options: SafeMcpWriteToolOptions<I, R, P, Receipt, McpToolExtra> & { inputSchema: ToolSchema },
): void {
  const { inputSchema } = options;
  if (!hasWriteEnvelope(inputSchema)) {
    throw new WriteSafetyError("validation", "MCP inputSchema must declare idempotency_key, dry_run, and intent. Use withWriteEnvelope.");
  }
  const callback = wrapMcpWriteTool(guard, options);
  server.registerTool<never, ToolSchema>(options.name, {
    ...(options.title !== undefined ? { title: options.title } : {}),
    ...(options.description !== undefined ? { description: options.description } : {}),
    inputSchema,
    annotations: { ...options.annotations, readOnlyHint: false },
  }, async (args: unknown, extra: McpToolExtra) => {
    if (typeof args !== "object" || args === null || Array.isArray(args)) {
      return formatMcpWriteError(new WriteSafetyError("validation", "MCP write arguments must be an object."));
    }
    return callback(args as Record<string, unknown>, extra);
  });
}
