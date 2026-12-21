import type { McpServer, ToolCallback } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { AnySchema, ShapeOutput, ZodRawShapeCompat } from "@modelcontextprotocol/sdk/server/zod-compat.js";
import type * as Zod3 from "zod/v3";
import type * as Zod4 from "zod/v4";
import { snapshotJson, validateCorrelationId } from "./canonical.ts";
import { WriteSafetyError, isWriteSafetyError } from "./errors.ts";
import type { WriteSafetyErrorCode } from "./errors.ts";
import {
  CONFLICT_MESSAGE, DEFAULT_SCOPE, defaultGenerateId, EXPIRED_RECEIPT_MESSAGE, OUTCOME_UNKNOWN_MESSAGE, assertReceiptHooks,
} from "./guard.ts";
import type {
  ApprovalHook, DefaultWriteReceipt, HandlerWriteContext, ReceiptHooks, WriteContext, WriteGuard, WriteOutcome,
} from "./types.ts";

export interface McpToolResult {
  [key: string]: unknown;
  content: Array<{ type: "text"; text: string }>;
  structuredContent?: Record<string, unknown>;
  isError?: boolean;
}

function isArgumentObject(args: unknown): args is Record<string, unknown> {
  return typeof args === "object" && args !== null && !Array.isArray(args);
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
  conflict: CONFLICT_MESSAGE,
  in_progress: "A write with this idempotency_key is in progress.",
  expired: EXPIRED_RECEIPT_MESSAGE,
  replay_unavailable: "The write may have run and its receipt is unavailable. Reconcile without writing again.",
  outcome_unknown: OUTCOME_UNKNOWN_MESSAGE,
  approval_required: "This write requires human approval before execution.",
  store_error: "The write store is unavailable. Retry with the same key and input when it recovers.",
};
const PUBLIC_DETAILS = new Set(["approval_id", "idempotency_key", "input_hash", "operation", "retry_after_ms", "field", "reason", "preview"]);

export function formatMcpWriteError(err: unknown, correlationId: string = (isWriteSafetyError(err) && err.correlationId) || defaultGenerateId("corr")): McpToolResult {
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

const isThenable = (value: unknown): value is PromiseLike<unknown> =>
  value !== null && (typeof value === "object" || typeof value === "function")
  && typeof (value as { then?: unknown }).then === "function";

function parseAndSnapshotInput<I>(
  guard: WriteGuard,
  args: Record<string, unknown>,
  parseInput?: (args: Record<string, unknown>) => I,
): I {
  let parsed: I;
  try {
    parsed = parseInput ? parseInput(args) : stripEnvelopeFields(args) as I;
  } catch (cause) {
    if (isWriteSafetyError(cause)) throw cause;
    throw new WriteSafetyError("validation", "Invalid write input.", { cause });
  }
  return guard.snapshotInput ? guard.snapshotInput(parsed) : snapshotJson(parsed);
}

export function wrapMcpWriteTool<I, R, P = unknown, Receipt = DefaultWriteReceipt<R>, Extra = unknown>(
  guard: WriteGuard, options: SafeMcpWriteToolOptions<I, R, P, Receipt, Extra>,
): McpToolCallback<Record<string, unknown>, Extra> {
  const { operation = options.name, resolveScope, resolveCorrelationId, resolveBindingContext, onReplay, parseInput, authorize, handler, onError, projectReceipt, resolveReceipt } = options;
  assertReceiptHooks(projectReceipt, resolveReceipt);
  const receiptHooks: ReceiptHooks<I, R, Receipt> = projectReceipt === undefined ? {} : { projectReceipt, resolveReceipt };
  return async (args: unknown, extra) => {
    let correlationId = defaultGenerateId("corr");
    try {
      if (!isArgumentObject(args)) {
        throw new WriteSafetyError("validation", "MCP write arguments must be an object.");
      }
      // Capture envelope fields synchronously before any await so caller mutation cannot flip dry_run or keys.
      const rawDryRun = args["dry_run"];
      const rawKey = args["idempotency_key"];
      const rawIntent = args["intent"];
      const envelopeTypesValid = (rawDryRun === undefined || typeof rawDryRun === "boolean")
        && (rawKey === undefined || typeof rawKey === "string")
        && (rawIntent === undefined || typeof rawIntent === "string");
      const staticScope = resolveScope
        ? undefined
        : options.scope ?? (options.allowDefaultScope === true ? DEFAULT_SCOPE : undefined);
      let snapshotted = false;
      let input!: I;
      let deferredInputError: unknown;
      let hasDeferredInputError = false;
      if (resolveCorrelationId) {
        const resolvedOrPromise: unknown = resolveCorrelationId(args, extra);
        if (isThenable(resolvedOrPromise)) {
          // Snapshot static-scope inputs before yielding so caller mutation cannot alter payload mid-await.
          if (envelopeTypesValid && typeof staticScope === "string" && staticScope.trim() !== "") {
            try {
              input = parseAndSnapshotInput(guard, args, parseInput);
              snapshotted = true;
            } catch (error) {
              deferredInputError = error;
              hasDeferredInputError = true;
            }
          }
          const resolved: unknown = await resolvedOrPromise;
          if (resolved !== undefined) {
            correlationId = validateCorrelationId(resolved);
          }
        } else if (resolvedOrPromise !== undefined) {
          correlationId = validateCorrelationId(resolvedOrPromise);
        }
      }
      if (rawDryRun !== undefined && typeof rawDryRun !== "boolean") {
        throw new WriteSafetyError("validation", "dry_run must be a boolean.", { details: { field: "dry_run" } });
      }
      if (rawKey !== undefined && typeof rawKey !== "string") {
        throw new WriteSafetyError("validation", "idempotency_key must be a string.", { details: { field: "idempotency_key" } });
      }
      if (rawIntent !== undefined && typeof rawIntent !== "string") {
        throw new WriteSafetyError("validation", "intent must be a string.", { details: { field: "intent" } });
      }
      let scope: string | null | undefined;
      if (resolveScope) {
        const scopeOrPromise = resolveScope(args, extra);
        scope = isThenable(scopeOrPromise) ? await scopeOrPromise : scopeOrPromise;
      } else {
        scope = staticScope;
      }
      if (typeof scope !== "string" || scope.trim() === "") {
        throw new WriteSafetyError(resolveScope ? "forbidden" : "validation", "A non-empty scope is required.", { details: { field: "scope" } });
      }
      if (hasDeferredInputError) {
        throw deferredInputError;
      }
      if (!snapshotted) {
        input = parseAndSnapshotInput(guard, args, parseInput);
      }
      return formatMcpWriteOutcome(await guard.execute<I, R, P, Receipt>({
        ...receiptHooks, operation, scope, correlationId, idempotencyKey: rawKey, dryRun: rawDryRun, intent: rawIntent, input,
        leaseMs: options.leaseMs, ttlMs: options.ttlMs, spentKeyRetentionMs: options.spentKeyRetentionMs,
        bindingContext: await resolveBindingContext?.(input, extra),
        onReplay: onReplay && ((result, data, ctx) => onReplay(result, data, ctx, extra)),
        preview: options.preview, approval: options.approval,
        authorize: authorize && ((data, ctx) => authorize(data, ctx, extra)),
        handler: (data, ctx) => handler(data, ctx, extra),
      }));
    } catch (error) {
      if (isWriteSafetyError(error)) error.correlationId = correlationId;
      try {
        await onError?.(error, { correlationId, operation });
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
  }, (args: unknown, extra: McpToolExtra) => callback(args as Record<string, unknown>, extra));
}
