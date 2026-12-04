import { snapshotJson } from "./canonical.js";
import { WriteSafetyError, isWriteSafetyError } from "./errors.js";
import { assertReceiptHooks } from "./guard.js";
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
};
export function writeEnvelope(z) {
    return {
        idempotency_key: z.string().optional().describe(MCP_WRITE_ENVELOPE_PROPERTIES.idempotency_key.description),
        dry_run: z.boolean().optional().describe(MCP_WRITE_ENVELOPE_PROPERTIES.dry_run.description),
        intent: z.string().optional().describe(MCP_WRITE_ENVELOPE_PROPERTIES.intent.description),
    };
}
export function withWriteEnvelope(z, shape) {
    return { ...shape, ...writeEnvelope(z) };
}
function stripEnvelopeFields(args) {
    return Object.fromEntries(Object.entries(args).filter(([key]) => !Object.hasOwn(MCP_WRITE_ENVELOPE_PROPERTIES, key)));
}
const PUBLIC_MESSAGES = {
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
export function formatMcpWriteError(err, correlationId = globalThis.crypto.randomUUID()) {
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
export function formatMcpWriteOutcome(outcome) {
    const body = {
        ok: true, dry_run: outcome.dryRun, replay: outcome.replay,
        ...(outcome.dryRun ? { preview: outcome.preview } : { result: outcome.result }),
        correlation_id: outcome.correlationId, input_hash: outcome.inputHash,
    };
    return { content: [{ type: "text", text: JSON.stringify(body) }], structuredContent: body };
}
export function wrapMcpWriteTool(guard, options) {
    const { name, resolveScope, parseInput, authorize, handler, onError, projectReceipt, resolveReceipt } = options;
    assertReceiptHooks(projectReceipt, resolveReceipt);
    const receiptHooks = projectReceipt === undefined ? {} : { projectReceipt, resolveReceipt };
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
            const input = snapshotJson(parseInput ? parseInput(args) : stripEnvelopeFields(args));
            let scope;
            if (resolveScope) {
                const resolved = await resolveScope(args, extra);
                if (typeof resolved !== "string" || resolved.trim() === "") {
                    throw new WriteSafetyError("validation", "The scope resolver must return a non-empty scope.", { details: { field: "scope" } });
                }
                scope = resolved;
            }
            return formatMcpWriteOutcome(await guard.execute({
                ...receiptHooks, operation: name, scope, idempotencyKey: rawKey, dryRun: rawDryRun, intent: rawIntent, input,
                leaseMs: options.leaseMs, ttlMs: options.ttlMs, spentKeyRetentionMs: options.spentKeyRetentionMs,
                preview: options.preview, approval: options.approval,
                authorize: authorize && ((data, ctx) => authorize(data, ctx, extra)),
                handler: (data, ctx) => handler(data, ctx, extra),
            }));
        }
        catch (error) {
            const correlationId = globalThis.crypto.randomUUID();
            try {
                await onError?.(error, { correlationId, operation: name });
            }
            catch {
                // A diagnostics hook cannot replace the public response.
            }
            return formatMcpWriteError(error, correlationId);
        }
    };
}
function hasWriteEnvelope(schema) {
    if (typeof schema !== "object" || schema === null)
        return false;
    const shape = "safeParse" in schema && typeof schema.safeParse === "function" && "shape" in schema
        ? schema.shape : schema;
    if (typeof shape !== "object" || shape === null)
        return false;
    return Object.keys(MCP_WRITE_ENVELOPE_PROPERTIES).every((key) => {
        const field = Reflect.get(shape, key);
        return Object.hasOwn(shape, key) && typeof field === "object" && field !== null &&
            ("_zod" in field || "_def" in field);
    });
}
export function registerSafeWriteTool(server, guard, options) {
    const { inputSchema } = options;
    if (!hasWriteEnvelope(inputSchema)) {
        throw new WriteSafetyError("validation", "MCP inputSchema must declare idempotency_key, dry_run, and intent. Use withWriteEnvelope.");
    }
    const callback = wrapMcpWriteTool(guard, options);
    server.registerTool(options.name, {
        ...(options.title !== undefined ? { title: options.title } : {}),
        ...(options.description !== undefined ? { description: options.description } : {}),
        inputSchema,
        annotations: { ...options.annotations, readOnlyHint: false },
    }, async (args, extra) => {
        if (typeof args !== "object" || args === null || Array.isArray(args)) {
            return formatMcpWriteError(new WriteSafetyError("validation", "MCP write arguments must be an object."));
        }
        return callback(args, extra);
    });
}
