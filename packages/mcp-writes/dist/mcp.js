import { snapshotJson, validateCorrelationId } from "./canonical.js";
import { WriteSafetyError, isWriteSafetyError } from "./errors.js";
import { CONFLICT_MESSAGE, DEFAULT_SCOPE, defaultGenerateId, EXPIRED_RECEIPT_MESSAGE, OUTCOME_UNKNOWN_MESSAGE, assertReceiptHooks, } from "./guard.js";
function isArgumentObject(args) {
    return typeof args === "object" && args !== null && !Array.isArray(args);
}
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
    conflict: CONFLICT_MESSAGE,
    in_progress: "A write with this idempotency_key is in progress.",
    expired: EXPIRED_RECEIPT_MESSAGE,
    replay_unavailable: "The write may have run and its receipt is unavailable. Reconcile without writing again.",
    outcome_unknown: OUTCOME_UNKNOWN_MESSAGE,
    approval_required: "This write requires human approval before execution.",
    store_error: "The write store is unavailable. Retry with the same key and input when it recovers.",
};
const PUBLIC_DETAILS = new Set(["approval_id", "idempotency_key", "input_hash", "operation", "retry_after_ms", "field", "reason", "preview"]);
export function formatMcpWriteError(err, correlationId = (isWriteSafetyError(err) && err.correlationId) || defaultGenerateId("corr")) {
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
const isThenable = (value) => value !== null && (typeof value === "object" || typeof value === "function")
    && typeof value.then === "function";
function parseAndSnapshotInput(guard, args, parseInput) {
    let parsed;
    try {
        parsed = parseInput ? parseInput(args) : stripEnvelopeFields(args);
    }
    catch (cause) {
        if (isWriteSafetyError(cause))
            throw cause;
        throw new WriteSafetyError("validation", "Invalid write input.", { cause });
    }
    return guard.snapshotInput ? guard.snapshotInput(parsed) : snapshotJson(parsed);
}
export function wrapMcpWriteTool(guard, options) {
    const { operation = options.name, resolveScope, resolveCorrelationId, resolveBindingContext, onReplay, parseInput, authorize, handler, onError, projectReceipt, resolveReceipt } = options;
    assertReceiptHooks(projectReceipt, resolveReceipt);
    const receiptHooks = projectReceipt === undefined ? {} : { projectReceipt, resolveReceipt };
    return async (args, extra) => {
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
            let input;
            let deferredInputError;
            let hasDeferredInputError = false;
            if (resolveCorrelationId) {
                const resolvedOrPromise = resolveCorrelationId(args, extra);
                if (isThenable(resolvedOrPromise)) {
                    // Snapshot static-scope inputs before yielding so caller mutation cannot alter payload mid-await.
                    if (envelopeTypesValid && typeof staticScope === "string" && staticScope.trim() !== "") {
                        try {
                            input = parseAndSnapshotInput(guard, args, parseInput);
                            snapshotted = true;
                        }
                        catch (error) {
                            deferredInputError = error;
                            hasDeferredInputError = true;
                        }
                    }
                    const resolved = await resolvedOrPromise;
                    if (resolved !== undefined) {
                        correlationId = validateCorrelationId(resolved);
                    }
                }
                else if (resolvedOrPromise !== undefined) {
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
            let scope;
            if (resolveScope) {
                const scopeOrPromise = resolveScope(args, extra);
                scope = isThenable(scopeOrPromise) ? await scopeOrPromise : scopeOrPromise;
            }
            else {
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
            return formatMcpWriteOutcome(await guard.execute({
                ...receiptHooks, operation, scope, correlationId, idempotencyKey: rawKey, dryRun: rawDryRun, intent: rawIntent, input,
                leaseMs: options.leaseMs, ttlMs: options.ttlMs, spentKeyRetentionMs: options.spentKeyRetentionMs,
                bindingContext: await resolveBindingContext?.(input, extra),
                onReplay: onReplay && ((result, data, ctx) => onReplay(result, data, ctx, extra)),
                preview: options.preview, approval: options.approval,
                authorize: authorize && ((data, ctx) => authorize(data, ctx, extra)),
                handler: (data, ctx) => handler(data, ctx, extra),
            }));
        }
        catch (error) {
            if (isWriteSafetyError(error))
                error.correlationId = correlationId;
            try {
                await onError?.(error, { correlationId, operation });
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
    }, (args, extra) => callback(args, extra));
}
