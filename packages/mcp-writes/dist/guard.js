import { DEFAULT_JSON_BYTES, DEFAULT_JSON_NODES, canonicalJson, hashCanonicalJson, hashSnapshot, snapshotJson, validateIdempotencyKey } from "./canonical.js";
import { isPreEffectError, WriteSafetyError, isWriteSafetyError } from "./errors.js";
import { DEFAULT_TTL_MS, deadline, duration, retention } from "./time.js";
const DEFAULT_LEASE_MS = 30_000;
export const DEFAULT_SCOPE = "default";
export const EXPIRED_RECEIPT_MESSAGE = "The write already completed and its replay receipt expired. " +
    "Check current state. Do not resend the write, even with a new idempotency key.";
export const OUTCOME_UNKNOWN_MESSAGE = "The write may have executed. Stop automatic retries and do not retry with a new idempotency key. " +
    "Reconcile its outcome first.";
export const CONFLICT_MESSAGE = "This idempotency_key was already used with different input. " +
    "Do not generate a new idempotency key without confirming the intended write.";
const OUTCOME_UNKNOWN_REASONS = new Set(["lease_expired", "handler_failed", "lease_lost", "completion_failed"]);
/** Only allowlisted reasons reach observers, so events never leak input, secrets or exception text. */
function eventReason(error) {
    const reason = error.code === "outcome_unknown" ? error.details?.["reason"] : undefined;
    return typeof reason === "string" && OUTCOME_UNKNOWN_REASONS.has(reason) ? reason : undefined;
}
export function defaultGenerateId(prefix) {
    return `${prefix}_${globalThis.crypto.randomUUID().replaceAll("-", "")}`;
}
function defaultReceipt(value) {
    return typeof value === "object" && value !== null && "kind" in value &&
        value.kind === "write_receipt" && "version" in value && value.version === 1 && "value" in value;
}
function assertNonEmptyString(value, field) {
    if (typeof value !== "string" || value.trim().length === 0) {
        throw new WriteSafetyError("validation", `${field} must be a non-empty string.`, { details: { field } });
    }
}
export function assertReceiptHooks(project, resolve) {
    if ((project === undefined && resolve === undefined) ||
        (typeof project === "function" && typeof resolve === "function"))
        return;
    throw new WriteSafetyError("validation", "projectReceipt and resolveReceipt must be provided together.");
}
async function runStoreCall(action, fn) {
    try {
        return await fn();
    }
    catch (cause) {
        if (isWriteSafetyError(cause))
            throw cause;
        throw new WriteSafetyError("store_error", `Idempotency store ${action} failed.`, { details: { action }, cause });
    }
}
async function completeWrite(store, input, clock, delays) {
    let cause;
    let leaseLost = false;
    for (const delay of delays) {
        if (delay > 0)
            await new Promise((accept) => setTimeout(accept, delay));
        try {
            if ((await store.complete({ ...input, nowMs: clock?.() })).updated)
                return;
            leaseLost = true;
            break;
        }
        catch (err) {
            cause = err;
        }
    }
    throw outcomeUnknown(leaseLost ? "lease_lost" : "completion_failed", cause);
}
function outcomeUnknown(reason, cause) {
    return new WriteSafetyError("outcome_unknown", OUTCOME_UNKNOWN_MESSAGE, {
        cause,
        details: { reason },
    });
}
function replayUnavailable(cause) {
    return new WriteSafetyError("replay_unavailable", "The write may have run and its receipt is unavailable. Reconcile without writing again.", { cause });
}
function approvalDecision(value, requested) {
    const validId = (id) => typeof id === "string" && id.trim().length > 0;
    if (typeof value === "object" && value !== null && "status" in value) {
        const id = "approvalId" in value ? value.approvalId : undefined;
        if ((!requested && (value.status === "approved" || value.status === "required")) ||
            (value.status === "pending" && validId(id)) ||
            (value.status === "rejected" && ((!requested && id === undefined) || validId(id))))
            return;
    }
    throw new WriteSafetyError("store_error", "Approval hook returned an invalid decision.");
}
async function approvalCall(call) {
    try {
        return await call();
    }
    catch (cause) {
        if (isWriteSafetyError(cause))
            throw cause;
        throw new WriteSafetyError("store_error", "Approval hook failed.", { cause });
    }
}
async function requireApproval(approval, input, preview, extendLease) {
    const decision = await approvalCall(() => approval.check(input));
    approvalDecision(decision, false);
    if (decision.status === "approved")
        return;
    let previewResult;
    if (decision.status === "required" && preview)
        previewResult = await preview();
    if (decision.status === "required" && !await extendLease()) {
        throw new WriteSafetyError("store_error", "Write lease was lost before requesting approval.");
    }
    const requested = decision.status === "required"
        ? await approvalCall(() => approval.request({ ...input, ...(previewResult !== undefined ? { preview: previewResult } : {}) }))
        : decision;
    if (decision.status === "required")
        approvalDecision(requested, true);
    const details = {
        operation: input.operation,
        idempotency_key: input.idempotencyKey,
        input_hash: input.inputHash,
        ...(requested.approvalId !== undefined ? { approval_id: requested.approvalId } : {}),
    };
    if (requested.status === "rejected") {
        throw new WriteSafetyError("forbidden", "This write was rejected by a human reviewer.", { details });
    }
    throw new WriteSafetyError("approval_required", "This write requires human approval before execution.", {
        details: { ...details, ...(previewResult !== undefined ? { preview: previewResult } : {}) },
    });
}
export function createWriteGuard(guardOptions) {
    const defaultLeaseMs = duration(guardOptions.defaultLeaseMs ?? DEFAULT_LEASE_MS, "defaultLeaseMs");
    const defaultTtlMs = guardOptions.defaultTtlMs ?? DEFAULT_TTL_MS;
    const defaultRetention = retention(defaultTtlMs, guardOptions.defaultSpentKeyRetentionMs);
    const inputBytes = duration(guardOptions.maxInputBytes ?? DEFAULT_JSON_BYTES, "maxInputBytes");
    const inputNodes = duration(guardOptions.maxInputNodes ?? DEFAULT_JSON_NODES, "maxInputNodes");
    const receiptBytes = duration(guardOptions.maxReceiptBytes ?? DEFAULT_JSON_BYTES, "maxReceiptBytes");
    const receiptNodes = duration(guardOptions.maxReceiptNodes ?? DEFAULT_JSON_NODES, "maxReceiptNodes");
    const snapshotInput = (value) => snapshotJson(value, inputBytes, inputNodes);
    const { clock, store, onEvent } = guardOptions;
    const delays = [...(guardOptions.completionRetryDelaysMs ?? [0, 50, 150, 400, 1000])];
    if (!delays.length || delays.some(ms => !Number.isInteger(ms) || ms < 0 || ms > 2_147_483_647)) {
        throw new WriteSafetyError("validation", "Provide at least one valid completion delay in milliseconds.");
    }
    const generateId = guardOptions.generateId ?? defaultGenerateId;
    return {
        snapshotInput,
        async execute(options) {
            let correlationId;
            if (options.correlationId === undefined) {
                correlationId = generateId("corr");
            }
            else if (typeof options.correlationId === "string" && options.correlationId.trim().length > 0 && options.correlationId.length <= 200) {
                correlationId = options.correlationId;
            }
            else {
                throw new WriteSafetyError("validation", "correlationId must be a non-empty string of at most 200 characters.", {
                    details: { field: "correlationId" },
                });
            }
            const events = [];
            let metadata;
            const record = (type, reason) => {
                if (onEvent && metadata)
                    events.push({ ...metadata, type, ...(reason !== undefined ? { reason } : {}) });
            };
            try {
                const result = await run(options, correlationId, (fields) => { metadata = fields; }, record);
                record(result.dryRun ? "dry_run" : result.replay ? "replay" : "complete");
                return result;
            }
            catch (error) {
                if (isWriteSafetyError(error)) {
                    error.correlationId = correlationId;
                    record(error.code, eventReason(error));
                }
                throw error;
            }
            finally {
                for (const event of events) {
                    try {
                        await onEvent?.(event);
                    }
                    catch { /* Observers cannot change the outcome. */ }
                }
            }
        },
    };
    async function run(options, correlationId, identify, record) {
        const { operation, intent, preview, handler, authorize, approval, projectReceipt, resolveReceipt, onReplay } = options;
        const scope = options.scope === undefined && guardOptions.allowDefaultScope === true ? DEFAULT_SCOPE : options.scope;
        assertNonEmptyString(operation, "operation");
        assertNonEmptyString(scope, "scope");
        assertReceiptHooks(projectReceipt, resolveReceipt);
        const input = snapshotInput(options.input);
        const bindingContext = options.bindingContext === undefined ? undefined : snapshotInput(options.bindingContext);
        if (options.dryRun !== undefined && typeof options.dryRun !== "boolean") {
            throw new WriteSafetyError("validation", "dryRun must be a boolean.", { details: { field: "dryRun" } });
        }
        const dryRun = options.dryRun === true;
        const idempotencyKey = dryRun && options.idempotencyKey === undefined
            ? undefined
            : validateIdempotencyKey(options.idempotencyKey);
        const leaseMs = options.leaseMs ?? defaultLeaseMs;
        const ttlMs = options.ttlMs ?? defaultTtlMs;
        const spentKeyRetentionMs = retention(ttlMs, options.spentKeyRetentionMs ?? Math.max(ttlMs, defaultRetention));
        const checkTimes = (nowMs) => {
            deadline(nowMs, leaseMs, "leaseMs");
            deadline(nowMs, spentKeyRetentionMs, "spentKeyRetentionMs");
        };
        checkTimes(clock?.() ?? Date.now());
        const inputHash = await hashSnapshot({
            operation,
            scope,
            input,
            ...(bindingContext === undefined ? {} : { bindingContext }),
        });
        const providerKey = idempotencyKey === undefined
            ? undefined
            : `mcpw_${await hashCanonicalJson(canonicalJson([scope, operation, idempotencyKey]))}`;
        const context = Object.freeze({
            operation, scope, correlationId, inputHash,
            ...(intent !== undefined ? { intent } : {}),
            ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
            ...(providerKey !== undefined ? { providerKey } : {}),
        });
        identify({ operation, scope, correlationId, inputHash });
        if (authorize) {
            const allowed = await authorize(input, context);
            if (allowed !== true)
                throw new WriteSafetyError("forbidden", "This caller is not authorized to perform the write.");
        }
        if (dryRun) {
            if (!preview)
                throw new WriteSafetyError("validation", `Write operation "${operation}" does not support dry_run.`);
            return { ok: true, dryRun: true, replay: false, preview: await preview(input, context), correlationId, inputHash };
        }
        if (idempotencyKey === undefined || providerKey === undefined) {
            throw new WriteSafetyError("validation", "This write requires an idempotency_key.");
        }
        const key = { scope, operation, idempotencyKey };
        const owned = { ...key, claimToken: generateId("claim") };
        const nowMs = clock?.();
        const localNow = nowMs ?? Date.now();
        checkTimes(localNow);
        const claim = await runStoreCall("claim", () => store.claim({ ...owned, inputHash, nowMs, leaseMs }));
        if (claim.outcome !== "claimed") {
            if (claim.record.inputHash !== inputHash) {
                throw new WriteSafetyError("conflict", CONFLICT_MESSAGE);
            }
            const observedNow = claim.nowMs ?? localNow;
            if (claim.outcome === "in_progress") {
                if (observedNow >= claim.record.leaseExpiresAtMs)
                    throw outcomeUnknown("lease_expired");
                throw new WriteSafetyError("in_progress", "A write with this idempotency_key is in progress. Retry later with the same key and input.", {
                    details: { retry_after_ms: claim.record.leaseExpiresAtMs - observedNow },
                });
            }
            if (claim.record.replayUnavailable)
                throw replayUnavailable();
            if (observedNow >= claim.record.expiresAtMs) {
                throw new WriteSafetyError("expired", EXPIRED_RECEIPT_MESSAGE);
            }
            const receipt = claim.record.receipt;
            let result;
            if (resolveReceipt) {
                try {
                    result = await resolveReceipt(receipt, input, context);
                }
                catch (cause) {
                    throw replayUnavailable(cause);
                }
            }
            else if (defaultReceipt(receipt)) {
                result = receipt.value;
            }
            else {
                throw replayUnavailable();
            }
            await onReplay?.(result, input, context);
            return { ok: true, dryRun: false, replay: true, result, receipt, correlationId, inputHash };
        }
        if (claim.tookOverExpiredLease)
            throw outcomeUnknown("lease_expired");
        record("claim");
        const releaseBeforeEffect = async (cause) => {
            const released = await runStoreCall("release", () => store.release(owned));
            if (!released.released) {
                throw new WriteSafetyError("store_error", "Write claim could not be released before execution.", { cause });
            }
            record("release");
            throw cause;
        };
        const handlerContext = Object.freeze({
            ...context, idempotencyKey, providerKey,
            extendLease: (extension = leaseMs) => runStoreCall("extendLease", () => store.extendLease({ ...owned, nowMs: clock?.(), leaseMs: extension })),
        });
        try {
            if (approval) {
                const approvalKey = `mcpa_${await hashCanonicalJson(canonicalJson([scope, operation, idempotencyKey, inputHash]))}`;
                const approvalInput = Object.freeze({
                    ...key, inputHash, input, approvalKey, ...(intent !== undefined ? { intent } : {}),
                });
                await requireApproval(approval, approvalInput, preview && (() => preview(input, context)), handlerContext.extendLease);
                if (!await handlerContext.extendLease()) {
                    throw new WriteSafetyError("store_error", "Write lease was lost during approval.", { details: { reason: "lease_lost" } });
                }
            }
            checkTimes(clock?.() ?? Date.now());
        }
        catch (err) {
            return releaseBeforeEffect(err);
        }
        let result;
        try {
            result = await handler(input, handlerContext);
        }
        catch (err) {
            if (isPreEffectError(err))
                return releaseBeforeEffect(err);
            try {
                await completeWrite(store, { ...owned, receipt: null, replayUnavailable: true, ttlMs, spentKeyRetentionMs }, clock, delays);
            }
            catch (markerError) {
                const error = outcomeUnknown("handler_failed", err);
                Object.defineProperty(error, "storeError", { value: markerError });
                throw error;
            }
            throw outcomeUnknown("handler_failed", err);
        }
        let receipt;
        try {
            receipt = snapshotJson(projectReceipt
                ? await projectReceipt(result, input, handlerContext)
                : { kind: "write_receipt", version: 1, value: result }, receiptBytes, receiptNodes);
        }
        catch (cause) {
            await completeWrite(store, { ...owned, receipt: null, replayUnavailable: true, ttlMs, spentKeyRetentionMs }, clock, delays);
            throw replayUnavailable(cause);
        }
        await completeWrite(store, { ...owned, receipt, ttlMs, spentKeyRetentionMs }, clock, delays);
        return { ok: true, dryRun: false, replay: false, result, receipt, correlationId, inputHash };
    }
}
