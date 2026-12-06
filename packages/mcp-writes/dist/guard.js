import { canonicalJson, hashCanonicalJson, hashSnapshot, snapshotJson, validateIdempotencyKey } from "./canonical.js";
import { PreEffectError, WriteSafetyError, isWriteSafetyError } from "./errors.js";
import { DEFAULT_SPENT_KEY_RETENTION_MS, DEFAULT_TTL_MS, deadline, duration, retention } from "./time.js";
const DEFAULT_LEASE_MS = 30_000;
const DEFAULT_SCOPE = "default";
export const EXPIRED_RECEIPT_MESSAGE = "The write already completed and its replay receipt expired. " +
    "Check current state. Do not resend the write, even with a new idempotency key.";
function defaultGenerateId(prefix) {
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
async function completeWrite(store, input, clock) {
    let cause;
    let leaseLost = false;
    for (const delay of [0, 5, 10]) {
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
    return new WriteSafetyError("outcome_unknown", "The write may have executed. Reconcile its outcome before retrying.", {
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
async function requireApproval(approval, input, preview, extendLease) {
    const decision = await approval.check(input);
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
        ? await approval.request({ ...input, ...(previewResult !== undefined ? { preview: previewResult } : {}) })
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
    const defaultRetention = retention(defaultTtlMs, guardOptions.defaultSpentKeyRetentionMs ?? DEFAULT_SPENT_KEY_RETENTION_MS);
    const { clock, store } = guardOptions;
    const generateId = guardOptions.generateId ?? defaultGenerateId;
    return {
        async execute(options) {
            const { operation, intent, preview, handler, authorize, approval, projectReceipt, resolveReceipt, onReplay } = options;
            const scope = options.scope ?? DEFAULT_SCOPE;
            assertNonEmptyString(operation, "operation");
            assertNonEmptyString(scope, "scope");
            assertReceiptHooks(projectReceipt, resolveReceipt);
            const input = snapshotJson(options.input);
            const bindingContext = options.bindingContext === undefined ? undefined : snapshotJson(options.bindingContext);
            if (options.dryRun !== undefined && typeof options.dryRun !== "boolean") {
                throw new WriteSafetyError("validation", "dryRun must be a boolean.", { details: { field: "dryRun" } });
            }
            const dryRun = options.dryRun === true;
            const idempotencyKey = dryRun && options.idempotencyKey === undefined
                ? undefined
                : validateIdempotencyKey(options.idempotencyKey);
            const leaseMs = options.leaseMs ?? defaultLeaseMs;
            const ttlMs = options.ttlMs ?? defaultTtlMs;
            const spentKeyRetentionMs = retention(ttlMs, options.spentKeyRetentionMs ?? defaultRetention);
            const checkTimes = (nowMs) => {
                deadline(nowMs, leaseMs, "leaseMs");
                deadline(nowMs, spentKeyRetentionMs, "spentKeyRetentionMs");
            };
            checkTimes(clock?.() ?? Date.now());
            const correlationId = generateId("corr");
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
                    throw new WriteSafetyError("conflict", "This idempotency_key was already used with different input.");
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
            const releaseBeforeEffect = async (cause) => {
                const released = await runStoreCall("release", () => store.release(owned));
                if (!released.released) {
                    throw new WriteSafetyError("store_error", "Write claim could not be released before execution.", { cause });
                }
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
                if (err instanceof PreEffectError)
                    return releaseBeforeEffect(err);
                await completeWrite(store, { ...owned, receipt: null, replayUnavailable: true, ttlMs, spentKeyRetentionMs }, clock);
                throw outcomeUnknown("handler_failed", err);
            }
            let receipt;
            try {
                receipt = snapshotJson(projectReceipt
                    ? await projectReceipt(result, input, handlerContext)
                    : { kind: "write_receipt", version: 1, value: result });
            }
            catch (cause) {
                await completeWrite(store, { ...owned, receipt: null, replayUnavailable: true, ttlMs, spentKeyRetentionMs }, clock);
                throw replayUnavailable(cause);
            }
            await completeWrite(store, { ...owned, receipt, ttlMs, spentKeyRetentionMs }, clock);
            return { ok: true, dryRun: false, replay: false, result, receipt, correlationId, inputHash };
        },
    };
}
