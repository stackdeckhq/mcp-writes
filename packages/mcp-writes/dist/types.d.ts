import type { WriteSafetyErrorCode } from "./errors.ts";
export interface StoreKey {
    scope: string;
    operation: string;
    idempotencyKey: string;
}
export interface InProgressRecord {
    status: "in_progress";
    claimToken: string;
    inputHash: string;
    createdAtMs: number;
    leaseExpiresAtMs: number;
}
export interface SucceededRecord {
    status: "succeeded";
    inputHash: string;
    receipt: unknown;
    createdAtMs: number;
    completedAtMs: number;
    expiresAtMs: number;
    retainUntilMs?: number;
    replayUnavailable?: true;
}
export type StoreRecord = InProgressRecord | SucceededRecord;
export interface ClaimInput extends StoreKey {
    inputHash: string;
    claimToken: string;
    nowMs?: number | undefined;
    leaseMs: number;
}
export type ClaimResult = {
    outcome: "claimed";
    tookOverExpiredLease?: boolean;
} | {
    outcome: "in_progress";
    record: InProgressRecord;
    nowMs?: number;
} | {
    outcome: "existing";
    record: SucceededRecord;
    nowMs?: number;
};
export interface CompleteInput extends StoreKey {
    claimToken: string;
    receipt: unknown;
    replayUnavailable?: boolean | undefined;
    nowMs?: number | undefined;
    ttlMs: number;
    spentKeyRetentionMs?: number | undefined;
}
export interface CompleteResult {
    updated: boolean;
}
export interface ReleaseInput extends StoreKey {
    claimToken: string;
}
export interface ReleaseResult {
    released: boolean;
}
export interface ExtendLeaseInput extends ReleaseInput {
    nowMs?: number | undefined;
    leaseMs: number;
}
export interface WriteStore {
    claim(input: ClaimInput): Promise<ClaimResult>;
    complete(input: CompleteInput): Promise<CompleteResult>;
    release(input: ReleaseInput): Promise<ReleaseResult>;
    extendLease(input: ExtendLeaseInput): Promise<boolean>;
}
export type StuckReason = "lease_expired" | "replay_unavailable";
export interface StuckWriteRecord extends StoreKey {
    status: "in_progress" | "succeeded";
    reason: StuckReason;
    inputHash: string;
    createdAtMs: number;
    /** Opaque revision of this attempt and its state. Pass it back to reconcile. */
    revision: string;
    /** Opaque position of this row. Pass the last row's cursor to listStuck. */
    cursor: string;
    leaseExpiresAtMs?: number;
    completedAtMs?: number;
}
export interface ListStuckOptions {
    scope?: string | undefined;
    operation?: string | undefined;
    nowMs?: number | undefined;
    limit?: number | undefined;
    cursor?: string | undefined;
}
export interface ReconcileCompleteInput extends StoreKey {
    action: "complete";
    inputHash: string;
    revision: string;
    receipt: unknown;
    ttlMs?: number | undefined;
    spentKeyRetentionMs?: number | undefined;
    nowMs?: number | undefined;
}
export interface ReconcileReleaseInput extends StoreKey {
    action: "release";
    inputHash: string;
    revision: string;
    nowMs?: number | undefined;
}
export type ReconcileInput = ReconcileCompleteInput | ReconcileReleaseInput;
export interface ReconcileResult {
    updated: boolean;
}
export interface ReconcilableWriteStore extends WriteStore {
    listStuck(options?: ListStuckOptions): Promise<StuckWriteRecord[]>;
    reconcile(input: ReconcileInput): Promise<ReconcileResult>;
}
export interface DefaultWriteReceipt<T = unknown> {
    kind: "write_receipt";
    version: 1;
    value: T;
}
export interface WriteContext {
    operation: string;
    scope: string;
    idempotencyKey?: string;
    intent?: string;
    correlationId: string;
    inputHash: string;
    providerKey?: string;
}
export interface HandlerWriteContext extends WriteContext {
    idempotencyKey: string;
    providerKey: string;
    extendLease: (leaseMs?: number) => Promise<boolean>;
}
export interface ApprovalCheckInput {
    scope: string;
    operation: string;
    idempotencyKey: string;
    inputHash: string;
    input: unknown;
    intent?: string;
    /** Stable across attempts. Approval providers must use this as an idempotency key. */
    approvalKey: string;
}
export type ApprovalCheckOutcome = {
    status: "approved";
} | {
    status: "rejected";
    approvalId?: string;
    reason?: string;
} | {
    status: "required";
} | {
    status: "pending";
    approvalId: string;
};
export interface ApprovalRequestInput extends ApprovalCheckInput {
    preview?: unknown;
}
export interface ApprovalRequestOutcome {
    approvalId: string;
    status: "pending" | "rejected";
    reason?: string;
}
export interface ApprovalHook {
    check(input: ApprovalCheckInput): Promise<ApprovalCheckOutcome> | ApprovalCheckOutcome;
    request(input: ApprovalRequestInput): Promise<ApprovalRequestOutcome> | ApprovalRequestOutcome;
}
export interface WriteGuardEvent {
    readonly type: WriteSafetyErrorCode | "claim" | "release" | "complete" | "dry_run" | "replay";
    readonly operation: string;
    readonly scope: string;
    readonly correlationId: string;
    readonly inputHash: string;
    /**
     * Why the outcome is unknown, set only on `outcome_unknown` events. One of `lease_expired`,
     * `handler_failed`, `lease_lost` or `completion_failed`. Never carries input or exception text.
     */
    readonly reason?: string;
}
export interface WriteGuardOptions {
    maxInputBytes?: number;
    maxInputNodes?: number;
    maxReceiptBytes?: number;
    maxReceiptNodes?: number;
    completionRetryDelaysMs?: readonly number[];
    onEvent?: (event: WriteGuardEvent) => void | Promise<void>;
    allowDefaultScope?: boolean;
    store: WriteStore;
    /** Default lease duration for an in-flight write in milliseconds. Default: 30_000. */
    defaultLeaseMs?: number;
    /** Default receipt retention TTL in milliseconds. Default: 86_400_000 (24 hours). */
    defaultTtlMs?: number;
    defaultSpentKeyRetentionMs?: number;
    /** Test clock override. Distributed stores otherwise use their server clock. */
    clock?: () => number;
    /**
     * Injectable ID generator for claim tokens and correlation IDs. Return a new, unpredictable value on every call.
     * A repeated claim token can let two attempts own the same key.
     */
    generateId?: (prefix: string) => string;
}
export type ReceiptHooks<I, R, Receipt> = {
    projectReceipt?: undefined;
    resolveReceipt?: undefined;
} | {
    projectReceipt: (result: R, input: I, ctx: WriteContext) => Promise<Receipt> | Receipt;
    resolveReceipt: (receipt: Receipt, input: I, ctx: WriteContext) => Promise<R> | R;
};
export type ExecuteWriteOptions<I, R, P = unknown, Receipt = unknown> = ReceiptHooks<I, R, Receipt> & {
    operation: string;
    correlationId?: string | undefined;
    scope?: string | undefined;
    idempotencyKey?: string | undefined;
    dryRun?: boolean | undefined;
    intent?: string | undefined;
    input: I;
    /** Extra canonical JSON context folded into inputHash without splitting the key namespace. */
    bindingContext?: unknown;
    leaseMs?: number | undefined;
    ttlMs?: number | undefined;
    spentKeyRetentionMs?: number | undefined;
    authorize?: ((input: I, ctx: WriteContext) => Promise<boolean> | boolean) | undefined;
    /** Runs after receipt resolution and before returning a replay result (for example, current access rechecks). */
    onReplay?: ((result: R, input: I, ctx: WriteContext) => Promise<void> | void) | undefined;
    preview?: ((input: I, ctx: WriteContext) => Promise<P> | P) | undefined;
    approval?: ApprovalHook | undefined;
    handler: (input: I, ctx: HandlerWriteContext) => Promise<R> | R;
};
export interface DryRunWriteResult<P = unknown> {
    ok: true;
    dryRun: true;
    replay: false;
    preview: P;
    correlationId: string;
    inputHash: string;
}
export interface CommittedWriteResult<R, Receipt = unknown> {
    ok: true;
    dryRun: false;
    replay: boolean;
    result: R;
    receipt: Receipt;
    correlationId: string;
    inputHash: string;
}
export type WriteOutcome<R, P = unknown, Receipt = unknown> = DryRunWriteResult<P> | CommittedWriteResult<R, Receipt>;
export interface WriteGuard {
    snapshotInput?<I>(value: I): I;
    execute<I, R, P = unknown, Receipt = DefaultWriteReceipt<R>>(options: ExecuteWriteOptions<I, R, P, Receipt>): Promise<WriteOutcome<R, P, Receipt>>;
}
