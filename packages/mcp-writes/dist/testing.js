import { PreEffectError, isWriteSafetyError } from "./errors.js";
import { createWriteGuard } from "./guard.js";
function assertCondition(condition, message) {
    if (!condition) {
        throw new Error(message);
    }
}
async function expectErrorCode(fn, expectedCode) {
    try {
        await fn();
    }
    catch (err) {
        if (isWriteSafetyError(err) && err.code === expectedCode)
            return;
        const actual = isWriteSafetyError(err) ? err.code : String(err);
        throw new Error(`Expected WriteSafetyError(${expectedCode}), got ${actual}`, { cause: err });
    }
    throw new Error(`Expected WriteSafetyError(${expectedCode}), but call succeeded.`);
}
/**
 * Run the core write-safety conformance checks against any custom `WriteStore`.
 * Useful for verifying SQLite, Postgres, Redis, or custom production stores.
 */
export async function verifyWriteSafetyStore(options) {
    const checks = [];
    const runCheck = async (name, fn) => {
        try {
            await fn();
            checks.push({ name, passed: true });
        }
        catch (err) {
            checks.push({
                name,
                passed: false,
                error: err instanceof Error ? err.message : String(err),
            });
        }
    };
    await runCheck("exact replay executes handler once", async () => {
        const store = await options.createStore();
        let now = 1_000;
        const guard = createWriteGuard({ store, clock: () => now });
        let runs = 0;
        const first = await guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-replay-1",
            input: { orderId: "ord_1", cents: 500 },
            handler: () => {
                runs += 1;
                return { refundId: `ref_${runs}` };
            },
        });
        assertCondition(!first.dryRun && !first.replay && runs === 1, "first write failed");
        now += 500;
        const second = await guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-replay-1",
            input: { cents: 500, orderId: "ord_1" },
            handler: () => {
                runs += 1;
                return { refundId: `ref_${runs}` };
            },
        });
        assertCondition(!second.dryRun && second.replay, "second write should replay");
        const finalRuns = runs;
        assertCondition(finalRuns === 1, `handler ran ${finalRuns} times instead of 1`);
        assertCondition(second.result.refundId === "ref_1", "replay returned wrong result");
    });
    await runCheck("input mismatch raises conflict", async () => {
        const store = await options.createStore();
        const guard = createWriteGuard({ store, clock: () => 1_000 });
        await guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-conflict-1",
            input: { cents: 500 },
            handler: () => ({ ok: true }),
        });
        await expectErrorCode(() => guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-conflict-1",
            input: { cents: 999 },
            handler: () => ({ ok: true }),
        }), "conflict");
    });
    await runCheck("different scopes isolate identical keys", async () => {
        const store = await options.createStore();
        const guard = createWriteGuard({ store, clock: () => 1_000 });
        let runs = 0;
        const a = await guard.execute({
            operation: "orders.refund",
            scope: "ws_a",
            idempotencyKey: "k-shared",
            input: { cents: 500 },
            handler: () => ({ run: ++runs }),
        });
        const b = await guard.execute({
            operation: "orders.refund",
            scope: "ws_b",
            idempotencyKey: "k-shared",
            input: { cents: 500 },
            handler: () => ({ run: ++runs }),
        });
        assertCondition(!a.dryRun && !b.dryRun && !a.replay && !b.replay, "scopes collided");
        assertCondition(runs === 2, "handler should run once per scope");
    });
    await runCheck("concurrent in-flight call returns in_progress", async () => {
        const store = await options.createStore();
        const guard = createWriteGuard({ store, clock: () => 1_000, defaultLeaseMs: 10_000 });
        let releaseFirst;
        const firstBlocked = new Promise((resolve) => {
            releaseFirst = resolve;
        });
        let enteredFirst;
        const firstEntered = new Promise((resolve) => {
            enteredFirst = resolve;
        });
        const firstPromise = guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-race",
            input: { cents: 500 },
            handler: async () => {
                enteredFirst?.();
                await firstBlocked;
                return { done: true };
            },
        });
        await firstEntered;
        await expectErrorCode(() => guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-race",
            input: { cents: 500 },
            handler: () => ({ done: false }),
        }), "in_progress");
        releaseFirst?.();
        const finished = await firstPromise;
        assertCondition(!finished.dryRun && !finished.replay, "first call should finish");
    });
    await runCheck("expired lease keeps ownership and allows the original worker to complete", async () => {
        const store = await options.createStore();
        let now = 1_000;
        const guard = createWriteGuard({ store, clock: () => now, defaultLeaseMs: 5_000 });
        let releaseStale;
        const staleGate = new Promise((resolve) => {
            releaseStale = resolve;
        });
        let enteredStale;
        const staleEntered = new Promise((resolve) => {
            enteredStale = resolve;
        });
        const staleCall = guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-lease",
            input: { cents: 500 },
            handler: async () => {
                enteredStale?.();
                await staleGate;
                return { worker: "stale" };
            },
        });
        await staleEntered;
        now = 7_000;
        try {
            await expectErrorCode(() => guard.execute({
                operation: "orders.refund",
                scope: "ws_1",
                idempotencyKey: "k-lease",
                input: { cents: 500 },
                handler: () => ({ worker: "second" }),
            }), "outcome_unknown");
        }
        finally {
            releaseStale?.();
            await staleCall;
        }
        const replay = await guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-lease",
            input: { cents: 500 },
            handler: () => ({ worker: "never" }),
        });
        assertCondition(!replay.dryRun && replay.replay && replay.result.worker === "stale", "original receipt must survive");
    });
    await runCheck("explicit pre-effect error releases claim for safe retry", async () => {
        const store = await options.createStore();
        const guard = createWriteGuard({ store, clock: () => 1_000 });
        let attempts = 0;
        let failed = false;
        try {
            await guard.execute({
                operation: "orders.refund",
                scope: "ws_1",
                idempotencyKey: "k-retry-after-err",
                input: { cents: 500 },
                handler: () => {
                    attempts += 1;
                    throw new PreEffectError("provider was never called");
                },
            });
        }
        catch {
            failed = true;
        }
        assertCondition(failed, "first attempt should throw");
        const second = await guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-retry-after-err",
            input: { cents: 500 },
            handler: () => {
                attempts += 1;
                return { ok: true };
            },
        });
        assertCondition(!second.dryRun && !second.replay && attempts === 2, "retry should execute cleanly");
    });
    await runCheck("expired receipt refuses key reuse", async () => {
        const store = await options.createStore();
        let now = 1_000;
        const guard = createWriteGuard({ store, clock: () => now, defaultTtlMs: 60_000 });
        await guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-ttl",
            input: { cents: 500 },
            handler: () => ({ ok: true }),
        });
        now = 61_000;
        await expectErrorCode(() => guard.execute({
            operation: "orders.refund",
            scope: "ws_1",
            idempotencyKey: "k-ttl",
            input: { cents: 500 },
            handler: () => ({ ok: true }),
        }), "expired");
    });
    return {
        passed: checks.every((check) => check.passed),
        checks,
    };
}
