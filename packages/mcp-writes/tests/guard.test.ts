import assert from "node:assert/strict";
import { describe, test } from "vitest";
import {
  canonicalJson,
  createWriteGuard,
  isWriteSafetyError,
  type ApprovalHook,
  type WriteStore,
} from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";

describe("canonicalJson edge cases", () => {
  test("normalizes -0 to 0", () => {
    assert.equal(canonicalJson({ a: -0 }), '{"a":0}');
  });

  test("rejects NaN, Infinity, BigInt, and circular objects", () => {
    assert.throws(() => canonicalJson({ x: Number.NaN }), (err: unknown) =>
      isWriteSafetyError(err) && err.code === "validation",
    );
    assert.throws(() => canonicalJson({ x: Number.POSITIVE_INFINITY }), (err: unknown) =>
      isWriteSafetyError(err) && err.code === "validation",
    );
    assert.throws(() => canonicalJson({ x: 10n }), (err: unknown) =>
      isWriteSafetyError(err) && err.code === "validation",
    );

    const cyclic: Record<string, unknown> = {};
    cyclic["self"] = cyclic;
    assert.throws(() => canonicalJson(cyclic), (err: unknown) =>
      isWriteSafetyError(err) && err.code === "validation",
    );
  });
});

describe("compact write receipts", () => {
  test("stores only projected receipt and resolves on replay", async () => {
    const store = createMemoryStore();
    const guard = createWriteGuard({ store, clock: () => 5_000 });
    const liveRecords = new Map<string, { id: string; secretToken: string; status: string }>();

    const first = await guard.execute({
      operation: "keys.create",
      scope: "ws_1",
      idempotencyKey: "k-proj-1",
      input: { label: "ci" },
      projectReceipt: (res) => ({ kind: "key_ref", id: res.id }),
      resolveReceipt: (receipt) => {
        const current = liveRecords.get(receipt.id);
        if (!current) throw new Error("deleted");
        return current;
      },
      handler: () => {
        const created = { id: "key_1", secretToken: "sk_secret_only_in_db", status: "active" };
        liveRecords.set(created.id, created);
        return created;
      },
    });

    assert.equal(first.dryRun, false);
    const stored = store.peek({ scope: "ws_1", operation: "keys.create", idempotencyKey: "k-proj-1" });
    assert.equal(stored?.status, "succeeded");
    assert.deepEqual(stored.receipt, { kind: "key_ref", id: "key_1" });

    liveRecords.set("key_1", { id: "key_1", secretToken: "sk_secret_only_in_db", status: "rotated" });
    const replayed = await guard.execute({
      operation: "keys.create",
      scope: "ws_1",
      idempotencyKey: "k-proj-1",
      input: { label: "ci" },
      projectReceipt: (res) => ({ kind: "key_ref", id: res.id }),
      resolveReceipt: (receipt) => {
        const current = liveRecords.get(receipt.id);
        if (!current) throw new Error("deleted");
        return current;
      },
      handler: (): { id: string; secretToken: string; status: string } => {
        throw new Error("handler must not re-run");
      },
    });

    assert.equal(replayed.dryRun, false);
    assert.equal(replayed.replay, true);
    assert.equal(replayed.result.status, "rotated");
  });

  test("rejects a single receipt hook at compile time and at runtime", async () => {
    const store = createMemoryStore();
    const guard = createWriteGuard({ store, clock: () => 1_000 });

    const options = {
      operation: "keys.create",
      scope: "ws_1",
      idempotencyKey: "k-no-resolver",
      input: { label: "ci" },
      projectReceipt: () => ({ id: "key_1" }),
      handler: () => ({ id: "key_1" }),
    };
    await assert.rejects(
      // @ts-expect-error Receipt hooks must be provided as a pair.
      guard.execute(options),
      { code: "validation" },
    );
    assert.equal(store.size(), 0);
  });
});

describe("approval hook flow", () => {
  test("requests approval, releases claim, then executes once approved", async () => {
    const store = createMemoryStore();
    const guard = createWriteGuard({ store, clock: () => 1_000 });
    let state: "required" | "pending" | "approved" | "rejected" = "required";
    let handlerCalls = 0;

    const approval: ApprovalHook = {
      check: () => {
        if (state === "approved") return { status: "approved" };
        if (state === "rejected") return { status: "rejected", approvalId: "apr_1" };
        if (state === "pending") return { status: "pending", approvalId: "apr_1" };
        return { status: "required" };
      },
      request: () => {
        state = "pending";
        return { approvalId: "apr_1", status: "pending" };
      },
    };

    await assert.rejects(
      () =>
        guard.execute({
          operation: "invoices.refund",
          scope: "ws_1",
          idempotencyKey: "apr-key-1",
          input: { cents: 50000 },
          preview: () => ({ summary: "Refund $500" }),
          approval,
          handler: () => {
            handlerCalls += 1;
            return { refunded: true };
          },
        }),
      (err: unknown) =>
        isWriteSafetyError(err) &&
        err.code === "approval_required" &&
        err.details?.["approval_id"] === "apr_1",
    );

    // Claim must be released so the key is not locked while waiting on a human.
    assert.equal(store.size(), 0);
    assert.equal(handlerCalls, 0);

    state = "approved";
    const committed = await guard.execute({
      operation: "invoices.refund",
      scope: "ws_1",
      idempotencyKey: "apr-key-1",
      input: { cents: 50000 },
      preview: () => ({ summary: "Refund $500" }),
      approval,
      handler: () => {
        handlerCalls += 1;
        return { refunded: true };
      },
    });

    assert.equal(committed.dryRun, false);
    assert.equal(committed.replay, false);
    assert.deepEqual(committed.result, { refunded: true });
    assert.equal(handlerCalls, 1);
  });

  test("rejected approval returns forbidden", async () => {
    const store = createMemoryStore();
    const guard = createWriteGuard({ store, clock: () => 1_000 });
    const approval: ApprovalHook = {
      check: () => ({ status: "rejected", approvalId: "apr_2", reason: "Too large" }),
      request: () => ({ approvalId: "apr_2", status: "rejected" }),
    };

    await assert.rejects(
      () =>
        guard.execute({
          operation: "invoices.refund",
          scope: "ws_1",
          idempotencyKey: "apr-key-2",
          input: { cents: 999999 },
          approval,
          handler: () => ({ ok: true }),
        }),
      (err: unknown) =>
        isWriteSafetyError(err) && err.code === "forbidden" && err.details?.["approval_id"] === "apr_2",
    );
  });
});

describe("in-flight input mismatch and store errors", () => {
  test("in-flight key with different input returns conflict instead of in_progress", async () => {
    const store = createMemoryStore();
    const guard = createWriteGuard({ store, clock: () => 1_000, defaultLeaseMs: 10_000 });
    let unblock: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      unblock = resolve;
    });
    let started: (() => void) | undefined;
    const hasStarted = new Promise<void>((resolve) => {
      started = resolve;
    });

    const first = guard.execute({
      operation: "invoices.refund",
      scope: "ws_1",
      idempotencyKey: "k-race-mismatch",
      input: { cents: 100 },
      handler: async () => {
        started?.();
        await gate;
        return { ok: true };
      },
    });
    await hasStarted;

    await assert.rejects(
      () =>
        guard.execute({
          operation: "invoices.refund",
          scope: "ws_1",
          idempotencyKey: "k-race-mismatch",
          input: { cents: 200 },
          handler: () => ({ ok: false }),
        }),
      (err: unknown) => isWriteSafetyError(err) && err.code === "conflict",
    );

    unblock?.();
    await first;
  });

  test("wraps unexpected store failures as retryable store_error", async () => {
    const brokenStore: WriteStore = {
      claim: () => Promise.reject(new Error("connection refused")),
      complete: () => Promise.resolve({ updated: false }),
      release: () => Promise.resolve({ released: false }),
      extendLease: () => Promise.resolve(false),
    };
    const guard = createWriteGuard({ store: brokenStore });

    await assert.rejects(
      () =>
        guard.execute({
          operation: "tasks.create",
          scope: "tenant",
          idempotencyKey: "k-store-err",
          input: { title: "x" },
          handler: () => ({ ok: true }),
        }),
      (err: unknown) =>
        isWriteSafetyError(err) && err.code === "store_error" && err.retryable,
    );
  });
});

const request = { operation: "refund!", scope: "tenant:é 😀", idempotencyKey: "refund!", input: { cents: 10 } };

test("completion retries preserve a successful commit when the acknowledgment is lost", async () => {
  const memory = createMemoryStore();
  let completions = 0;
  let writes = 0;
  const store: WriteStore = {
    ...memory,
    async complete(input) {
      const completed = await memory.complete(input);
      if (++completions === 1) throw new Error("acknowledgment lost after commit");
      return completed;
    },
  };
  const guard = createWriteGuard({ store, clock: () => 10 });
  const options = { ...request, handler: () => ++writes };
  assert.equal((await guard.execute(options)).replay, false);
  assert.equal(completions, 2);
  assert.equal((await guard.execute(options)).replay, true);
  assert.equal(writes, 1);
});

test("projection failure is terminal and persists no raw result", async () => {
  const store = createMemoryStore();
  const guard = createWriteGuard({ store, clock: () => 10 });
  let writes = 0;
  const options = {
    ...request,
    handler: () => ({ secret: `secret-${++writes}` }),
    projectReceipt: () => { throw new Error("projection failed"); },
    resolveReceipt: () => { throw new Error("must not resolve"); },
  };
  const error = { code: "replay_unavailable", httpStatus: 409, retryable: false };
  await assert.rejects(guard.execute(options), error);
  await assert.rejects(guard.execute(options), error);
  assert.equal(writes, 1);
  assert.deepEqual(store.peek(request)?.status, "succeeded");
  assert.match(JSON.stringify(store.peek(request)), /"receipt":null,"replayUnavailable":true/);
});

test("authorization protects preview and replay and a failing resolver leaves the receipt intact", async () => {
  const guard = createWriteGuard({ store: createMemoryStore(), clock: () => 10 });
  let allowed = true;
  let resolves = 0;
  const options = {
    ...request, authorize: () => allowed, handler: () => 1,
    projectReceipt: () => "ref",
    resolveReceipt: () => { resolves++; throw new Error("private resolver failure"); },
  };
  await guard.execute(options);
  allowed = false;
  await assert.rejects(guard.execute(options), { code: "forbidden", httpStatus: 403, retryable: false });
  await assert.rejects(guard.execute({ ...options, dryRun: true, preview: () => assert.fail("forbidden preview") }), { code: "forbidden" });
  await assert.rejects(guard.execute({ ...options, idempotencyKey: "fresh", handler: () => assert.fail("forbidden write") }), { code: "forbidden" });
  assert.equal(resolves, 0);
  allowed = true;
  await assert.rejects(guard.execute(options), { code: "replay_unavailable" });
  assert.equal((await guard.execute({ ...options, resolveReceipt: () => 1 })).replay, true);
});

test("snaps input before awaits and extends only the active lease", async () => {
  let now = 10;
  const guard = createWriteGuard({ store: createMemoryStore(), clock: () => now, defaultLeaseMs: 10 });
  const input = { nested: [10] };
  let resume = () => {};
  let admit = () => {};
  const paused = new Promise<void>((accept) => { resume = accept; });
  const active = new Promise<void>((accept) => { admit = accept; });
  let providerKey: string | undefined;
  const pending = guard.execute({
    ...request, input,
    handler: async (snapshot, ctx) => {
      assert.deepEqual(snapshot, { nested: [10] });
      assert.throws(() => snapshot.nested.push(20), TypeError);
      providerKey = ctx.providerKey;
      now = 18;
      assert.equal(await ctx.extendLease(20), true);
      admit();
      await paused;
      return 1;
    },
  });
  input.nested[0] = 40;
  await active;
  now = 22;
  const same = { ...request, input: { nested: [10] }, handler: () => assert.fail("lease still held") };
  await assert.rejects(guard.execute(same), { code: "in_progress" });
  await assert.rejects(guard.execute({ ...same, input: { nested: [40] } }), { code: "conflict" });
  resume();
  await pending;
  assert.equal((await guard.execute(same)).replay, true);
  await guard.execute({ ...same, scope: "different", handler: (_, ctx) => {
    assert.notEqual(ctx.providerKey, providerKey);
    return 2;
  } });
});

test("approval requests run under the claim and share a deterministic provider key", async () => {
  const store = createMemoryStore();
  const guard = createWriteGuard({ store, clock: () => 100 });
  let unblock = () => {};
  let entered = () => {};
  const pending = new Promise<void>((resolve) => { unblock = resolve; });
  const started = new Promise<void>((resolve) => { entered = resolve; });
  const keys: string[] = [];
  const options = { ...request, handler: () => assert.fail("requires approval"), approval: {
    check: () => ({ status: "required" as const }),
    async request(input: { approvalKey: string }) {
      keys.push(input.approvalKey);
      entered();
      await pending;
      return { status: "pending" as const, approvalId: "approval-1" };
    },
  } };
  const first = assert.rejects(guard.execute(options), { code: "approval_required" });
  await started;
  await assert.rejects(guard.execute(options), { code: "in_progress" });
  assert.equal(keys.length, 1);
  unblock();
  await first;
  await assert.rejects(guard.execute(options), { code: "approval_required" });
  assert.equal(keys[0], keys[1]);
});

test("invalid decisions, thrown approval hooks and failed release stop before execution", async () => {
  const memory = createMemoryStore();
  const options = { ...request, handler: () => assert.fail("requires approval") };
  const guard = createWriteGuard({ store: memory });
  await assert.rejects(guard.execute({ ...options, approval: {
    check: () => { throw new Error("approval service failed"); },
    request: () => ({ approvalId: "never", status: "pending" }),
  } }), { code: "store_error", retryable: true });
  assert.equal(memory.size(), 0);
  await assert.rejects(guard.execute({ ...options, approval: {
    check: () => ({ status: "pending", approvalId: "" }),
    request: () => ({ approvalId: "never", status: "pending" }),
  } }), { code: "store_error" });
  const unreleasable = createWriteGuard({ store: { ...memory, release: () => Promise.resolve({ released: false }) } });
  await assert.rejects(unreleasable.execute({ ...options, approval: {
    check: () => ({ status: "required" }),
    request: () => ({ approvalId: "approval-1", status: "pending" }),
  } }), { code: "store_error" });
});

test("fractional, unsafe and overflowing timing is rejected before any callback", async () => {
  const store = createMemoryStore();
  const guard = createWriteGuard({ store, clock: () => 100 });
  const options = { ...request, handler: () => assert.fail("invalid time") };
  for (const overrides of [
    { leaseMs: 0.5 }, { ttlMs: 0 }, { spentKeyRetentionMs: 1 }, { leaseMs: Number.MAX_SAFE_INTEGER },
  ]) {
    await assert.rejects(guard.execute({ ...options, ...overrides }), { code: "validation" });
  }
  await assert.rejects(createWriteGuard({ store, clock: () => 0.5 }).execute(options), { code: "validation" });
  for (const bad of ["true", "false", 1, 0, null] as unknown as boolean[]) {
    await assert.rejects(
      guard.execute({ ...options, dryRun: bad, authorize: () => assert.fail("authorize must not run") }),
      { code: "validation" },
    );
  }
  for (const badCid of ["", "   ", "x".repeat(201), 123 as unknown as string]) {
    await assert.rejects(
      guard.execute({ ...options, correlationId: badCid, authorize: () => assert.fail("authorize must not run") }),
      { code: "validation" },
    );
  }
  assert.equal(store.size(), 0);
});
