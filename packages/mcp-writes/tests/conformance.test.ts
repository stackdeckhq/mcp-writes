import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, test } from "vitest";
import { fileURLToPath } from "node:url";
import {
  canonicalBindingJson,
  canonicalHash,
  canonicalJson,
  createWriteGuard,
  isWriteSafetyError,
  WriteSafetyError,
} from "../src/index.ts";
import type { ReconcileInput, StuckWriteRecord, WriteSafetyErrorCode } from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";
import { createSqliteStore } from "../src/stores/sqlite.ts";

const here = dirname(fileURLToPath(import.meta.url));
const conformanceDir = resolve(here, "../../../conformance");

interface CanonicalCase {
  name: string;
  operation: string;
  scope: string;
  input: unknown;
  bindingContext?: unknown;
  expectedCanonicalJson: string;
  expectedSha256: string;
}

interface CanonicalFile {
  version: number;
  cases: CanonicalCase[];
}

interface ScenarioStepExpect {
  ok: boolean;
  dryRun?: boolean;
  replay?: boolean;
  result?: unknown;
  preview?: unknown;
  errorCode?: string;
  status?: number;
  retryable?: boolean;
  errorMessage?: string;
  rawErrorMessage?: string;
}

interface ScenarioStep {
  atMs: number;
  operation: string;
  scope?: string;
  idempotencyKey?: string;
  dryRun?: boolean;
  intent?: string;
  input: unknown;
  bindingContext?: unknown;
  previewResult?: unknown;
  handlerResult?: unknown;
  handlerThrows?: string;
  expect: ScenarioStepExpect;
}

interface WriteGuardScenario {
  name: string;
  leaseMs: number;
  ttlMs: number;
  steps: ScenarioStep[];
  expectHandlerCalls: number;
}

interface WriteGuardFile {
  version: number;
  scenarios: WriteGuardScenario[];
}

const canonicalFile = JSON.parse(
  readFileSync(resolve(conformanceDir, "canonical-hash.json"), "utf8"),
) as CanonicalFile;

const guardFile = JSON.parse(
  readFileSync(resolve(conformanceDir, "write-guard.json"), "utf8"),
) as WriteGuardFile;

const operatorFile = JSON.parse(
  readFileSync(resolve(conformanceDir, "operator-replay.json"), "utf8"),
) as {
  replay: {
    scope: string; operation: string; idempotencyKey: string; input: unknown; receipt: unknown;
    resolved: unknown; deniedCode: WriteSafetyErrorCode; expectedEvents: string[];
  };
  reconcile: {
    scope: string; operation: string; nowMs: number;
    claims: {
      idempotencyKey: string; inputHash: string; createdAtMs: number;
      leaseMs: number; operation?: string; terminalAtMs?: number;
    }[];
    expectedStuck: Omit<StuckWriteRecord, "scope" | "operation" | "revision" | "cursor">[];
    actions: ((Omit<Extract<ReconcileInput, { action: "complete" }>, "revision"> |
      Omit<Extract<ReconcileInput, { action: "release" }>, "revision">) & { updated: boolean })[];
  };
};

test("conformance: replay hook observes the resolved result before delivery", async () => {
  const vector = operatorFile.replay;
  const events: string[] = [];
  const guard = createWriteGuard({ store: createMemoryStore() });
  const inputHash = await canonicalHash({ operation: vector.operation, scope: vector.scope, input: vector.input });
  let allowed = false;
  const options = {
    scope: vector.scope, operation: vector.operation, idempotencyKey: vector.idempotencyKey, input: vector.input,
    handler: () => { events.push("handler"); return "original result"; },
    projectReceipt: () => { events.push("project"); return vector.receipt; },
    resolveReceipt: (receipt: unknown) => {
      events.push("resolve");
      assert.deepEqual(receipt, vector.receipt);
      return vector.resolved;
    },
    onReplay: async (result: unknown, input: unknown, ctx: { inputHash: string }) => {
      await Promise.resolve();
      events.push("onReplay");
      assert.deepEqual(result, vector.resolved);
      assert.deepEqual(input, vector.input);
      assert.equal(ctx.inputHash, inputHash);
      if (!allowed) throw new WriteSafetyError(vector.deniedCode, "denied");
    },
  };
  const original = await guard.execute(options);
  assert.equal(original.replay, false);
  await assert.rejects(guard.execute(options), { code: vector.deniedCode });
  allowed = true;
  const replay = await guard.execute(options);
  assert.equal(replay.dryRun, false);
  assert.equal(replay.replay, true);
  assert.deepEqual(replay.result, vector.resolved);
  assert.deepEqual(events, vector.expectedEvents);
});

test.each(["memory", "sqlite"])("conformance: operator reconciliation in %s", async (backend) => {
  const db = new DatabaseSync(":memory:");
  try {
    const sqlite = createSqliteStore({ db });
    const store = backend === "memory" ? createMemoryStore() : sqlite;
    if (store === sqlite) sqlite.init();
    const vector = operatorFile.reconcile;
    const key = { scope: vector.scope, operation: vector.operation };
    const nowMs = vector.nowMs;
    for (const claim of vector.claims) {
      const owned = { ...key, operation: claim.operation ?? key.operation, idempotencyKey: claim.idempotencyKey, claimToken: "owner" };
      await store.claim({ ...owned, inputHash: claim.inputHash, nowMs: claim.createdAtMs, leaseMs: claim.leaseMs });
      if (claim.terminalAtMs !== undefined) {
        await store.complete({ ...owned, nowMs: claim.terminalAtMs, ttlMs: 100, receipt: null, replayUnavailable: true });
      }
    }
    const listed = await store.listStuck({ ...key, nowMs });
    assert.deepEqual(listed.map(({ revision, cursor, ...row }) => {
      assert.match(revision, /^rev1:[0-9a-f]{64}$/);
      assert.ok(cursor);
      return row;
    }), vector.expectedStuck.map((row) => ({ ...key, ...row })));
    const first = listed[0];
    assert.ok(first);
    const revisions = new Map(listed.map((row) => [row.idempotencyKey, row.revision]));
    assert.deepEqual(await store.listStuck({ ...key, nowMs, limit: 1 }), listed.slice(0, 1));
    for (const { updated, ...action } of vector.actions) {
      const revision: string = revisions.get(action.idempotencyKey) ?? first.revision;
      assert.equal((await store.reconcile({ ...action, ...key, nowMs, revision })).updated, updated);
    }
    assert.deepEqual(await store.listStuck({ ...key, nowMs }), []);
    const expired = { ...key, idempotencyKey: "expired" };
    const completed = await store.claim({ ...expired, inputHash: "h-expired", claimToken: "next", nowMs, leaseMs: 10 });
    assert.equal(completed.outcome, "existing");
    assert.deepEqual(completed.record.receipt, { kind: "write_receipt", version: 1, value: "recovered" });
    assert.equal((await store.complete({ ...expired, claimToken: "owner", nowMs, ttlMs: 100, receipt: "stale" })).updated, false);
    const released = await store.claim({
      ...key, idempotencyKey: "unavailable", inputHash: "h-terminal", claimToken: "next", nowMs, leaseMs: 10,
    });
    assert.equal(released.outcome, "claimed");
  } finally {
    db.close();
  }
});

test("canonical JSON rejects values without a plain JSON representation", () => {
  for (const input of [undefined, Array(2), { nested: undefined }, new Date(), "\ud800", { toJSON: () => null }]) {
    assert.throws(() => canonicalBindingJson({ input, operation: "write", scope: "test" }), { code: "validation" });
  }
  assert.throws(() => canonicalJson({ "\udfff": 1 }), { code: "validation" });
  assert.throws(() => canonicalBindingJson({
    operation: "write", scope: "test", input: null, bindingContext: { nested: undefined },
  }), { code: "validation" });
});

describe("conformance: canonical-hash.json", () => {
  for (const item of canonicalFile.cases) {
    test(item.name, async () => {
      const actualJson = canonicalBindingJson({
        operation: item.operation,
        scope: item.scope,
        input: item.input,
        bindingContext: item.bindingContext,
      });
      assert.equal(actualJson, item.expectedCanonicalJson);

      const actualHash = await canonicalHash({
        operation: item.operation,
        scope: item.scope,
        input: item.input,
        bindingContext: item.bindingContext,
      });
      assert.equal(actualHash, item.expectedSha256);
      const parsed: unknown = JSON.parse(actualJson);
      const reserialized = canonicalJson(parsed);
      assert.equal(reserialized, actualJson);
      assert.equal(createHash("sha256").update(reserialized).digest("hex"), actualHash);
    });
  }
});

test("hashing and execution allow exactly 128 nested input containers", async () => {
  let input: unknown = [];
  for (let depth = 1; depth < 128; depth += 1) input = [input];
  const binding = { input, operation: "write", scope: "test" };
  const guard = createWriteGuard({ store: createMemoryStore() });
  const request = { ...binding, idempotencyKey: "depth", handler: () => "saved" };
  assert.equal((await guard.execute(request)).inputHash, await canonicalHash(binding));
  await assert.rejects(canonicalHash({ ...binding, input: [input] }), { code: "validation" });
  await assert.rejects(guard.execute({ ...request, input: [input] }), { code: "validation" });
});

describe("conformance: write-guard.json", () => {
  for (const scenario of guardFile.scenarios) {
    test(scenario.name, async () => {
      let nowMs = 0;
      const store = createMemoryStore();
      const guard = createWriteGuard({
        store,
        defaultLeaseMs: scenario.leaseMs,
        defaultTtlMs: scenario.ttlMs,
        clock: () => nowMs,
      });

      let handlerCalls = 0;
      for (const step of scenario.steps) {
        nowMs = step.atMs;
        const preview =
          step.previewResult !== undefined ? () => step.previewResult : undefined;

        if (step.expect.ok) {
          const outcome = await guard.execute({
            operation: step.operation,
            scope: step.scope,
            idempotencyKey: step.idempotencyKey,
            dryRun: step.dryRun,
            intent: step.intent,
            input: step.input,
            bindingContext: step.bindingContext,
            preview,
            handler: () => {
              handlerCalls += 1;
              if (step.handlerThrows !== undefined) {
                throw new Error(step.handlerThrows);
              }
              return step.handlerResult;
            },
          });

          assert.equal(outcome.ok, true);
          if (step.expect.dryRun !== undefined) {
            assert.equal(outcome.dryRun, step.expect.dryRun);
          }
          if (step.expect.replay !== undefined) {
            assert.equal(outcome.replay, step.expect.replay);
          }
          if (step.expect.result !== undefined) {
            assert.equal(outcome.dryRun, false);
            assert.deepEqual(outcome.result, step.expect.result);
          }
          if (step.expect.preview !== undefined) {
            assert.equal(outcome.dryRun, true);
            assert.deepEqual(outcome.preview, step.expect.preview);
          }
        } else {
          let caught: unknown = undefined;
          try {
            await guard.execute({
              operation: step.operation,
              scope: step.scope,
              idempotencyKey: step.idempotencyKey,
              dryRun: step.dryRun,
              intent: step.intent,
              input: step.input,
              bindingContext: step.bindingContext,
              preview,
              handler: () => {
                handlerCalls += 1;
                if (step.handlerThrows !== undefined) {
                  throw new Error(step.handlerThrows);
                }
                return step.handlerResult;
              },
            });
          } catch (err) {
            caught = err;
          }

          assert.notEqual(caught, undefined, "Expected step to throw");
          if (step.expect.errorCode !== undefined) {
            assert.equal(isWriteSafetyError(caught), true);
            if (isWriteSafetyError(caught)) {
              assert.equal(caught.code, step.expect.errorCode);
              if (step.expect.status !== undefined) {
                assert.equal(caught.status, step.expect.status);
              }
              if (step.expect.retryable !== undefined) {
                assert.equal(caught.retryable, step.expect.retryable);
              }
              if (step.expect.errorMessage !== undefined) {
                assert.equal(caught.message, step.expect.errorMessage);
              }
            }
          }
          if (step.expect.rawErrorMessage !== undefined) {
            assert.equal(caught instanceof Error, true);
            if (caught instanceof Error) {
              assert.equal(caught.message, step.expect.rawErrorMessage);
            }
          }
        }
      }

      assert.equal(handlerCalls, scenario.expectHandlerCalls);
    });
  }
});
