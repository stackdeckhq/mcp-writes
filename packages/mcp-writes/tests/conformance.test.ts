import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { describe, test } from "vitest";
import { fileURLToPath } from "node:url";
import {
  canonicalBindingJson,
  canonicalHash,
  canonicalJson,
  createWriteGuard,
  isWriteSafetyError,
} from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";

const here = dirname(fileURLToPath(import.meta.url));
const conformanceDir = resolve(here, "../../../conformance");

interface CanonicalCase {
  name: string;
  operation: string;
  scope: string;
  input: unknown;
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
  retryable?: boolean;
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

test("canonical JSON rejects values without a plain JSON representation", () => {
  for (const input of [undefined, Array(2), { nested: undefined }, new Date(), "\ud800", { toJSON: () => null }]) {
    assert.throws(() => canonicalBindingJson({ input, operation: "write", scope: "test" }), { code: "validation" });
  }
  assert.throws(() => canonicalJson({ "\udfff": 1 }), { code: "validation" });
});

describe("conformance: canonical-hash.json", () => {
  for (const item of canonicalFile.cases) {
    test(item.name, async () => {
      const actualJson = canonicalBindingJson({
        operation: item.operation,
        scope: item.scope,
        input: item.input,
      });
      assert.equal(actualJson, item.expectedCanonicalJson);

      const actualHash = await canonicalHash({
        operation: item.operation,
        scope: item.scope,
        input: item.input,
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
              if (step.expect.retryable !== undefined) {
                assert.equal(caught.retryable, step.expect.retryable);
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
