import assert from "node:assert/strict";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { CallToolResultSchema } from "@modelcontextprotocol/sdk/types.js";
import { test } from "vitest";
import { z } from "zod";
import { WriteSafetyError, createWriteGuard } from "../src/index.ts";
import type { WriteGuardEvent } from "../src/index.ts";
import { registerSafeWriteTool, withWriteEnvelope, wrapMcpWriteTool } from "../src/mcp.ts";
import { createMemoryStore } from "../src/stores/memory.ts";

type PublicError = { code: string; message: string; correlation_id: string; details?: Record<string, unknown> };
const errorOf = (result: { structuredContent?: Record<string, unknown> | undefined }) =>
  result.structuredContent?.["error"] as PublicError;

test("Zod defaults are hashed after validation, so omitted and explicit defaults replay", async () => {
  const server = new McpServer({ name: "test", version: "1.0.0" });
  const client = new Client({ name: "test-client", version: "1.0.0" });
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const guard = createWriteGuard({ store: createMemoryStore() });
  let writes = 0;
  registerSafeWriteTool(server, guard, {
    name: "refund", scope: "tenant",
    inputSchema: withWriteEnvelope(z, { cents: z.number().int(), currency: z.string().default("usd") }),
    handler: ({ cents, currency }) => ({ cents, currency, id: ++writes }),
  });
  await server.connect(serverTransport);
  await client.connect(clientTransport);
  try {
    const call = async (args: Record<string, unknown>) =>
      CallToolResultSchema.parse(await client.callTool({ name: "refund", arguments: args }));
    const omitted = await call({ cents: 500, idempotency_key: "k1" });
    const explicit = await call({ cents: 500, currency: "usd", idempotency_key: "k1" });
    assert.equal(omitted.structuredContent?.["replay"], false);
    assert.equal(explicit.structuredContent?.["replay"], true);
    assert.equal(explicit.structuredContent["input_hash"], omitted.structuredContent["input_hash"]);
    assert.deepEqual(explicit.structuredContent["result"], { cents: 500, currency: "usd", id: 1 });
    assert.equal(writes, 1);
  } finally {
    await client.close();
    await server.close();
  }
});

test("outcome_unknown and conflict responses forbid retrying with a new idempotency key", async () => {
  const guard = createWriteGuard({ store: createMemoryStore() });
  const call = wrapMcpWriteTool(guard, {
    name: "refund", scope: "tenant",
    handler: (input: Record<string, unknown>) => {
      if (input["fail"] === true) throw new Error("provider timeout");
      return true;
    },
  });
  const unknown = errorOf(await call({ fail: true, idempotency_key: "a" }, {}));
  assert.equal(unknown.code, "outcome_unknown");
  assert.match(unknown.message, /Stop automatic retries/);
  assert.match(unknown.message, /do not retry with a new idempotency key/);
  assert.match(unknown.message, /Reconcile its outcome first\.$/);
  await call({ cents: 1, idempotency_key: "b" }, {});
  const conflict = errorOf(await call({ cents: 2, idempotency_key: "b" }, {}));
  assert.equal(conflict.code, "conflict");
  assert.match(conflict.message, /already used with different input/);
  assert.match(conflict.message, /Do not generate a new idempotency key without confirming the intended write\./);
});

test("resolveCorrelationId reuses upstream trace IDs and validates them", async () => {
  const guard = createWriteGuard({ store: createMemoryStore() });
  const seen: string[] = [];
  const errors: string[] = [];
  const call = wrapMcpWriteTool<Record<string, unknown>, boolean, unknown, unknown, { trace?: unknown }>(guard, {
    name: "op", scope: "tenant",
    resolveCorrelationId: (_args, extra) => Promise.resolve(extra.trace as string | undefined),
    handler: (_input, ctx) => { seen.push(ctx.correlationId); return true; },
    onError: (_error, ctx) => { errors.push(ctx.correlationId); },
  });
  const traced = await call({ idempotency_key: "k" }, { trace: "trace-123" });
  assert.equal(traced.structuredContent?.["correlation_id"], "trace-123");
  assert.deepEqual(seen, ["trace-123"]);
  const fallback = await call({ idempotency_key: "k" }, {});
  assert.match(String(fallback.structuredContent?.["correlation_id"]), /^corr_[a-f\d]{32}$/);
  const failed = errorOf(await call({}, { trace: "trace-err" }));
  assert.deepEqual([failed.code, failed.correlation_id], ["validation", "trace-err"]);
  const maxUtf8 = "😀".repeat(50);
  const okUtf8 = await call({ idempotency_key: "k" }, { trace: maxUtf8 });
  assert.equal(okUtf8.structuredContent?.["correlation_id"], maxUtf8);
  for (const trace of ["", "   ", "x".repeat(201), "😀".repeat(51), "\uD800", 42]) {
    const invalid = errorOf(await call({ idempotency_key: "k" }, { trace }));
    assert.equal(invalid.code, "validation");
    assert.deepEqual(invalid.details, { field: "correlationId" });
    assert.match(invalid.correlation_id, /^corr_/);
    assert.equal(errors.at(-1), invalid.correlation_id);
  }
  assert.deepEqual(seen, ["trace-123"]);
});

test("wrapMcpWriteTool snapshots envelope and business input before yielding to resolveCorrelationId", async () => {
  const guard = createWriteGuard({ store: createMemoryStore() });
  let writes = 0;
  const seenCents: number[] = [];
  const syncCall = wrapMcpWriteTool<Record<string, unknown>, number>(guard, {
    name: "refund", scope: "tenant",
    resolveCorrelationId: () => "trace-sync",
    preview: () => ({ safe: true }),
    handler: (input) => { writes += 1; seenCents.push(input["cents"] as number); return input["cents"] as number; },
  });
  const dryArgs: Record<string, unknown> = { cents: 10, dry_run: true, idempotency_key: "k-dry" };
  const dryPending = syncCall(dryArgs, {});
  dryArgs["dry_run"] = false;
  const dryResult = await dryPending;
  assert.equal(dryResult.structuredContent?.["dry_run"], true);
  assert.equal(dryResult.structuredContent["correlation_id"], "trace-sync");
  assert.equal(writes, 0);

  const syncArgs: Record<string, unknown> = { cents: 10, idempotency_key: "k-sync" };
  const syncPending = syncCall(syncArgs, {});
  syncArgs["cents"] = 500;
  const syncResult = await syncPending;
  assert.equal(syncResult.structuredContent?.["result"], 10);

  const asyncCall = wrapMcpWriteTool<Record<string, unknown>, number>(guard, {
    name: "refund", scope: "tenant",
    resolveCorrelationId: async () => Promise.resolve("trace-async"),
    handler: (input) => { writes += 1; seenCents.push(input["cents"] as number); return input["cents"] as number; },
  });
  const asyncArgs: Record<string, unknown> = { cents: 10, idempotency_key: "k-async" };
  const asyncPending = asyncCall(asyncArgs, {});
  asyncArgs["cents"] = 500;
  const asyncResult = await asyncPending;
  assert.equal(asyncResult.structuredContent?.["result"], 10);
  assert.equal(asyncResult.structuredContent["correlation_id"], "trace-async");
  assert.deepEqual(seenCents, [10, 10]);
});

test("onEvent carries only allowlisted outcome_unknown reasons", async () => {
  let now = 1_000;
  const events: WriteGuardEvent[] = [];
  const guard = createWriteGuard({ store: createMemoryStore(), clock: () => now, onEvent: (event) => { events.push(event); } });
  const base = { operation: "op", scope: "tenant", input: { secret: "s3cr3t" } };
  await assert.rejects(guard.execute({ ...base, idempotencyKey: "fail", handler: () => { throw new Error("s3cr3t") } }));
  const failed = events.find((event) => event.type === "outcome_unknown");
  assert.equal(failed?.reason, "handler_failed");

  const forged = new WriteSafetyError("outcome_unknown", "forged", { details: { reason: "s3cr3t" } });
  await assert.rejects(guard.execute({ ...base, idempotencyKey: "forged", authorize: () => { throw forged; }, handler: () => true }));
  assert.equal(events.at(-1)?.type, "outcome_unknown");
  assert.equal(Object.hasOwn(events.at(-1) ?? {}, "reason"), false);

  await guard.execute({ ...base, idempotencyKey: "slow", leaseMs: 10, handler: async () => {
    now += 20;
    await assert.rejects(guard.execute({ ...base, idempotencyKey: "slow", leaseMs: 10, handler: () => true }),
      { code: "outcome_unknown" });
    return true;
  } }).catch(() => undefined);
  assert.ok(events.some((event) => event.type === "outcome_unknown" && event.reason === "lease_expired"));
  assert.ok(events.filter((event) => event.type !== "outcome_unknown").every((event) => !Object.hasOwn(event, "reason")));
  assert.ok(!JSON.stringify(events).includes("s3cr3t"));
});
