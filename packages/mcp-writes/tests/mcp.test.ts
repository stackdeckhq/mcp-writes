import assert from "node:assert/strict";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { CallToolResultSchema } from "@modelcontextprotocol/sdk/types.js";
import { test } from "vitest";
import { z } from "zod";
import { createWriteGuard } from "../src/index.ts";
import { registerSafeWriteTool, withWriteEnvelope, wrapMcpWriteTool } from "../src/mcp.ts";
import { createMemoryStore } from "../src/stores/memory.ts";

test("SDK 1.32.1 advertises the write envelope and dispatches preview, write, replay and conflict", async () => {
  const server = new McpServer({ name: "test", version: "1.0.0" });
  const client = new Client({ name: "test-client", version: "1.0.0" });
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const guard = createWriteGuard({ store: createMemoryStore() });
  let writes = 0;
  registerSafeWriteTool(server, guard, {
    name: "refund",
    annotations: { idempotentHint: false },
    inputSchema: withWriteEnvelope(z, { cents: z.number().int() }),
    resolveScope: () => "authenticated-test-tenant",
    preview: ({ cents }) => cents.toFixed(0),
    handler: ({ cents }, ctx) => {
      assert.match(ctx.providerKey, /^mcpw_[a-f\d]{64}$/);
      return { cents, id: ++writes };
    },
  });
  registerSafeWriteTool(server, guard, {
    name: "parsed",
    inputSchema: z.object(withWriteEnvelope(z, { cents: z.number().int() })),
    parseInput: (args) => ({ amount: z.number().parse(args["cents"]) * 2 }),
    handler: ({ amount }) => amount.toFixed(0),
  });
  try {
    await server.connect(serverTransport);
    await client.connect(clientTransport);
    const listing = await client.listTools();
    const tool = listing.tools.find(({ name }) => name === "refund");
    assert.ok(tool);
    assert.deepEqual(Object.keys(tool.inputSchema.properties ?? {}).sort(), ["cents", "dry_run", "idempotency_key", "intent"]);
    assert.deepEqual(tool.inputSchema.required, ["cents"]);
    assert.equal(tool.annotations?.idempotentHint, false);
    assert.equal(listing.tools.find(({ name }) => name === "parsed")?.annotations?.idempotentHint, undefined);
    const call = async (args: Record<string, unknown>, name = "refund") =>
      CallToolResultSchema.parse(await client.callTool({ name, arguments: args }));
    const preview = await call({ cents: 500, dry_run: true, intent: "Check" });
    assert.equal(preview.structuredContent?.["preview"], "500");
    assert.equal(writes, 0);
    const first = await call({ cents: 500, idempotency_key: "refund!" });
    assert.equal(first.structuredContent?.["replay"], false);
    assert.equal((await call({ cents: 500, idempotency_key: "refund!" })).structuredContent?.["replay"], true);
    const conflict = await call({ cents: 501, idempotency_key: "refund!" });
    assert.equal(conflict.isError, true);
    assert.equal((conflict.structuredContent?.["error"] as { code: string }).code, "conflict");
    const missing = await call({ cents: 500 });
    assert.equal(missing.isError, true);
    assert.equal((missing.structuredContent?.["error"] as { code: string }).code, "validation");
    assert.equal(writes, 1);
    assert.equal((await call({ cents: 21, idempotency_key: "parse" }, "parsed")).structuredContent?.["result"], "42");
  } finally {
    await client.close();
    await server.close();
  }
});

test.each([null, undefined, "", "  "])("a configured scope resolver refuses %j before store access", async (scope) => {
  const memory = createMemoryStore();
  const guard = createWriteGuard({ store: memory });
  const options = {
    name: "refund", parseInput: undefined,
    handler: () => "saved",
  };
  const args = { cents: 50, idempotency_key: "same-key" };
  await wrapMcpWriteTool(guard, options)(args, {});
  const result = await wrapMcpWriteTool(guard, { ...options, resolveScope: () => scope })(args, {});
  assert.equal(result.isError, true);
  assert.match(result.content[0]?.text ?? "", /"code":"validation"/);
  assert.equal(memory.size(), 1);
});

test("MCP tells callers a write already completed when its replay receipt expires", async () => {
  let now = 1_000;
  let writes = 0;
  const guard = createWriteGuard({ store: createMemoryStore(), clock: () => now });
  const call = wrapMcpWriteTool(guard, {
    name: "refund",
    parseInput: undefined,
    ttlMs: 5,
    handler: () => ++writes,
  });
  const args = { cents: 50, idempotency_key: "same-key" };
  assert.equal((await call(args, {})).structuredContent?.["result"], 1);

  now += 5;
  const result = await call(args, {});
  assert.equal(result.isError, true);
  const error = result.structuredContent?.["error"];
  assert.ok(error && typeof error === "object");
  assert.partialDeepStrictEqual(error, {
    code: "expired",
    status: 409,
    retryable: false,
    message: "The write already completed and its replay receipt expired. Check current state. Do not resend the write, even with a new idempotency key.",
  });
  assert.equal(writes, 1);
});

test("registration rejects missing or incomplete envelope schemas before serving", () => {
  const server = new McpServer({ name: "test", version: "1.0.0" });
  const guard = createWriteGuard({ store: createMemoryStore() });
  assert.throws(() => {
    // @ts-expect-error A real MCP registration requires an input schema.
    registerSafeWriteTool(server, guard, { name: "missing", handler: () => null });
  }, { code: "validation" });
  assert.throws(() => {
    registerSafeWriteTool(server, guard, { name: "incomplete", inputSchema: { cents: z.number() }, handler: () => null });
  }, { code: "validation" });
});

test("wrapper treats __proto__ as data and keeps raw errors server-side", async () => {
  const guard = createWriteGuard({ store: createMemoryStore() });
  let caught: unknown;
  let correlation = "";
  const error = new Error("private database details");
  const call = wrapMcpWriteTool(guard, {
    name: "test",
    parseInput: undefined,
    handler: (input: Record<string, unknown>) => {
      assert.equal(Object.getPrototypeOf(input), Object.prototype);
      assert.equal(Object.hasOwn(input, "__proto__"), true);
      assert.equal(input["admin"], undefined);
      throw error;
    },
    onError: (err, ctx) => { caught = err; correlation = ctx.correlationId; },
  });
  const result = await call({ ["__proto__"]: { admin: true }, idempotency_key: "test" }, {});
  assert.ok(caught instanceof Error);
  assert.equal(caught.cause, error);
  assert.ok(correlation);
  assert.deepEqual(result.structuredContent?.["error"], {
    code: "outcome_unknown", message: "The write may have executed. Reconcile its outcome before retrying.",
    status: 500, retryable: false, correlation_id: correlation, details: { reason: "handler_failed" },
  });
  assert.ok(!JSON.stringify(result).includes(error.message));
});
