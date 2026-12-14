import { expect, test } from "vitest";
import { createWriteGuard, WriteSafetyError } from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";
import { executeHttpWrite, extractIdempotencyKey, writeSafetyErrorResponse, writeSafetyErrorToHttp } from "../src/http.ts";

const guard = () => createWriteGuard({ store: createMemoryStore() });
const options = { operation: "refund", scope: "ws", input: { cents: 100 }, handler: () => ({ id: 1 }) };

test("reads Web and Node headers, including combined duplicates", () => {
  expect(extractIdempotencyKey({ "X-Key": [" a ", "a"] }, "x-key")).toBe("a");
  expect(extractIdempotencyKey(new Headers({ "Idempotency-Key": "  " }))).toBeUndefined();
  expect(extractIdempotencyKey({ "idempotency-key": undefined })).toBeUndefined();
  const headers = new Headers([["Idempotency-Key", "a"], ["Idempotency-Key", "b"]]);
  for (const source of [headers, { "Idempotency-Key": "a", "idempotency-key": "b" }, { "idempotency-key": ["a", "b"] }]) {
    expect(() => extractIdempotencyKey(source)).toThrow(expect.objectContaining({ code: "validation", status: 400 }));
  }
});

test("maps retry delays to whole seconds and serializes JSON", async () => {
  const error = new WriteSafetyError("in_progress", "Wait", { details: { retry_after_ms: 1001 } });
  const response = writeSafetyErrorResponse(error, "corr");
  expect(response.status).toBe(409);
  expect(response.headers.get("retry-after")).toBe("2");
  expect(response.headers.get("x-correlation-id")).toBe("corr");
  expect(response.headers.get("content-type")).toContain("application/json");
  expect(await response.json()).toEqual(error.toPayload());
  expect(writeSafetyErrorToHttp(new Error("private")).body.error.code).toBe("handler_error");
});

test("replays the public result with a fresh invocation ID", async () => {
  const write = guard();
  const request = new Request("https://example.org", { headers: { "Idempotency-Key": "a" } });
  const first = await executeHttpWrite(write, { ...options, request });
  const second = await executeHttpWrite(write, { ...options, headers: request.headers });
  expect(first.status).toBe(200);
  expect(first.headers["Idempotency-Replayed"]).toBeUndefined();
  expect(first.body).toEqual({ id: 1 });
  expect(second.body).toEqual(first.body);
  expect(second.headers["Idempotency-Replayed"]).toBe("true");
  expect(second.headers["X-Correlation-Id"]).toBe(second.outcome?.correlationId);
  expect(second.outcome?.correlationId).not.toBe(first.outcome?.correlationId);
});

test("keeps the original error private even if reporting fails", async () => {
  const seen: string[] = [];
  const result = await executeHttpWrite(guard(), {
    ...options, headers: { "idempotency-key": "a" },
    authorize: (_, ctx) => { seen.push(ctx.correlationId); throw new Error("private"); },
    onError: (_, ctx) => { seen.push(ctx.correlationId); return Promise.reject(new Error("logger")); },
  });
  expect(result.status).toBe(500);
  expect(result.body).toMatchObject({ error: { code: "handler_error", retryable: false } });
  expect(JSON.stringify(result)).not.toContain("private");
  expect(seen).toEqual(Array(2).fill(result.headers["X-Correlation-Id"]));
});

test("invalid correlation IDs cannot break HTTP response creation or start writes", async () => {
  const result = await executeHttpWrite(guard(), { ...options, headers: { "idempotency-key": "a" }, correlationId: "bad\r\nid" });
  expect(result.status).toBe(400);
  expect(result.headers["X-Correlation-Id"]).toMatch(/^corr_/);
  expect(writeSafetyErrorResponse(new Error(), "bad\r\nid").status).toBe(500);
});

test("handles invalid headers before execution and returns dry-run previews", async () => {
  const bad = await executeHttpWrite(guard(), { ...options, headers: { "idempotency-key": "a,b" } });
  expect(bad.status).toBe(400);
  expect(bad.headers["X-Correlation-Id"]).toBeTruthy();
  const preview = await executeHttpWrite(guard(), { ...options, headers: {}, dryRun: true, preview: () => "preview" });
  expect(preview.body).toBe("preview");
});
