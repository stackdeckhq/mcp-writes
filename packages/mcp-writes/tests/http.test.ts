import { expect, test } from "vitest";
import { createWriteGuard, PreEffectError, WriteSafetyError } from "../src/index.ts";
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

test("keeps a single key that contains commas", () => {
  const single = new Headers({ "Idempotency-Key": "order,42" });
  expect(extractIdempotencyKey(single)).toBe("order,42");
  expect(extractIdempotencyKey(new Request("https://example.org", { headers: single }))).toBe("order,42");
  expect(extractIdempotencyKey({ "idempotency-key": "a,,b," })).toBe("a,,b,");
  expect(extractIdempotencyKey({ "idempotency-key": ["order,42"] })).toBe("order,42");
  // Fetch and Node join repeated fields with ", ". Matching repeats still collapse to one key.
  const repeated = new Headers([["Idempotency-Key", "order,42"], ["Idempotency-Key", "order,42"]]);
  expect(repeated.get("idempotency-key")).toBe("order,42, order,42");
  expect(extractIdempotencyKey(repeated)).toBe("order,42");
  expect(extractIdempotencyKey({ "idempotency-key": ["order,42", "order,42"] })).toBe("order,42");
});

test("rejects conflicting repeated keys even when they contain commas", () => {
  const joined = new Headers([["Idempotency-Key", "a,b"], ["Idempotency-Key", "c"]]);
  expect(joined.get("idempotency-key")).toBe("a,b, c");
  for (const source of [joined, { "idempotency-key": "a,b, c" }, { "idempotency-key": ["a,b", "c"] }, { "idempotency-key": ["a,b", "a"] }]) {
    expect(() => extractIdempotencyKey(source)).toThrow(expect.objectContaining({ code: "validation", status: 400 }));
  }
});

test("HTTP errors expose only the public error boundary", () => {
  const storeFailure = new WriteSafetyError("store_error", "Idempotency store complete failed.", {
    details: { action: "complete" }, cause: new Error("db password=hunter2"),
  });
  const store = writeSafetyErrorToHttp(storeFailure, "corr");
  expect(store.status).toBe(503);
  expect(store.headers["X-Correlation-Id"]).toBe("corr");
  expect(store.body).toEqual({ ok: false, error: {
    code: "store_error", status: 503, retryable: true,
    message: "The write store is unavailable. Retry with the same key and input when it recovers.",
  } });

  const preEffect = new PreEffectError("Card 4242 declined by internal fraud rule 17", {
    details: { field: "card", internalRule: "fraud-17", sql: "select * from cards" },
  });
  const validation = writeSafetyErrorToHttp(preEffect);
  expect(validation.body).toEqual({ ok: false, error: {
    code: "validation", status: 400, retryable: false, message: "The write arguments are invalid.", details: { field: "card" },
  } });
  expect(JSON.stringify(validation)).not.toMatch(/4242|fraud|select/);
});

test("maps retry delays to whole seconds and serializes JSON", async () => {
  const error = new WriteSafetyError("in_progress", "Wait", { details: { retry_after_ms: 1001, action: "claim" } });
  const response = writeSafetyErrorResponse(error, "corr");
  expect(response.status).toBe(409);
  expect(response.headers.get("retry-after")).toBe("2");
  expect(response.headers.get("x-correlation-id")).toBe("corr");
  expect(response.headers.get("content-type")).toContain("application/json");
  expect(await response.json()).toEqual({ ok: false, error: {
    code: "in_progress", status: 409, retryable: true,
    message: "A write with this idempotency_key is in progress.", details: { retry_after_ms: 1001 },
  } });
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
  const bad = await executeHttpWrite(guard(), { ...options, headers: { "idempotency-key": "a, b" } });
  expect(bad.status).toBe(400);
  expect(bad.body).toMatchObject({ error: { code: "validation", details: { field: "idempotency_key" } } });
  expect(bad.headers["X-Correlation-Id"]).toBeTruthy();
  const preview = await executeHttpWrite(guard(), { ...options, headers: {}, dryRun: true, preview: () => "preview" });
  expect(preview.body).toBe("preview");
});

test("raw header records and Fetch Headers resolve the same key so one retry never runs twice", async () => {
  for (const raw of ["order,42, ", " order,42,\t", "order,42,  "]) {
    const fetchHeaders = new Headers({ "Idempotency-Key": raw });
    const fromRecord = extractIdempotencyKey({ "idempotency-key": raw });
    const fromArray = extractIdempotencyKey({ "idempotency-key": [raw] });
    expect(fromRecord).toBe(extractIdempotencyKey(fetchHeaders));
    expect(fromArray).toBe(fromRecord);
    const shared = guard();
    let runs = 0;
    const handler = () => ({ id: ++runs });
    await executeHttpWrite(shared, { ...options, handler, headers: { "idempotency-key": raw } });
    await executeHttpWrite(shared, { ...options, handler, headers: fetchHeaders });
    expect(runs).toBe(1);
  }
});
