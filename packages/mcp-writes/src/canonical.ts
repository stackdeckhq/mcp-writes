import { WriteSafetyError } from "./errors.ts";

/** Printable ASCII without whitespace or control chars, 1 to 200 bytes. */
const IDEMPOTENCY_KEY_PATTERN = /^[\x21-\x7E]{1,200}(?![\s\S])/;
const LONE_SURROGATE = /[\uD800-\uDFFF]/u;

const textEncoder = new TextEncoder();

export function validateIdempotencyKey(value: unknown): string {
  if (typeof value !== "string" || !IDEMPOTENCY_KEY_PATTERN.test(value)) {
    throw new WriteSafetyError(
      "validation",
      "Writes require an idempotency_key of 1 to 200 printable ASCII characters with no spaces.",
      { details: { field: "idempotency_key" } },
    );
  }
  return value;
}

/** Non-empty UTF-8 string of at most 200 bytes with no lone surrogates. */
export function validateCorrelationId(value: unknown): string {
  if (
    typeof value !== "string" ||
    value.trim().length === 0 ||
    LONE_SURROGATE.test(value) ||
    textEncoder.encode(value).length > 200
  ) {
    throw new WriteSafetyError(
      "validation",
      "correlationId must be a non-empty string of at most 200 UTF-8 bytes.",
      { details: { field: "correlationId" } },
    );
  }
  return value;
}

/** Compare two strings by Unicode code point order so JS, Python, and Rust agree. */
export function compareCodePoints(left: string, right: string): number {
  let i = 0;
  let j = 0;
  while (i < left.length && j < right.length) {
    const a = left.codePointAt(i);
    const b = right.codePointAt(j);
    if (a === undefined || b === undefined) break;
    if (a !== b) return a - b;
    i += a > 0xffff ? 2 : 1;
    j += b > 0xffff ? 2 : 1;
  }
  return (left.length - i) - (right.length - j);
}

type JsonValue = null | boolean | number | string | readonly JsonValue[] | JsonObject;
interface JsonObject {
  readonly [key: string]: JsonValue;
}

function invalidJson(): never {
  throw new WriteSafetyError("validation", "Write input must contain only plain JSON values.");
}

export const DEFAULT_JSON_BYTES = 16 * 1024 * 1024;
export const DEFAULT_JSON_NODES = 1_000_000;

class Budget {
  constructor(maxBytes = DEFAULT_JSON_BYTES, maxNodes = DEFAULT_JSON_NODES) {
    this.bytes = maxBytes;
    this.nodes = maxNodes;
  }
  bytes: number;
  nodes: number;

  charge(bytes: number, nodes = 0): void {
    this.bytes -= bytes;
    this.nodes -= nodes;
    if (this.bytes < 0 || this.nodes < 0) {
      throw new WriteSafetyError("validation", "JSON exceeds the byte or node limit.");
    }
  }

  scalar(value: string | number | boolean | null): void {
    if (typeof value === "string") {
      this.charge(value.length + 2);
      this.charge(textEncoder.encode(JSON.stringify(value)).length - value.length - 2);
    } else {
      this.charge(JSON.stringify(value).length);
    }
  }
}

function copyJson(value: unknown, ancestors: Set<object>, budget = new Budget()): JsonValue {
  budget.charge(0, 1);
  if (value === null || typeof value === "boolean" || typeof value === "string" || typeof value === "number") {
    budget.scalar(value);
  }
  if (value === null || typeof value === "boolean") return value;
  if (typeof value === "string") return LONE_SURROGATE.test(value) ? invalidJson() : value;
  if (typeof value === "number") return Number.isFinite(value) ? value : invalidJson();
  if (typeof value !== "object" || ancestors.has(value) || ancestors.size >= 128) {
    return invalidJson();
  }

  ancestors.add(value);
  try {
    const prototype: unknown = Object.getPrototypeOf(value);
    if (Array.isArray(value)) {
      budget.charge(2 + Math.max(0, value.length - 1));
      if (prototype !== Array.prototype || Reflect.ownKeys(value).length !== value.length + 1) {
        return invalidJson();
      }
      const items: JsonValue[] = [];
      for (let i = 0; i < value.length; i += 1) {
        items.push(copyJson(dataProperty(value, String(i)), ancestors, budget));
      }
      return Object.freeze(items);
    }

    if (prototype !== Object.prototype && prototype !== null) return invalidJson();
    const entries: [string, JsonValue][] = [];
    budget.charge(2);
    for (const key of Reflect.ownKeys(value)) {
      if (typeof key !== "string" || LONE_SURROGATE.test(key)) return invalidJson();
      budget.scalar(key);
      budget.charge(entries.length ? 2 : 1); // colon and optional comma
      entries.push([key, copyJson(dataProperty(value, key), ancestors, budget)]);
    }
    return Object.freeze(Object.fromEntries(entries));
  } finally {
    ancestors.delete(value);
  }
}

function dataProperty(value: object, key: string): unknown {
  const descriptor = Object.getOwnPropertyDescriptor(value, key);
  if (!descriptor?.enumerable || !("value" in descriptor)) return invalidJson();
  return descriptor.value;
}

/** Capture the same immutable plain JSON value for hashing and tool callbacks. */
export function snapshotJson<I>(value: I, maxBytes?: number, maxNodes?: number): I {
  const budget = new Budget(maxBytes, maxNodes);
  const known = typeof value === "object" && value !== null ? snapshots.get(value) : undefined;
  if (known) {
    budget.charge(known.bytes, known.nodes);
    return value;
  }
  const copy = copyJson(value, new Set(), budget);
  if (typeof copy === "object" && copy !== null) {
    snapshots.set(copy, {
      bytes: (maxBytes ?? DEFAULT_JSON_BYTES) - budget.bytes,
      nodes: (maxNodes ?? DEFAULT_JSON_NODES) - budget.nodes,
    });
  }
  return copy as I;
}

const snapshots = new WeakMap<object, { bytes: number; nodes: number }>();

// Guard receipts can have higher limits than the standalone JSON helpers.
export function snapshotReceipt<I>(value: I): I {
  if (typeof value === "object" && value !== null && snapshots.has(value)) return value;
  return typeof value === "string" ? snapshotJson(value, Number.MAX_SAFE_INTEGER) : snapshotJson(value);
}

function serializeValue(value: JsonValue): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(serializeValue).join(",")}]`;
  const record = value as JsonObject;
  const members = Object.entries(record).sort(([left], [right]) => compareCodePoints(left, right));
  return `{${members.map(([key, member]) => `${JSON.stringify(key)}:${serializeValue(member)}`).join(",")}}`;
}

/** Deterministic canonical JSON string matching SPEC.md section 3. */
export function canonicalJson(value: unknown): string {
  return serializeValue(copyJson(value, new Set()));
}

export interface CanonicalBindingInput {
  operation: string;
  scope: string;
  input: unknown;
  bindingContext?: unknown;
}

/** Canonical JSON envelope bound to an idempotency key (SPEC.md section 3). */
export function canonicalBindingJson(binding: CanonicalBindingInput): string {
  return serializeBinding({
    ...binding,
    input: snapshotJson(binding.input),
    ...(binding.bindingContext === undefined ? {} : { bindingContext: snapshotJson(binding.bindingContext) }),
  });
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

/** Lowercase 64-character SHA-256 hex digest of the canonical write binding. */
export async function canonicalHash(binding: CanonicalBindingInput): Promise<string> {
  return hashCanonicalJson(canonicalBindingJson(binding));
}

/** Hash an already validated input snapshot. */
export async function hashSnapshot(binding: CanonicalBindingInput): Promise<string> {
  return hashCanonicalJson(serializeBinding(binding));
}

function serializeBinding(binding: CanonicalBindingInput): string {
  return serializeValue({
    version: 1,
    operation: copyJson(binding.operation, new Set()),
    scope: copyJson(binding.scope, new Set()),
    ...(binding.bindingContext === undefined ? {} : { bindingContext: binding.bindingContext as JsonValue }),
    input: binding.input as JsonValue,
  });
}

export async function hashCanonicalJson(payload: string): Promise<string> {
  const digest = await globalThis.crypto.subtle.digest(
    "SHA-256",
    textEncoder.encode(payload),
  );
  return bytesToHex(new Uint8Array(digest));
}
