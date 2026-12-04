import { WriteSafetyError } from "./errors.js";
/** Printable ASCII without whitespace or control chars, 1 to 200 bytes. */
const IDEMPOTENCY_KEY_PATTERN = /^[\x21-\x7E]{1,200}(?![\s\S])/;
const LONE_SURROGATE = /[\uD800-\uDFFF]/u;
const textEncoder = new TextEncoder();
export function validateIdempotencyKey(value) {
    if (typeof value !== "string" || !IDEMPOTENCY_KEY_PATTERN.test(value)) {
        throw new WriteSafetyError("validation", "Writes require an idempotency_key of 1 to 200 printable ASCII characters with no spaces.", { details: { field: "idempotency_key" } });
    }
    return value;
}
/** Compare two strings by Unicode code point order so JS, Python, and Rust agree. */
export function compareCodePoints(left, right) {
    let i = 0;
    let j = 0;
    while (i < left.length && j < right.length) {
        const a = left.codePointAt(i);
        const b = right.codePointAt(j);
        if (a === undefined || b === undefined)
            break;
        if (a !== b)
            return a - b;
        i += a > 0xffff ? 2 : 1;
        j += b > 0xffff ? 2 : 1;
    }
    return (left.length - i) - (right.length - j);
}
function invalidJson() {
    throw new WriteSafetyError("validation", "Write input must contain only plain JSON values.");
}
function copyJson(value, ancestors) {
    if (value === null || typeof value === "boolean")
        return value;
    if (typeof value === "string")
        return LONE_SURROGATE.test(value) ? invalidJson() : value;
    if (typeof value === "number")
        return Number.isFinite(value) ? value : invalidJson();
    if (typeof value !== "object" || ancestors.has(value) || ancestors.size >= 128) {
        return invalidJson();
    }
    ancestors.add(value);
    try {
        const prototype = Object.getPrototypeOf(value);
        if (Array.isArray(value)) {
            if (prototype !== Array.prototype || Reflect.ownKeys(value).length !== value.length + 1) {
                return invalidJson();
            }
            const items = [];
            for (let i = 0; i < value.length; i += 1) {
                items.push(copyJson(dataProperty(value, String(i)), ancestors));
            }
            return Object.freeze(items);
        }
        if (prototype !== Object.prototype && prototype !== null)
            return invalidJson();
        const entries = [];
        for (const key of Reflect.ownKeys(value)) {
            if (typeof key !== "string" || LONE_SURROGATE.test(key))
                return invalidJson();
            entries.push([key, copyJson(dataProperty(value, key), ancestors)]);
        }
        return Object.freeze(Object.fromEntries(entries));
    }
    finally {
        ancestors.delete(value);
    }
}
function dataProperty(value, key) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (!descriptor?.enumerable || !("value" in descriptor))
        return invalidJson();
    return descriptor.value;
}
/** Capture the same immutable plain JSON value for hashing and tool callbacks. */
export function snapshotJson(value) {
    if (typeof value === "object" && value !== null && snapshots.has(value))
        return value;
    const copy = copyJson(value, new Set());
    if (typeof copy === "object" && copy !== null)
        snapshots.add(copy);
    return copy;
}
const snapshots = new WeakSet();
function serializeValue(value) {
    if (value === null || typeof value !== "object")
        return JSON.stringify(value);
    if (Array.isArray(value))
        return `[${value.map(serializeValue).join(",")}]`;
    const record = value;
    const members = Object.entries(record).sort(([left], [right]) => compareCodePoints(left, right));
    return `{${members.map(([key, member]) => `${JSON.stringify(key)}:${serializeValue(member)}`).join(",")}}`;
}
/** Deterministic canonical JSON string matching SPEC.md section 3. */
export function canonicalJson(value) {
    return serializeValue(copyJson(value, new Set()));
}
/** Canonical JSON envelope bound to an idempotency key (SPEC.md section 3). */
export function canonicalBindingJson(binding) {
    return serializeBinding({
        ...binding,
        input: snapshotJson(binding.input),
        ...(binding.bindingContext === undefined ? {} : { bindingContext: snapshotJson(binding.bindingContext) }),
    });
}
function bytesToHex(bytes) {
    let out = "";
    for (const byte of bytes) {
        out += byte.toString(16).padStart(2, "0");
    }
    return out;
}
/** Lowercase 64-character SHA-256 hex digest of the canonical write binding. */
export async function canonicalHash(binding) {
    return hashCanonicalJson(canonicalBindingJson(binding));
}
/** Hash an already validated input snapshot. */
export async function hashSnapshot(binding) {
    return hashCanonicalJson(serializeBinding(binding));
}
function serializeBinding(binding) {
    return serializeValue({
        version: 1,
        operation: copyJson(binding.operation, new Set()),
        scope: copyJson(binding.scope, new Set()),
        ...(binding.bindingContext === undefined ? {} : { bindingContext: binding.bindingContext }),
        input: binding.input,
    });
}
export async function hashCanonicalJson(payload) {
    const digest = await globalThis.crypto.subtle.digest("SHA-256", textEncoder.encode(payload));
    return bytesToHex(new Uint8Array(digest));
}
