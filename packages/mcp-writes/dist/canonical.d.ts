export declare function validateIdempotencyKey(value: unknown): string;
/** Non-empty UTF-8 string of at most 200 bytes with no lone surrogates. */
export declare function validateCorrelationId(value: unknown): string;
/** Compare two strings by Unicode code point order so JS, Python, and Rust agree. */
export declare function compareCodePoints(left: string, right: string): number;
export declare const DEFAULT_JSON_BYTES: number;
export declare const DEFAULT_JSON_NODES = 1000000;
/** Capture the same immutable plain JSON value for hashing and tool callbacks. */
export declare function snapshotJson<I>(value: I, maxBytes?: number, maxNodes?: number): I;
export declare function snapshotReceipt<I>(value: I): I;
/** Deterministic canonical JSON string matching SPEC.md section 3. */
export declare function canonicalJson(value: unknown): string;
export interface CanonicalBindingInput {
    operation: string;
    scope: string;
    input: unknown;
    bindingContext?: unknown;
}
/** Canonical JSON envelope bound to an idempotency key (SPEC.md section 3). */
export declare function canonicalBindingJson(binding: CanonicalBindingInput): string;
/** Lowercase 64-character SHA-256 hex digest of the canonical write binding. */
export declare function canonicalHash(binding: CanonicalBindingInput): Promise<string>;
/** Hash an already validated input snapshot. */
export declare function hashSnapshot(binding: CanonicalBindingInput): Promise<string>;
export declare function hashCanonicalJson(payload: string): Promise<string>;
