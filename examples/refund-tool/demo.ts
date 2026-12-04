/**
 * Simulates an MCP refund tool where the first write commits at the billing
 * provider, the response drops (timeout), and the AI agent retries safely.
 *
 * Run: node examples/refund-tool/demo.ts
 */
import assert from "node:assert/strict";
import { createWriteGuard } from "../../packages/mcp-writes/src/index.ts";
import { wrapMcpWriteTool } from "../../packages/mcp-writes/src/mcp.ts";
import { createMemoryStore } from "../../packages/mcp-writes/src/stores/memory.ts";

interface RefundInput {
  invoiceId: string;
  amountCents: number;
}

let providerRefundCalls = 0;
const providerReceipts = new Map<string, { refundId: string; amountCents: number }>();

interface AuthenticatedCaller {
  workspaceId: string;
  canRefund: boolean;
}

const guard = createWriteGuard({ store: createMemoryStore() });

function parseRefundInput(args: Record<string, unknown>): RefundInput {
  const { invoiceId, amountCents } = args;
  if (typeof invoiceId !== "string" || typeof amountCents !== "number" || !Number.isSafeInteger(amountCents)) {
    throw new TypeError("Expected an invoice ID and an integer amount.");
  }
  return { invoiceId, amountCents };
}

const refundTool = wrapMcpWriteTool(
  guard,
  {
    name: "invoices.refund",
    parseInput: parseRefundInput,
    resolveScope: (_args, caller: AuthenticatedCaller) => caller.workspaceId,
    authorize: (_input, _context, caller) => caller.canRefund,
    preview: ({ invoiceId, amountCents }) => ({
      summary: `Will refund ${amountCents} cents on ${invoiceId}`,
      reversible: false,
    }),
    handler: ({ invoiceId, amountCents }, { providerKey }) => {
      // A real provider receives providerKey as its idempotency key.
      const previous = providerReceipts.get(providerKey);
      if (previous) return previous;
      const receipt = {
        refundId: `re_${invoiceId}_${++providerRefundCalls}`,
        amountCents,
      };
      providerReceipts.set(providerKey, receipt);
      return receipt;
    },
  },
);

// The transport supplies this context after authenticating the caller.
const extra: AuthenticatedCaller = { workspaceId: "ws_acme", canRefund: true };

// 1. Agent previews the write with dry_run: true.
const preview = await refundTool(
  { dry_run: true, invoiceId: "inv_42", amountCents: 2500 },
  extra,
);
assert.equal(preview.structuredContent?.["dry_run"], true);
assert.equal(providerRefundCalls, 0);

// 2. Agent executes the write, and we simulate the client missing the response (timeout).
const first = await refundTool(
  {
    idempotency_key: "refund-inv-42",
    intent: "Customer canceled order",
    invoiceId: "inv_42",
    amountCents: 2500,
  },
  extra,
);
assert.equal(first.structuredContent?.["replay"], false);
assert.equal(providerRefundCalls, 1);

// 3. Agent retries after the timeout with the same idempotency_key.
const retry = await refundTool(
  {
    idempotency_key: "refund-inv-42",
    intent: "Retry after timeout",
    invoiceId: "inv_42",
    amountCents: 2500,
  },
  extra,
);
assert.equal(retry.structuredContent?.["replay"], true);
assert.equal(providerRefundCalls, 1);

// 4. Reusing the same key with a different amount is rejected as a conflict.
const conflict = await refundTool(
  {
    idempotency_key: "refund-inv-42",
    invoiceId: "inv_42",
    amountCents: 9900,
  },
  extra,
);
assert.equal(conflict.isError, true);
assert.equal(
  (conflict.structuredContent?.["error"] as Record<string, unknown>)["code"],
  "conflict",
);
assert.equal(providerRefundCalls, 1);

console.log("refund-tool demo passed: provider charged 1 time across 3 write attempts.");
