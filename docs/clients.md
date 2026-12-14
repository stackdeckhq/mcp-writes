# Browser and HTTP client retries

Give each user action one key. Generate it with `crypto.randomUUID()` when a confirmation modal opens or on the first submit. Keep the key and serialized input together in component or mutation state. Disable duplicate submits while pending. API workers can persist the same pair on the job so a restart resumes the original attempt.

```ts
// Create once per action, outside the retry loop.
const action = { key: crypto.randomUUID(), body: JSON.stringify(refund) };
const send = () => fetch("/refunds", {
  method: "POST",
  headers: { "Content-Type": "application/json", "Idempotency-Key": action.key },
  body: action.body,
});
```

Never use `Date.now()` or generate another UUID on retry. Call `send()` again with the same account, route, key and body.

| Response | What to do |
| --- | --- |
| Timeout, lost connection, 503 or 409 `in_progress` | Honor `Retry-After` when present. Otherwise use exponential backoff with jitter. Limit attempts and keep the pending action if you stop. |
| 409 `conflict` | Stop. Compare with the original input. Restore it to retry the same action. |
| 409 `expired` or `replay_unavailable` | The write completed. Fetch current state instead of resubmitting. |
| `outcome_unknown` (500 here, sometimes 409 upstream) | Stop automatic retries. Check the provider or database with an operator and share the correlation ID. |
| 428 `approval_required` | Wait for approval, then resend the same action. |

Clear the pending key after confirmed success (including a replay) or another confirmed terminal outcome. Only rotate for an intentional new action. Closing a modal or hitting a timeout cannot confirm failure.

## Express route

Use an authenticated actor, parsed and validated input, and a shared guard with a durable store. The helper sends the result or dry-run preview as the body. Keep the full outcome on the server.

```ts
import { executeHttpWrite } from "@stackdeck/mcp-writes/http";

app.post("/refunds", authenticate, validateRefund, async (req, res) => {
  const { status, headers, body } = await executeHttpWrite(guard, {
    headers: req.headers,
    operation: "invoices.refund",
    scope: req.actor.workspaceId,
    authorize: () => req.actor.canRefund,
    input: req.refund,
    handler: (input, ctx) => refundInvoice(input, { idempotencyKey: ctx.providerKey }),
  });
  res.status(status).set(headers).json(body);
});
```

For cross-origin browsers, allow the request header `Idempotency-Key` and expose `Retry-After`, `Idempotency-Replayed` and `X-Correlation-Id` in your CORS policy.
