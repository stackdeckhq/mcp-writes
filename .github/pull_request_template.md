## Summary

<!-- Explain the problem being solved and link any relevant issue or discussion. -->

## Changes

<!-- Grouped summary of what changed across SPEC.md, conformance/, packages, and docs. -->

## Verification

<!-- Exact commands run and observed results across affected languages and stores. -->

## Checklist

- [ ] Scope stays within write safety (idempotency, canonical binding, leases, dry-run, receipts, approvals).
- [ ] Behavioral changes update `SPEC.md`, `conformance/`, and `CHANGELOG.md`.
- [ ] Regression tests fail before the fix and pass afterward.
- [ ] `pnpm gate` passes cleanly, including `pnpm check:dist`.
