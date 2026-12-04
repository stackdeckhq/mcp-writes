# Contributing to StackDeck MCP Writes

Thank you for helping make MCP writes safe in production.

## Scope rule

This repository owns **write safety only**:
- Idempotency keys and replay detection
- Canonical input hashing and conflict checks
- Atomic in-flight locks and lease expiry
- Compact write receipts
- Dry-run previews
- Optional human approval hooks
- Conformance tests and store adapters (Memory, SQLite, Postgres, Redis)

We do not accept PRs that add OAuth servers, prompt-injection firewalls, or hosted gateway features. Keeping the scope tight keeps the core zero-dependency and easy to audit.

## Spec-first workflow

1. Every behavior change or bug fix starts in `SPEC.md` and `conformance/`.
2. TypeScript, Python, and Rust implementations must pass the full `conformance/` suite.
3. Run `pnpm gate` before opening a pull request.
