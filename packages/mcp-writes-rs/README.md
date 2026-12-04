# stackdeck-mcp-writes

Rust crate for [StackDeck MCP Writes](https://stackdeck.dev/mcp-writes). Safe writes for MCP servers with zero dependencies.

```sh
cargo add stackdeck-mcp-writes
```

Includes the guard, default JSON receipts, lease extension, authorization, and the in-memory store. Use the SQL schema and Redis Lua constants when writing a store adapter. See the [language support matrix](https://github.com/stackdeckhq/mcp-writes/blob/main/SPEC.md#1-language-support).

```rust
use stackdeck_mcp_writes::{ExecuteRequest, JsonValue, MemoryStore, WriteGuard, WriteOutcome, WriteSafetyError};

fn main() -> Result<(), WriteSafetyError> {
    let guard = WriteGuard::new(MemoryStore::new());
    let caller_workspace = "workspace_1";
    let execute = || {
        let request = ExecuteRequest {
            scope: Some(caller_workspace),
            idempotency_key: Some("refund-42"),
            ..ExecuteRequest::new("invoices.refund", JsonValue::Int(500))
        };
        guard.execute(request, |_, _| Ok::<_, WriteSafetyError>(JsonValue::String("refund_42".into())))
    };
    assert!(matches!(execute()?, WriteOutcome::Committed { replay: false, .. }));
    assert!(matches!(execute()?, WriteOutcome::Committed { replay: true, .. }));
    Ok(())
}
```
