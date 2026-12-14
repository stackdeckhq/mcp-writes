-- For a busy table use CREATE INDEX CONCURRENTLY IF NOT EXISTS outside a transaction.
CREATE INDEX IF NOT EXISTS stuck_mcp_write_receipts ON mcp_write_receipts (created_at_ms, scope COLLATE "C", operation COLLATE "C", idempotency_key COLLATE "C") WHERE receipt_json IS NULL;
