CREATE TABLE IF NOT EXISTS `mcp_write_receipts` (
  scope VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  operation VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  idempotency_key VARCHAR(200) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  status VARCHAR(32) NOT NULL CHECK (status IN ('in_progress', 'succeeded')),
  claim_token VARCHAR(128),
  input_hash CHAR(64) NOT NULL,
  receipt_json LONGTEXT,
  created_at_ms BIGINT NOT NULL,
  completed_at_ms BIGINT,
  lease_expires_at_ms BIGINT,
  expires_at_ms BIGINT,
  retain_until_ms BIGINT,
  PRIMARY KEY (scope, operation, idempotency_key),
  INDEX `retention_mcp_write_receipts` (retain_until_ms),
  INDEX `stuck_mcp_write_receipts` (status, created_at_ms, scope, operation, idempotency_key)
) ENGINE=InnoDB DEFAULT CHARACTER SET=utf8mb4 COLLATE=utf8mb4_bin;
