import { WriteSafetyError } from "../errors.ts";
import { DEFAULT_SPENT_KEY_RETENTION_MS, deadline, retention, timestamp } from "../time.ts";
import type { ClaimResult, ListStuckOptions, ReconcilableWriteStore, ReconcileInput, StoreKey } from "../types.ts";
import { parseStuckCursor, parseStuckLimit, serializeReceipt, sqlClaimRecord, sqlStuckRecord, sqlTimestamp, validateReconcile } from "./sql-record.ts";

const TABLE_NAME_PATTERN = /^[a-z_][a-z0-9_]{0,62}(?![\s\S])/;
const DEFAULT_TABLE_NAME = "mcp_write_receipts";
const SERVER_NOW = "floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint";
const MAX_CLAIM_RETRIES = 3;
const MAX_SAFE_MS = Number.MAX_SAFE_INTEGER;
const STUCK_ORDER = 'created_at_ms, scope COLLATE "C", operation COLLATE "C", idempotency_key COLLATE "C"';
const STUCK_WHERE = "receipt_json IS NULL AND ((status = 'in_progress' AND lease_expires_at_ms <= observed.now_ms) OR (status = 'succeeded' AND receipt_json IS NULL))";
// Match the on-disk row atomically, including any change to its claim token.
const REVISION_SQL = `'rev1:' || pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(
  pg_catalog.concat(status, ':', created_at_ms, ':', lease_expires_at_ms, ':', completed_at_ms, ':', ':' || claim_token),
  'UTF8')), 'hex')`;

export interface PostgresQueryResult<Row = Record<string, unknown>> {
  rows: Row[];
  rowCount?: number | null;
}

export interface PostgresQueryClient {
  query(text: string, values?: unknown[]): Promise<PostgresQueryResult>;
}

export type PostgresClientResolver = () => PostgresQueryClient | Promise<PostgresQueryClient>;

export interface PostgresStoreOptions {
  /** Static pool/client or a per-request resolver (for example, an RLS-scoped connection). */
  client: PostgresQueryClient | PostgresClientResolver;
  tableName?: string;
  schemaName?: string;
}

export interface PostgresWriteStore extends ReconcilableWriteStore {
  init(): Promise<void>;
  readonly schemaSql: string;
  purgeExpired(beforeMs: number): Promise<number>;
}

function postgresTable(tableName: string, schemaName: string | undefined): string {
  if (typeof tableName !== "string" || !TABLE_NAME_PATTERN.test(tableName)) {
    throw new WriteSafetyError("validation", "Invalid Postgres tableName.", { details: { field: "tableName" } });
  }
  if (schemaName === undefined) return tableName;
  if (typeof schemaName !== "string" || !TABLE_NAME_PATTERN.test(schemaName)) {
    throw new WriteSafetyError("validation", "Invalid Postgres schemaName.", { details: { field: "schemaName" } });
  }
  return `"${schemaName}"."${tableName}"`;
}

export function postgresSchemaSql(tableName = DEFAULT_TABLE_NAME, schemaName?: string): string {
  const table = postgresTable(tableName, schemaName);
  return `CREATE TABLE IF NOT EXISTS ${table} (
  scope TEXT NOT NULL,
  operation TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('in_progress', 'succeeded')),
  claim_token TEXT,
  input_hash TEXT NOT NULL,
  receipt_json JSONB,
  created_at_ms BIGINT NOT NULL,
  completed_at_ms BIGINT,
  lease_expires_at_ms BIGINT,
  expires_at_ms BIGINT,
  retain_until_ms BIGINT,
  PRIMARY KEY (scope, operation, idempotency_key)
);
CREATE INDEX IF NOT EXISTS expiry_${tableName} ON ${table}(expires_at_ms);
CREATE INDEX IF NOT EXISTS retention_${tableName} ON ${table}(retain_until_ms);
CREATE INDEX IF NOT EXISTS stuck_${tableName} ON ${table} (${STUCK_ORDER}) WHERE receipt_json IS NULL;`;
}

export const POSTGRES_SCHEMA_SQL = postgresSchemaSql();

function parameters(key: StoreKey): [string, string, string] {
  return [key.scope, key.operation, key.idempotencyKey];
}

/** Atomic claims using PostgreSQL row locks under READ COMMITTED. */
export function createPostgresStore(options: PostgresStoreOptions): PostgresWriteStore {
  const { tableName = DEFAULT_TABLE_NAME, schemaName } = options;
  const table = postgresTable(tableName, schemaName);
  const schemaSql = postgresSchemaSql(tableName, schemaName);
  const clientSource = options.client;
  const resolveClient = (): Promise<PostgresQueryClient> =>
    typeof clientSource === "function" ? Promise.resolve(clientSource()) : Promise.resolve(clientSource);
  const keyWhere = "scope = $1 AND operation = $2 AND idempotency_key = $3";
  const ownedWhere = `${keyWhere} AND status = 'in_progress' AND claim_token = $4`;
  const claimNow = `COALESCE($6::bigint, ${SERVER_NOW})`;

  const claimSql = `WITH observed AS MATERIALIZED (SELECT ${claimNow} AS now_ms)
  INSERT INTO ${table} AS stored (
    scope, operation, idempotency_key, status, claim_token, input_hash,
    created_at_ms, lease_expires_at_ms
  ) SELECT $1, $2, $3, 'in_progress', $4, $5, observed.now_ms, observed.now_ms + $7::bigint
    FROM observed
    WHERE observed.now_ms BETWEEN 0 AND ${MAX_SAFE_MS} - $7::bigint
  ON CONFLICT (scope, operation, idempotency_key) DO UPDATE SET
    status = 'in_progress',
    claim_token = EXCLUDED.claim_token,
    input_hash = EXCLUDED.input_hash,
    created_at_ms = EXCLUDED.created_at_ms,
    lease_expires_at_ms = EXCLUDED.lease_expires_at_ms,
    receipt_json = NULL, completed_at_ms = NULL, expires_at_ms = NULL, retain_until_ms = NULL
  WHERE stored.status = 'succeeded' AND stored.receipt_json IS NOT NULL AND stored.retain_until_ms <= EXCLUDED.created_at_ms
  RETURNING 1`;

  return {
    schemaSql,

    async init() {
      const client = await resolveClient();
      const [create = "", ...indexes] = schemaSql.split(";");
      await client.query(create);
      await client.query(`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS retain_until_ms BIGINT`);
      await client.query(`UPDATE ${table} SET retain_until_ms = GREATEST(expires_at_ms, completed_at_ms + ${DEFAULT_SPENT_KEY_RETENTION_MS})
          WHERE status = 'succeeded' AND retain_until_ms IS NULL`);
      for (const sql of indexes) if (sql.trim()) await client.query(sql.trim());
    },

    async claim(input): Promise<ClaimResult> {
      deadline(input.nowMs ?? Date.now(), input.leaseMs, "leaseMs");
      const client = await resolveClient();
      const key = parameters(input);
      for (let attempt = 0; attempt < MAX_CLAIM_RETRIES; attempt += 1) {
        const claimed = await client.query(claimSql, [
          ...key, input.claimToken, input.inputHash, input.nowMs ?? null, input.leaseMs,
        ]);
        if (claimed.rows.length > 0) return { outcome: "claimed" };

        // A fresh snapshot sees a committed competing row or a concurrent release.
        const selected = await client.query(`SELECT status, claim_token, input_hash, receipt_json::text AS receipt_json,
          created_at_ms, completed_at_ms, lease_expires_at_ms, expires_at_ms, retain_until_ms,
          COALESCE($4::bigint, ${SERVER_NOW}) AS now_ms FROM ${table} WHERE ${keyWhere}`, [...key, input.nowMs ?? null]);
        const row = selected.rows[0];
        if (!row) continue;
        const now = sqlTimestamp(row["now_ms"]);
        const existing = sqlClaimRecord(row, now);
        if (existing.outcome === "existing" && !existing.record.replayUnavailable &&
            (existing.record.retainUntilMs ?? existing.record.expiresAtMs) <= now) continue;
        return existing;
      }
      throw new WriteSafetyError("store_error", "Postgres claim contended repeatedly. Retry with the same idempotency_key.");
    },

    async complete(input) {
      const retain = retention(input.ttlMs, input.spentKeyRetentionMs);
      deadline(input.nowMs ?? Date.now(), retain, "spentKeyRetentionMs");
      const client = await resolveClient();
      const key = parameters(input);
      const result = await client.query(`WITH observed AS MATERIALIZED (SELECT COALESCE($6::bigint, ${SERVER_NOW}) AS now_ms)
        UPDATE ${table} SET status = 'succeeded', receipt_json = $5::jsonb, completed_at_ms = observed.now_ms,
          expires_at_ms = observed.now_ms + $7::bigint, retain_until_ms = observed.now_ms + $8::bigint,
          lease_expires_at_ms = NULL FROM observed WHERE ${ownedWhere}
          AND observed.now_ms BETWEEN 0 AND ${MAX_SAFE_MS} - $8::bigint RETURNING idempotency_key`,
      [...key, input.claimToken, serializeReceipt(input.receipt, input.replayUnavailable), input.nowMs ?? null, input.ttlMs, retain]);
      if (result.rows.length > 0) return { updated: true };
      const prior = await client.query(`SELECT 1 FROM ${table} WHERE ${keyWhere} AND status = 'succeeded' AND claim_token = $4`,
        [...key, input.claimToken]);
      return { updated: prior.rows.length > 0 };
    },

    async release(input) {
      const client = await resolveClient();
      const result = await client.query(`DELETE FROM ${table} WHERE ${ownedWhere} RETURNING idempotency_key`,
        [...parameters(input), input.claimToken]);
      return { released: result.rows.length > 0 };
    },

    async extendLease(input) {
      deadline(input.nowMs ?? Date.now(), input.leaseMs, "leaseMs");
      const client = await resolveClient();
      const now = `COALESCE($5::bigint, ${SERVER_NOW})`;
      const result = await client.query(`WITH observed AS MATERIALIZED (SELECT ${now} AS now_ms)
        UPDATE ${table} SET lease_expires_at_ms = GREATEST(lease_expires_at_ms, observed.now_ms + $6::bigint)
        FROM observed WHERE ${ownedWhere} AND lease_expires_at_ms > observed.now_ms
        AND observed.now_ms BETWEEN 0 AND ${MAX_SAFE_MS} - $6::bigint RETURNING idempotency_key`,
      [...parameters(input), input.claimToken, input.nowMs ?? null, input.leaseMs]);
      return result.rows.length > 0;
    },

    async purgeExpired(beforeMs) {
      const client = await resolveClient();
      const result = await client.query(`DELETE FROM ${table} WHERE status = 'succeeded' AND receipt_json IS NOT NULL AND retain_until_ms <= $1`,
        [timestamp(beforeMs, "beforeMs")]);
      return result.rowCount ?? 0;
    },

    async listStuck(options: ListStuckOptions = {}) {
      if (options.nowMs !== undefined) timestamp(options.nowMs, "nowMs");
      const limit = parseStuckLimit(options.limit);
      const after = parseStuckCursor(options.cursor);
      const client = await resolveClient();
      const values: unknown[] = [options.nowMs ?? null];
      const filters = [STUCK_WHERE];
      if (options.scope !== undefined) {
        values.push(options.scope);
        filters.push(`scope = $${values.length}`);
      }
      if (options.operation !== undefined) {
        values.push(options.operation);
        filters.push(`operation = $${values.length}`);
      }
      if (after !== undefined) {
        const placeholders = after.map((value) => `$${values.push(value)}`).join(", ");
        filters.push(`(${STUCK_ORDER}) > (${placeholders})`);
      }
      values.push(limit);
      const result = await client.query(`WITH observed AS MATERIALIZED (SELECT COALESCE($1::bigint, ${SERVER_NOW}) AS now_ms)
        SELECT scope, operation, idempotency_key, status, input_hash, created_at_ms, completed_at_ms, lease_expires_at_ms, claim_token
        FROM ${table}, observed WHERE ${filters.join(" AND ")} ORDER BY ${STUCK_ORDER} LIMIT $${values.length}`, values);
      return result.rows.map((row) => sqlStuckRecord(row));
    },

    async reconcile(input: ReconcileInput) {
      const { ttlMs, retainMs } = validateReconcile(input);
      const key = parameters(input);
      const stuckWhere = `${keyWhere} AND input_hash = $4 AND ${STUCK_WHERE} AND (${REVISION_SQL}) = $6`;
      const params = [...key, input.inputHash, input.nowMs ?? null, input.revision];
      if (input.action === "release") {
        const client = await resolveClient();
        const result = await client.query(`WITH observed AS MATERIALIZED (SELECT COALESCE($5::bigint, ${SERVER_NOW}) AS now_ms)
          DELETE FROM ${table} USING observed WHERE ${stuckWhere} RETURNING idempotency_key`,
        params);
        return { updated: result.rows.length > 0 };
      }
      const receipt = serializeReceipt(input.receipt, false);
      const client = await resolveClient();
      const result = await client.query(`WITH observed AS MATERIALIZED (SELECT COALESCE($5::bigint, ${SERVER_NOW}) AS now_ms)
        UPDATE ${table} SET status = 'succeeded', claim_token = NULL, receipt_json = $7::jsonb,
          completed_at_ms = observed.now_ms, expires_at_ms = observed.now_ms + $8::bigint,
          retain_until_ms = observed.now_ms + $9::bigint, lease_expires_at_ms = NULL
        FROM observed WHERE ${stuckWhere} AND observed.now_ms BETWEEN 0 AND ${MAX_SAFE_MS} - $9::bigint
        RETURNING idempotency_key`,
      [...params, receipt, ttlMs, retainMs]);
      return { updated: result.rows.length > 0 };
    },
  };
}
