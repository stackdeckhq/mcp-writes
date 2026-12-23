import { WriteSafetyError } from "../errors.ts";
import { deadline, retention, timestamp } from "../time.ts";
import type { ClaimResult, ReconcilableWriteStore, StoreKey } from "../types.ts";
import { parseStuckCursor, parseStuckLimit, serializeReceipt, sqlClaimRecord, sqlStuckRecord, sqlTimestamp, validateReconcile } from "./sql-record.ts";

const DEFAULT_TABLE = "mcp_write_receipts";
const ORDER = "created_at_ms, scope, operation, idempotency_key";
const KEY = "scope = ? AND operation = ? AND idempotency_key = ?";
const OWNED = KEY + " AND status = 'in_progress' AND CAST(claim_token AS BINARY) = ?";
const EXPIRED = "status = 'succeeded' AND receipt_json IS NOT NULL AND retain_until_ms <= ?";
const STUCK = "receipt_json IS NULL AND (status = 'succeeded' OR (status = 'in_progress' AND lease_expires_at_ms <= ?))";
// Keep the empty fields and extra colon before a non-null token in sync with attemptRevision.
const REVISION = `CONCAT('rev1:', SHA2(CONCAT(status, ':', created_at_ms, ':',
  COALESCE(lease_expires_at_ms, ''), ':', COALESCE(completed_at_ms, ''), ':',
  COALESCE(CONCAT(':', claim_token), '')), 256))`;

type Row = Record<string, unknown>;
type Parameter = string | number | null;
export interface MysqlQueryResult {
  rows: Row[];
  affectedRows: number;
}
export interface MysqlQueryClient {
  query(sql: string, values: Parameter[]): Promise<MysqlQueryResult>;
}
export type MysqlClientResolver = () => MysqlQueryClient | Promise<MysqlQueryClient>;
export interface MysqlStoreOptions {
  client: MysqlQueryClient | MysqlClientResolver;
  tableName?: string;
  schemaName?: string;
}
export interface MysqlWriteStore extends ReconcilableWriteStore {
  readonly schemaSql: string;
  init(): Promise<void>;
  purgeExpired(beforeMs: number): Promise<number>;
}

type TupleQuery = (sql: string, values: Parameter[]) => Promise<[unknown, unknown]>;

/** Adapt a mysql2/promise pool, connection, or transaction without importing the driver. */
export function mysql2Client(source: { execute: TupleQuery } | { query: TupleQuery }): MysqlQueryClient {
  return {
    async query(sql, params) {
      const [result] = await ("execute" in source ? source.execute(sql, params) : source.query(sql, params));
      if (Array.isArray(result)) return { rows: result as Row[], affectedRows: 0 };
      if (result && typeof result === "object" && "affectedRows" in result && typeof result.affectedRows === "number") {
        return { rows: [], affectedRows: result.affectedRows };
      }
      throw new WriteSafetyError("store_error", "Invalid MySQL result.");
    },
  };
}

function identifier(name: string): string {
  if (typeof name !== "string" || !/^[a-z_][a-z0-9_]{0,62}(?![\s\S])/.test(name)) {
    throw new WriteSafetyError("validation", "Invalid MySQL table or database name.");
  }
  return "`" + name + "`";
}

function mysqlTable(name: string, schema?: string): string {
  return (schema === undefined ? "" : identifier(schema) + ".") + identifier(name);
}

export function mysqlSchemaSql(tableName = DEFAULT_TABLE, schemaName?: string): string {
  const table = mysqlTable(tableName, schemaName);
  // MySQL caps index names at 64 characters. They are local to the table.
  return `CREATE TABLE IF NOT EXISTS ${table} (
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
  INDEX \`retention_${tableName.slice(0, 54)}\` (retain_until_ms),
  INDEX \`stuck_${tableName.slice(0, 54)}\` (status, created_at_ms, scope, operation, idempotency_key)
) ENGINE=InnoDB DEFAULT CHARACTER SET=utf8mb4 COLLATE=utf8mb4_bin;
`;
}

export const MYSQL_SCHEMA_SQL = mysqlSchemaSql();

async function clock(client: MysqlQueryClient, now?: number): Promise<number> {
  if (now !== undefined) return timestamp(now);
  const { rows } = await client.query("SELECT CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(3)) DIV 1000 AS SIGNED) AS now_ms", []);
  return sqlTimestamp(rows[0]?.["now_ms"]);
}

function keyOf(input: StoreKey): string[] {
  const key = [input.scope, input.operation, input.idempotencyKey];
  // utf8mb4_bin pads comparisons with spaces. Never alias two distinct keys.
  if (key.some((s, i) => s.endsWith(" ") || /\p{Surrogate}/u.test(s) || Array.from(s).length > (i === 2 ? 200 : 191))) {
    throw new WriteSafetyError("validation", "Invalid MySQL key length, encoding or trailing space.");
  }
  return key;
}

export function createMysqlStore({ client, tableName = DEFAULT_TABLE, schemaName }: MysqlStoreOptions): MysqlWriteStore {
  const resolve = typeof client === "function" ? client : () => client;
  const table = mysqlTable(tableName, schemaName);
  const schemaSql = mysqlSchemaSql(tableName, schemaName);
  const finish = "status = 'succeeded', receipt_json = ?, completed_at_ms = ?, expires_at_ms = ?, retain_until_ms = ?, lease_expires_at_ms = NULL";

  return {
    schemaSql,
    async init() {
      await (await resolve()).query(schemaSql, []);
    },

    async claim(input): Promise<ClaimResult> {
      const key = keyOf(input);
      const { claimToken, inputHash } = input;
      if (!claimToken || !inputHash || /\p{Surrogate}/u.test(claimToken) || /\p{Surrogate}/u.test(inputHash) ||
          Array.from(claimToken).length > 128 || Array.from(inputHash).length > 64 || inputHash.endsWith(" ")) {
        throw new WriteSafetyError("validation", "Invalid MySQL claim token or input hash.");
      }
      const db = await resolve();
      const now = await clock(db, input.nowMs);
      const fields = [claimToken, inputHash, now, deadline(now, input.leaseMs, "leaseMs")];
      for (let attempt = 0; attempt < 3; attempt++) {
        // INSERT IGNORE share-locks an existing row, so reclaiming it deadlocks concurrent transactions on the
        // S -> X upgrade. This no-op update takes the exclusive lock up front, at every isolation level.
        const insert = await db.query(`INSERT INTO ${table}
          (scope, operation, idempotency_key, status, claim_token, input_hash, created_at_ms, lease_expires_at_ms)
          VALUES (?, ?, ?, 'in_progress', ?, ?, ?, ?)
          ON DUPLICATE KEY UPDATE claim_token = ${table}.claim_token`, [...key, ...fields]);
        const { rows } = await db.query(`SELECT * FROM ${table} WHERE ${KEY} FOR SHARE`, key);
        // Drivers with CLIENT_FOUND_ROWS report one row for a duplicate too, so confirm the row is this claim.
        // That relies on each attempt having its own claim token.
        if (insert.affectedRows === 1 && rows[0]?.["status"] === "in_progress" && rows[0]["claim_token"] === claimToken &&
            rows[0]["input_hash"] === inputHash && Number(rows[0]["created_at_ms"]) === now) return { outcome: "claimed" };
        if (!rows[0]) continue;
        const prior = sqlClaimRecord(rows[0], now);
        if (prior.outcome !== "existing" || prior.record.replayUnavailable ||
            (prior.record.retainUntilMs ?? prior.record.expiresAtMs) > now) {
          return prior;
        }
        const replace = await db.query(`UPDATE ${table} SET status = 'in_progress', claim_token = ?, input_hash = ?,
          created_at_ms = ?, lease_expires_at_ms = ?, receipt_json = NULL, completed_at_ms = NULL,
          expires_at_ms = NULL, retain_until_ms = NULL WHERE ${KEY} AND ${EXPIRED}`, [...fields, ...key, now]);
        if (replace.affectedRows === 1) return { outcome: "claimed" };
      }
      throw new WriteSafetyError("store_error", "MySQL claim contended repeatedly.");
    },

    async complete(input) {
      const retain = retention(input.ttlMs, input.spentKeyRetentionMs);
      const owned = [...keyOf(input), input.claimToken];
      const db = await resolve();
      const now = await clock(db, input.nowMs);
      const result = await db.query(`UPDATE ${table} SET ${finish} WHERE ${OWNED}`,
        [serializeReceipt(input.receipt, input.replayUnavailable), now, now + input.ttlMs,
          deadline(now, retain, "spentKeyRetentionMs"), ...owned]);
      if (result.affectedRows) return { updated: true };
      const prior = await db.query(`SELECT 1 FROM ${table} WHERE ${KEY}
        AND status = 'succeeded' AND CAST(claim_token AS BINARY) = ? FOR SHARE`, owned);
      return { updated: prior.rows.length > 0 };
    },

    async release(input) {
      const result = await (await resolve()).query(`DELETE FROM ${table} WHERE ${OWNED}`, [...keyOf(input), input.claimToken]);
      return { released: result.affectedRows > 0 };
    },

    async extendLease(input) {
      const db = await resolve();
      const now = await clock(db, input.nowMs);
      const where = OWNED + " AND lease_expires_at_ms > ?";
      const params = [...keyOf(input), input.claimToken, now];
      const result = await db.query(`UPDATE ${table} SET lease_expires_at_ms = GREATEST(lease_expires_at_ms, ?)
        WHERE ${where}`, [deadline(now, input.leaseMs, "leaseMs"), ...params]);
      // Drivers without CLIENT_FOUND_ROWS report zero for a live, already longer lease.
      return result.affectedRows > 0 || (await db.query(`SELECT 1 FROM ${table} WHERE ${where} FOR SHARE`, params)).rows.length > 0;
    },

    async purgeExpired(beforeMs) {
      const db = await resolve();
      const result = await db.query(`DELETE FROM ${table} WHERE ${EXPIRED}`, [timestamp(beforeMs, "beforeMs")]);
      return result.affectedRows;
    },

    async listStuck(options = {}) {
      const limit = parseStuckLimit(options.limit);
      const after = parseStuckCursor(options.cursor);
      const db = await resolve();
      const params: Parameter[] = [await clock(db, options.nowMs)];
      let where = STUCK;
      if (options.scope !== undefined) { where += " AND scope = ?"; params.push(options.scope); }
      if (options.operation !== undefined) { where += " AND operation = ?"; params.push(options.operation); }
      if (after) { where += ` AND (${ORDER}) > (?, ?, ?, ?)`; params.push(...after); }
      const { rows } = await db.query(`SELECT scope, operation, idempotency_key, status, input_hash,
        created_at_ms, completed_at_ms, lease_expires_at_ms, claim_token FROM ${table}
        WHERE ${where} ORDER BY ${ORDER} LIMIT ${limit}`, params);
      return rows.map(sqlStuckRecord);
    },

    async reconcile(input) {
      const { ttlMs, retainMs } = validateReconcile(input);
      const db = await resolve();
      const now = await clock(db, input.nowMs);
      const where = `${KEY} AND CAST(input_hash AS BINARY) = ? AND ${STUCK} AND ${REVISION} = ?`;
      const params = [...keyOf(input), input.inputHash, now, input.revision];
      const result = input.action === "release"
        ? await db.query(`DELETE FROM ${table} WHERE ${where}`, params)
        : await db.query(`UPDATE ${table} SET ${finish}, claim_token = NULL WHERE ${where}`,
          [serializeReceipt(input.receipt), now, now + ttlMs, deadline(now, retainMs, "spentKeyRetentionMs"), ...params]);
      return { updated: result.affectedRows > 0 };
    },
  };
}
