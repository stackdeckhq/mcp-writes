import { WriteSafetyError } from "../errors.ts";
import { DEFAULT_SPENT_KEY_RETENTION_MS, deadline, retention, timestamp } from "../time.ts";
import type { ClaimResult, ListStuckOptions, ReconcilableWriteStore, ReconcileInput, StoreKey } from "../types.ts";
import { parseStuckCursor, parseStuckLimit, serializeReceipt, sqlClaimRecord, sqlStuckRecord, validateReconcile } from "./sql-record.ts";

const TABLE_NAME_PATTERN = /^[a-z_][a-z0-9_]{0,62}(?![\s\S])/;
const DEFAULT_TABLE_NAME = "mcp_write_receipts";
const STUCK_FIELDS = "scope, operation, idempotency_key, status, input_hash, created_at_ms, completed_at_ms, lease_expires_at_ms, claim_token";
const STUCK_ORDER = "created_at_ms, scope COLLATE BINARY, operation COLLATE BINARY, idempotency_key COLLATE BINARY";

export type SqliteParam = string | number | bigint | Uint8Array | null;

export interface SqliteRunResult {
  changes: number | bigint;
}

export interface SqliteStatementLike {
  all(...params: SqliteParam[]): Record<string, unknown>[];
  get(...params: SqliteParam[]): Record<string, unknown> | undefined;
  run(...params: SqliteParam[]): SqliteRunResult;
}

/** Matches Node's DatabaseSync and better-sqlite3. */
export interface SqliteDatabaseLike {
  readonly inTransaction?: boolean;
  exec(sql: string): unknown;
  prepare(sql: string): SqliteStatementLike;
}

export interface SqliteStoreOptions {
  db: SqliteDatabaseLike;
  tableName?: string;
}

export interface SqliteWriteStore extends ReconcilableWriteStore {
  init(): void;
  readonly schemaSql: string;
  purgeExpired(beforeMs: number): number;
}

export function sqliteSchemaSql(tableName = DEFAULT_TABLE_NAME): string {
  if (!TABLE_NAME_PATTERN.test(tableName)) {
    throw new WriteSafetyError("validation", "Invalid SQLite tableName.", { details: { field: "tableName" } });
  }
  return `CREATE TABLE IF NOT EXISTS ${tableName} (
  scope TEXT NOT NULL,
  operation TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('in_progress', 'succeeded')),
  claim_token TEXT,
  input_hash TEXT NOT NULL,
  receipt_json TEXT,
  created_at_ms INTEGER NOT NULL,
  completed_at_ms INTEGER,
  lease_expires_at_ms INTEGER,
  expires_at_ms INTEGER,
  retain_until_ms INTEGER,
  PRIMARY KEY (scope, operation, idempotency_key)
);
CREATE INDEX IF NOT EXISTS ${tableName}_expires_at_idx ON ${tableName}(expires_at_ms);
CREATE INDEX IF NOT EXISTS ${tableName}_retain_until_idx ON ${tableName}(retain_until_ms);
CREATE INDEX IF NOT EXISTS ${tableName}_stuck_idx ON ${tableName} (${STUCK_ORDER}) WHERE receipt_json IS NULL;`;
}

export const SQLITE_SCHEMA_SQL = sqliteSchemaSql();

function keyParams(key: StoreKey): [string, string, string] {
  return [key.scope, key.operation, key.idempotencyKey];
}

export function createSqliteStore(options: SqliteStoreOptions): SqliteWriteStore {
  const table = options.tableName ?? DEFAULT_TABLE_NAME;
  const schemaSql = sqliteSchemaSql(table);
  const { db } = options;
  const keyWhere = "scope = ? AND operation = ? AND idempotency_key = ?";
  const ownedWhere = `${keyWhere} AND status = 'in_progress' AND claim_token = ?`;

  function transaction<T>(fn: () => T): T {
    if (db.inTransaction) {
      throw new WriteSafetyError("store_error", "SQLite write store requires a connection outside application transactions.");
    }
    try {
      db.exec("BEGIN IMMEDIATE");
    } catch (cause) {
      throw new WriteSafetyError("store_error", "SQLite write store could not start its transaction.", { cause });
    }
    try {
      const value = fn();
      db.exec("COMMIT");
      return value;
    } catch (err) {
      try {
        db.exec("ROLLBACK");
      } catch {
        // Preserve the original failure.
      }
      throw err;
    }
  }

  return {
    schemaSql,

    init(): void {
      transaction(() => {
        const split = schemaSql.indexOf(";") + 1;
        db.exec(schemaSql.slice(0, split));
        const column = db.prepare(`SELECT name FROM pragma_table_info('${table}') WHERE name = 'retain_until_ms'`).get();
        if (!column) db.exec(`ALTER TABLE ${table} ADD COLUMN retain_until_ms INTEGER`);
        db.exec(`UPDATE ${table} SET retain_until_ms = MAX(expires_at_ms, completed_at_ms + ${DEFAULT_SPENT_KEY_RETENTION_MS})
          WHERE status = 'succeeded' AND retain_until_ms IS NULL`);
        db.exec(schemaSql.slice(split));
      });
    },

    claim(input): Promise<ClaimResult> {
      const key = keyParams(input);
      return Promise.resolve().then(() => transaction(() => {
        const now = timestamp(input.nowMs ?? Date.now());
        const lease = deadline(now, input.leaseMs, "leaseMs");
        const row = db.prepare(`SELECT * FROM ${table} WHERE ${keyWhere}`).get(...key);
        if (row) {
          const existing = sqlClaimRecord(row, now);
          if (existing.outcome !== "existing" || existing.record.replayUnavailable ||
              now < (existing.record.retainUntilMs ?? existing.record.expiresAtMs)) return existing;
          db.prepare(`DELETE FROM ${table} WHERE ${keyWhere}`).run(...key);
        }
        db.prepare(`INSERT INTO ${table} (scope, operation, idempotency_key, status, claim_token,
          input_hash, created_at_ms, lease_expires_at_ms) VALUES (?, ?, ?, 'in_progress', ?, ?, ?, ?)`)
          .run(...key, input.claimToken, input.inputHash, now, lease);
        return { outcome: "claimed" };
      }));
    },

    complete(input) {
      const key = keyParams(input);
      return Promise.resolve().then(() => transaction(() => {
        const now = timestamp(input.nowMs ?? Date.now());
        const expires = deadline(now, input.ttlMs, "ttlMs");
        const retainUntil = deadline(now, retention(input.ttlMs, input.spentKeyRetentionMs), "spentKeyRetentionMs");
        const receipt = serializeReceipt(input.receipt, input.replayUnavailable);
        const changed = db.prepare(`UPDATE ${table} SET status = 'succeeded', receipt_json = ?,
          completed_at_ms = ?, expires_at_ms = ?, retain_until_ms = ?, lease_expires_at_ms = NULL
          WHERE ${ownedWhere}`).run(receipt, now, expires, retainUntil, ...key, input.claimToken);
        if (Number(changed.changes) > 0) return { updated: true };
        const record = db.prepare(`SELECT 1 FROM ${table} WHERE ${keyWhere} AND status = 'succeeded' AND claim_token = ?`)
          .get(...key, input.claimToken);
        return { updated: record !== undefined };
      }));
    },

    release(input) {
      return Promise.resolve().then(() => transaction(() => {
        const changed = db.prepare(`DELETE FROM ${table} WHERE ${ownedWhere}`).run(...keyParams(input), input.claimToken);
        return { released: Number(changed.changes) > 0 };
      }));
    },

    extendLease(input) {
      return Promise.resolve().then(() => transaction(() => {
        const now = timestamp(input.nowMs ?? Date.now());
        const expires = deadline(now, input.leaseMs, "leaseMs");
        const changed = db.prepare(`UPDATE ${table} SET lease_expires_at_ms = MAX(lease_expires_at_ms, ?)
          WHERE ${ownedWhere} AND lease_expires_at_ms > ?`).run(expires, ...keyParams(input), input.claimToken, now);
        return Number(changed.changes) > 0;
      }));
    },

    purgeExpired(beforeMs) {
      const changed = transaction(() => db.prepare(`DELETE FROM ${table} WHERE status = 'succeeded' AND receipt_json IS NOT NULL AND retain_until_ms <= ?`)
        .run(timestamp(beforeMs, "beforeMs")));
      return Number(changed.changes);
    },

    listStuck(options: ListStuckOptions = {}) {
      const now = timestamp(options.nowMs ?? Date.now());
      const limit = parseStuckLimit(options.limit);
      const after = parseStuckCursor(options.cursor);
      return Promise.resolve().then(() => transaction(() => {
        const clauses = ["receipt_json IS NULL AND ((status = 'in_progress' AND lease_expires_at_ms <= ?) OR (status = 'succeeded' AND receipt_json IS NULL))"];
        const params: SqliteParam[] = [now];
        if (options.scope !== undefined) {
          clauses.push("scope = ?");
          params.push(options.scope);
        }
        if (options.operation !== undefined) {
          clauses.push("operation = ?");
          params.push(options.operation);
        }
        if (after !== undefined) {
          clauses.push(`(${STUCK_ORDER}) > (?, ?, ?, ?)`);
          params.push(...after);
        }
        params.push(limit);
        const rows = db.prepare(`SELECT ${STUCK_FIELDS} FROM ${table}
          WHERE ${clauses.join(" AND ")} ORDER BY ${STUCK_ORDER} LIMIT ?`).all(...params);
        return rows.map((row) => sqlStuckRecord(row));
      }));
    },

    reconcile(input: ReconcileInput) {
      const key = keyParams(input);
      const stuckWhere = `${keyWhere} AND input_hash = ? AND ((status = 'in_progress' AND lease_expires_at_ms <= ?) OR (status = 'succeeded' AND receipt_json IS NULL))`;
      return Promise.resolve().then(() => transaction(() => {
        const { now, ttlMs, retainMs } = validateReconcile(input);
        const row = db.prepare(`SELECT ${STUCK_FIELDS} FROM ${table} WHERE ${stuckWhere}`).get(...key, input.inputHash, now);
        if (!row || sqlStuckRecord(row).revision !== input.revision) return { updated: false };
        // BEGIN IMMEDIATE holds the write lock from the revision check through the mutation.
        if (input.action === "release") {
          const changed = db.prepare(`DELETE FROM ${table} WHERE ${keyWhere}`).run(...key);
          return { updated: Number(changed.changes) > 0 };
        }
        const expires = deadline(now, ttlMs, "ttlMs");
        const retainUntil = deadline(now, retainMs, "spentKeyRetentionMs");
        const receipt = serializeReceipt(input.receipt, false);
        const changed = db.prepare(`UPDATE ${table} SET status = 'succeeded', claim_token = NULL, receipt_json = ?,
          completed_at_ms = ?, expires_at_ms = ?, retain_until_ms = ?, lease_expires_at_ms = NULL
          WHERE ${keyWhere}`).run(receipt, now, expires, retainUntil, ...key);
        return { updated: Number(changed.changes) > 0 };
      }));
    },
  };
}
