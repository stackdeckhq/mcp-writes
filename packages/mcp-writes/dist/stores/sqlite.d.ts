import type { ReconcilableWriteStore } from "../types.ts";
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
export declare function sqliteSchemaSql(tableName?: string): string;
export declare const SQLITE_SCHEMA_SQL: string;
export declare function createSqliteStore(options: SqliteStoreOptions): SqliteWriteStore;
