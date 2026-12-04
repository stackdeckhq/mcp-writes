import type { WriteStore } from "../types.ts";
export interface PostgresQueryResult<Row = Record<string, unknown>> {
    rows: Row[];
    rowCount?: number | null;
}
export interface PostgresQueryClient {
    query(text: string, values?: unknown[]): Promise<PostgresQueryResult>;
}
export interface PostgresStoreOptions {
    client: PostgresQueryClient;
    tableName?: string;
}
export interface PostgresWriteStore extends WriteStore {
    init(): Promise<void>;
    readonly schemaSql: string;
    purgeExpired(beforeMs: number): Promise<number>;
}
export declare function postgresSchemaSql(tableName?: string): string;
export declare const POSTGRES_SCHEMA_SQL: string;
/** Atomic claims using PostgreSQL row locks under READ COMMITTED. */
export declare function createPostgresStore(options: PostgresStoreOptions): PostgresWriteStore;
