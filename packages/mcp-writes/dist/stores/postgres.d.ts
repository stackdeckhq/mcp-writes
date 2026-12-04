import type { ReconcilableWriteStore } from "../types.ts";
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
export declare function postgresSchemaSql(tableName?: string, schemaName?: string): string;
export declare const POSTGRES_SCHEMA_SQL: string;
/** Atomic claims using PostgreSQL row locks under READ COMMITTED. */
export declare function createPostgresStore(options: PostgresStoreOptions): PostgresWriteStore;
