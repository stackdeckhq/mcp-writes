import type { ReconcilableWriteStore } from "../types.ts";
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
export declare function mysql2Client(source: {
    execute: TupleQuery;
} | {
    query: TupleQuery;
}): MysqlQueryClient;
export declare function mysqlSchemaSql(tableName?: string, schemaName?: string): string;
export declare const MYSQL_SCHEMA_SQL: string;
export declare function createMysqlStore({ client, tableName, schemaName }: MysqlStoreOptions): MysqlWriteStore;
export {};
