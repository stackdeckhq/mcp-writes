import type { StoreKey, WriteStore } from "../types.ts";
export { REDIS_CLAIM_LUA, REDIS_COMPLETE_LUA, REDIS_EXTEND_LEASE_LUA, REDIS_RELEASE_LUA } from "./redis-script.ts";
/** Adapt node-redis with nodeRedisClient(redis) or ioredis with ioRedisClient(redis). */
export interface RedisEvalClient {
    eval(script: string, keys: string[], args: string[]): Promise<unknown>;
}
/** Minimal shape of a node-redis client's eval method. */
export interface NodeRedisLike {
    eval(script: string, options: {
        keys: string[];
        arguments: string[];
    }): Promise<unknown>;
}
/** Minimal shape of an ioredis client's eval method. */
export interface IoRedisLike {
    eval(script: string, numkeys: number, ...args: string[]): Promise<unknown>;
}
/** Wrap a node-redis client for createRedisStore. */
export declare function nodeRedisClient(client: NodeRedisLike): RedisEvalClient;
/** Wrap an ioredis client for createRedisStore. */
export declare function ioRedisClient(client: IoRedisLike): RedisEvalClient;
export interface RedisStoreOptions {
    client: RedisEvalClient;
    keyPrefix?: string;
}
export declare function buildRedisStoreKey(prefix: string, key: StoreKey): string;
export declare function createRedisStore(options: RedisStoreOptions): WriteStore;
