import type { StoreKey, WriteStore } from "../types.ts";
export { REDIS_CLAIM_LUA, REDIS_COMPLETE_LUA, REDIS_EXTEND_LEASE_LUA, REDIS_RELEASE_LUA } from "./redis-script.ts";
/** Adapt node-redis with eval(script, { keys, arguments: args }). */
export interface RedisEvalClient {
    eval(script: string, keys: string[], args: string[]): Promise<unknown>;
}
export interface RedisStoreOptions {
    client: RedisEvalClient;
    keyPrefix?: string;
}
export declare function buildRedisStoreKey(prefix: string, key: StoreKey): string;
export declare function createRedisStore(options: RedisStoreOptions): WriteStore;
