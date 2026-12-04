/**
 * Reproducible concurrency stress proof and guard overhead benchmark.
 *
 * Runs Memory and WAL SQLite out of the box. Set MCP_WRITES_POSTGRES_URL
 * and/or MCP_WRITES_REDIS_URL to include live PostgreSQL and Redis stores.
 *
 * Run: pnpm bench
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { arch, platform, tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";
import { Pool } from "pg";
import { createClient } from "redis";
import { PreEffectError, WriteSafetyError, createWriteGuard } from "../src/index.ts";
import type { WriteStore } from "../src/index.ts";
import { createMemoryStore } from "../src/stores/memory.ts";
import { createPostgresStore } from "../src/stores/postgres.ts";
import { createRedisStore, nodeRedisClient } from "../src/stores/redis.ts";
import { createSqliteStore } from "../src/stores/sqlite.ts";

const IN_FLIGHT_DUPLICATES = 99;
const POST_COMMIT_REPLAYS = 100;
const CONFLICT_WAVE = 20;
const WARMUP_RUNS = 50;
const LATENCY_RUNS = 500;

interface BenchRow {
  store: string;
  inFlightBlocked: number;
  postCommitReplays: number;
  handlerRuns: number;
  conflictsBlocked: number;
  leakedLocks: number;
  freshP50Ms: number;
  freshP95Ms: number;
  replayP50Ms: number;
  replayP95Ms: number;
}

function percentile(sorted: readonly number[], p: number): number {
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[Math.max(0, index)] ?? 0;
}

function formatMs(ms: number): string {
  return ms < 1 ? `${ms.toFixed(3)} ms` : `${ms.toFixed(2)} ms`;
}

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

async function benchStore(label: string, store: WriteStore): Promise<BenchRow> {
  const guard = createWriteGuard({ store });
  const scope = `bench_${randomUUID()}`;
  const operation = "invoices.refund";
  const key = "refund-inv-42";
  const input = { invoiceId: "inv_42", amountCents: 2500 };

  let handlerRuns = 0;
  const ownerStarted = deferred();
  const releaseOwner = deferred();

  // 1. Start the owner write and hold it open while 99 concurrent duplicates arrive.
  const ownerPromise = guard.execute({
    scope,
    operation,
    idempotencyKey: key,
    input,
    handler: async ({ invoiceId, amountCents }) => {
      handlerRuns += 1;
      ownerStarted.resolve();
      await releaseOwner.promise;
      return { refundId: `re_${invoiceId}_1`, amountCents };
    },
  });
  await ownerStarted.promise;

  const inFlightWave = await Promise.allSettled(
    Array.from({ length: IN_FLIGHT_DUPLICATES }, () =>
      guard.execute({
        scope,
        operation,
        idempotencyKey: key,
        input,
        handler: () => {
          handlerRuns += 1;
          return { refundId: "re_should_never_run", amountCents: 2500 };
        },
      }),
    ),
  );
  let inFlightBlocked = 0;
  for (const outcome of inFlightWave) {
    assert.equal(outcome.status, "rejected", `${label}: in-flight duplicate must not succeed while owner holds lease`);
    assert.ok(outcome.reason instanceof WriteSafetyError);
    assert.equal(outcome.reason.code, "in_progress");
    inFlightBlocked += 1;
  }
  assert.equal(inFlightBlocked, IN_FLIGHT_DUPLICATES);
  assert.equal(handlerRuns, 1, `${label}: expected exactly 1 handler run while held`);

  releaseOwner.resolve();
  const ownerOutcome = await ownerPromise;
  assert.equal(ownerOutcome.dryRun, false);
  assert.equal(ownerOutcome.replay, false);
  assert.equal(ownerOutcome.result.refundId, "re_inv_42_1");

  // 2. 100 concurrent retries after completion must all replay with zero new executions.
  const replayWave = await Promise.all(
    Array.from({ length: POST_COMMIT_REPLAYS }, () =>
      guard.execute({
        scope,
        operation,
        idempotencyKey: key,
        input,
        handler: () => {
          handlerRuns += 1;
          return { refundId: "re_should_never_run", amountCents: 2500 };
        },
      }),
    ),
  );
  assert.equal(handlerRuns, 1, `${label}: handler ran during post-commit replay wave`);
  for (const outcome of replayWave) {
    assert.equal(outcome.dryRun, false);
    assert.equal(outcome.replay, true);
    assert.equal(outcome.result.refundId, "re_inv_42_1");
  }

  // 3. 20 concurrent calls reusing the key with a different payload must fail with conflict.
  const conflictWave = await Promise.allSettled(
    Array.from({ length: CONFLICT_WAVE }, () =>
      guard.execute({
        scope,
        operation,
        idempotencyKey: key,
        input: { invoiceId: "inv_42", amountCents: 9900 },
        handler: () => {
          handlerRuns += 1;
          return { refundId: "re_should_never_run", amountCents: 9900 };
        },
      }),
    ),
  );
  let conflictsBlocked = 0;
  for (const outcome of conflictWave) {
    assert.equal(outcome.status, "rejected");
    assert.ok(outcome.reason instanceof WriteSafetyError);
    assert.equal(outcome.reason.code, "conflict");
    conflictsBlocked += 1;
  }
  assert.equal(conflictsBlocked, CONFLICT_WAVE);
  assert.equal(handlerRuns, 1);

  // 4. A PreEffectError before side effects must release the lock so retry succeeds cleanly.
  const preEffectKey = "refund-pre-effect";
  let leakedLocks = 0;
  await assert.rejects(
    () =>
      guard.execute({
        scope,
        operation,
        idempotencyKey: preEffectKey,
        input,
        handler: () => {
          throw new PreEffectError("Billing API unreachable before write.");
        },
      }),
    PreEffectError,
  );
  try {
    const recovered = await guard.execute({
      scope,
      operation,
      idempotencyKey: preEffectKey,
      input,
      handler: () => ({ refundId: "re_recovered", amountCents: 2500 }),
    });
    assert.equal(recovered.dryRun, false);
    assert.equal(recovered.replay, false);
    assert.equal(recovered.result.refundId, "re_recovered");
  } catch {
    leakedLocks += 1;
  }
  assert.equal(leakedLocks, 0, `${label}: PreEffectError leaked a lock`);

  // 5. Overhead latency (guard + store round-trip with a no-op handler).
  for (let i = 0; i < WARMUP_RUNS; i += 1) {
    await guard.execute({
      scope,
      operation,
      idempotencyKey: `warmup-${i}`,
      input: { i },
      handler: () => ({ ok: true }),
    });
  }

  const freshSamples: number[] = [];
  for (let i = 0; i < LATENCY_RUNS; i += 1) {
    const start = performance.now();
    const res = await guard.execute({
      scope,
      operation,
      idempotencyKey: `fresh-${i}`,
      input: { i },
      handler: () => ({ ok: true }),
    });
    freshSamples.push(performance.now() - start);
    assert.equal(res.replay, false);
  }

  // Repeated reads of one completed key measure hot-path replay overhead.
  const replaySamples: number[] = [];
  for (let i = 0; i < LATENCY_RUNS; i += 1) {
    const start = performance.now();
    const res = await guard.execute({
      scope,
      operation,
      idempotencyKey: "fresh-0",
      input: { i: 0 },
      handler: () => ({ ok: true }),
    });
    replaySamples.push(performance.now() - start);
    assert.equal(res.replay, true);
  }

  freshSamples.sort((a, b) => a - b);
  replaySamples.sort((a, b) => a - b);

  return {
    store: label,
    inFlightBlocked,
    postCommitReplays: replayWave.length,
    handlerRuns,
    conflictsBlocked,
    leakedLocks,
    freshP50Ms: percentile(freshSamples, 50),
    freshP95Ms: percentile(freshSamples, 95),
    replayP50Ms: percentile(replaySamples, 50),
    replayP95Ms: percentile(replaySamples, 95),
  };
}

const rows: BenchRow[] = [];

// Memory
rows.push(await benchStore("Memory", createMemoryStore()));

// SQLite (WAL file in tmpdir)
const sqliteDir = mkdtempSync(join(tmpdir(), "mcp-writes-bench-"));
const sqliteDb = new DatabaseSync(join(sqliteDir, "bench.sqlite"));
try {
  sqliteDb.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 5000;");
  const sqliteStore = createSqliteStore({ db: sqliteDb });
  sqliteStore.init();
  rows.push(await benchStore("SQLite (WAL)", sqliteStore));
} finally {
  sqliteDb.close();
  rmSync(sqliteDir, { recursive: true, force: true });
}

// PostgreSQL (optional via MCP_WRITES_POSTGRES_URL)
const pgUrl = process.env["MCP_WRITES_POSTGRES_URL"];
if (pgUrl) {
  const pool = new Pool({ connectionString: pgUrl, max: 20 });
  const tableName = `mcp_writes_bench_${randomUUID().replaceAll("-", "")}`;
  try {
    const pgStore = createPostgresStore({ client: pool, tableName });
    await pgStore.init();
    rows.push(await benchStore("PostgreSQL", pgStore));
  } finally {
    try {
      await pool.query(`DROP TABLE IF EXISTS ${tableName}`);
    } finally {
      await pool.end();
    }
  }
}

// Redis (optional via MCP_WRITES_REDIS_URL)
const redisUrl = process.env["MCP_WRITES_REDIS_URL"];
if (redisUrl) {
  const client = createClient({ url: redisUrl });
  const keyPrefix = `mcp-writes-bench:${randomUUID()}:`;
  await client.connect();
  try {
    const redisStore = createRedisStore({
      client: nodeRedisClient(client),
      keyPrefix,
    });
    rows.push(await benchStore("Redis", redisStore));
  } finally {
    try {
      let cursor = "0";
      do {
        const reply = await client.scan(cursor, { MATCH: `${keyPrefix}*`, COUNT: 200 });
        cursor = reply.cursor;
        if (reply.keys.length > 0) await client.del(reply.keys);
      } while (cursor !== "0");
    } finally {
      await client.quit();
    }
  }
}

console.log(`mcp-writes stress & overhead benchmark (Node ${process.version}, ${platform()} ${arch()})`);
console.log(
  `Stress: 1 owner write + ${IN_FLIGHT_DUPLICATES} in-flight duplicates + ${POST_COMMIT_REPLAYS} post-commit replays, ${CONFLICT_WAVE} conflict probes, ${LATENCY_RUNS} latency iterations (repeated reads of one key for replay).\n`,
);
console.log("| Store | In-flight blocked | Post-commit replays | Handler runs | Conflicts blocked | Leaked locks | Fresh write p50 / p95 | Single-key replay p50 / p95 |");
console.log("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
for (const row of rows) {
  console.log(
    `| ${row.store} | ${row.inFlightBlocked}/${IN_FLIGHT_DUPLICATES} | ${row.postCommitReplays}/${POST_COMMIT_REPLAYS} | ${row.handlerRuns} | ${row.conflictsBlocked}/${CONFLICT_WAVE} | ${row.leakedLocks} | ${formatMs(row.freshP50Ms)} / ${formatMs(row.freshP95Ms)} | ${formatMs(row.replayP50Ms)} / ${formatMs(row.replayP95Ms)} |`,
  );
}
