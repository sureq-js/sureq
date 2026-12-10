// Postgres store benchmarks: claim throughput, add by batch size, claim latency under not-yet-due delayed rows, renew
// load, batch settlement, what the jobs_changed and jobs_claim_lifo indexes cost, and what cluster events cost: write
// throughput with event publishing on and off, and how many events one subscriber takes in. Prints a Markdown table.
//
//   SUREQ_PG_URL=postgresql://... npx tsx packages/postgres/bench/pg.ts [--delayed 1000000] [--only events]
//
// Without SUREQ_PG_URL it starts a throwaway embedded Postgres and removes it afterwards. Every run works in schemas of
// its own (sq_bench_*), dropped at the end. --delayed sets the not-yet-due delayed rows of the latency run (default
// 100 000; 1 000 000 for a CI-sized run). --only runs the named groups only (comma-separated): claim, add, delayed,
// renew, settle, indexes, unanalyzed, events. Every group except events runs its stores with event publishing off, as
// before events existed; the events group measures publishing off against on.
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { cpus, tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import pg from 'pg';
import { Queue, type JobRecord, type NewJob, type Scope } from '@sureq/core';
import { PostgresStore, migrate } from '../src/index.js';
import { channelName } from '../src/sql/ident.js';

const { values: args } = parseArgs({ options: { delayed: { type: 'string', default: '100000' }, only: { type: 'string' } } });
const DELAYED = Number(args.delayed);
const POOL_MAX = 20;

type Row = { bench: string; result: string; notes: string };
const rows: Row[] = [];
const report = (bench: string, result: string, notes = ''): void => {
  rows.push({ bench, result, notes });
  console.error(`  ${bench}: ${result}${notes ? ` (${notes})` : ''}`);
};

const quantile = (xs: number[], p: number): number => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor(xs.length * p))] ?? NaN;
const median = (xs: number[]): number => quantile(xs, 0.5);
const fmt = (n: number, digits = 0): string => n.toLocaleString('en-US', { maximumFractionDigits: digits, minimumFractionDigits: digits });
const ms = (n: number): string => `${fmt(n, 2)} ms`;

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      const port = typeof address === 'object' && address ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

/** SUREQ_PG_URL, or a throwaway embedded server; the returned function stops and removes the latter. */
async function server(): Promise<{ url: string; source: string; stop: () => Promise<void> }> {
  const external = process.env['SUREQ_PG_URL'];
  if (external) return { url: external, source: 'SUREQ_PG_URL', stop: async () => {} };
  const { default: EmbeddedPostgres } = await import('embedded-postgres');
  const dir = await mkdtemp(join(tmpdir(), 'sureq-pg-bench-'));
  const port = await freePort();
  const pgServer = new EmbeddedPostgres({
    databaseDir: join(dir, 'data'), user: 'postgres', password: 'postgres', port, persistent: false, onLog: () => {}, onError: () => {},
  });
  const stop = async (): Promise<void> => {
    try {
      await pgServer.stop();
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  };
  try {
    await pgServer.initialise();
    await pgServer.start();
  } catch (error) {
    await stop().catch(() => {});
    throw error;
  }
  return { url: `postgresql://postgres:postgres@127.0.0.1:${port}/postgres`, source: 'embedded (default settings)', stop };
}

/** A store on a fresh schema of its own, with a pool that counts claim statements. */
interface Bench {
  store: PostgresStore;
  pool: pg.Pool;
  schema: string;
  claimStatements: () => number;
  done: () => Promise<void>;
}

async function bench(url: string, o: { withoutOptionalIndexes?: boolean; publish?: boolean } = {}): Promise<Bench> {
  const schema = `sq_bench_${randomBytes(4).toString('hex')}`;
  const pool = new pg.Pool({ connectionString: url, max: POOL_MAX, options: '-c statement_timeout=120000' });
  await migrate({ pool, schema });
  if (o.withoutOptionalIndexes) await pool.query(`DROP INDEX "${schema}".jobs_changed, "${schema}".jobs_claim_lifo`);
  // every claim statement carries the `pick` CTE; more statements than claim calls means a claim looked again
  let claims = 0;
  const original = pool.query.bind(pool) as (...a: unknown[]) => Promise<unknown>;
  (pool as unknown as { query: (...a: unknown[]) => Promise<unknown> }).query = (...a: unknown[]) => {
    if (typeof a[0] === 'string' && a[0].includes('pick AS MATERIALIZED')) claims++;
    return original(...a);
  };
  const store = new PostgresStore({ pool, schema, listen: false, wakeCoalesceMs: 0 });
  await store.open({ publish: o.publish ?? false, podId: 'bench' });
  return {
    store,
    pool,
    schema,
    claimStatements: () => claims,
    done: async () => {
      await store.close();
      await original(`DROP SCHEMA "${schema}" CASCADE`);
      await pool.end();
    },
  };
}

const scope = (): Scope => ({ namespace: `bench-${randomUUID().slice(0, 8)}`, queue: 'q' });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{"n":1}', formatVersion: 1, maxAttempts: 3, ...over });

async function seed(store: PostgresStore, sc: Scope, n: number, over: Partial<NewJob> = {}): Promise<void> {
  for (let at = 0; at < n; at += 1000) {
    const out = await store.add(sc, Array.from({ length: Math.min(1000, n - at) }, () => job(over)));
    if (out.some((r) => r.status !== 'added')) throw new Error('seed: a job was not added');
  }
}

/**
 * Fresh statistics for the jobs table. Until the first ANALYZE (autovacuum's, a minute or so after a burst) the planner
 * knows nothing of a new table's rows, and the id lookups of add and the fenced writes scan the whole queue; the runs
 * below measure the steady state, after it, except the one that says otherwise.
 */
async function analyze(b: Bench): Promise<void> {
  await b.pool.query(`ANALYZE "${b.schema}".jobs`);
}

const req = (limit: number, workerId = 'w') => ({ workerId, limit, leaseMs: 60_000, claimId: randomUUID(), history: false as const });

async function completeAll(store: PostgresStore, sc: Scope, jobs: JobRecord[]): Promise<void> {
  for (const j of jobs) {
    const r = await store.complete(sc, { id: j.id, token: j.token, result: null });
    if (!r.ok) throw new Error(`complete refused: ${r.reason}`);
  }
}

/** N workers claim `limit` at a time and complete each job, until the queue is empty. */
async function drain(b: Bench, sc: Scope, workers: number, limit: number, total: number) {
  const tokens: number[] = [];
  let calls = 0;
  let empty = 0;
  let short = 0;
  const before = b.claimStatements();
  const t0 = performance.now();
  let taken = 0;
  await Promise.all(Array.from({ length: workers }, async (_, w) => {
    for (;;) {
      const res = await b.store.claim(sc, req(limit, `w${w}`));
      calls++;
      const got = res.jobs.length;
      if (got === 0) {
        if (taken >= total) return;
        empty++;
        continue;
      }
      taken += got;
      // fewer than asked while at least a full claim per worker was still waiting
      if (got < limit && total - taken + got >= workers * limit) short++;
      tokens.push(...res.jobs.map((j) => j.token));
      await completeAll(b.store, sc, res.jobs);
    }
  }));
  const seconds = (performance.now() - t0) / 1000;
  if (tokens.length !== total || new Set(tokens).size !== total) throw new Error(`drain: ${tokens.length} tokens for ${total} jobs`);
  return { jobsPerSec: total / seconds, calls, empty, short, retries: b.claimStatements() - before - calls };
}

async function claimThroughput(url: string): Promise<void> {
  const TOTAL = 10_000;
  for (const workers of [1, 4, 16]) {
    const b = await bench(url);
    const sc = scope();
    await seed(b.store, sc, TOTAL);
    await analyze(b);
    const r = await drain(b, sc, workers, 10, TOTAL);
    report(`1. claim + complete, ${workers} worker${workers > 1 ? 's' : ''}, limit 10`, `${fmt(r.jobsPerSec)} jobs/s`,
      `${TOTAL} waiting; ${r.calls} claims, ${r.short} short, ${r.empty} empty, ${r.retries} looked again; tokens unique`);
    await b.done();
  }
  // half waiting, half due delayed: each source locks up to `limit` rows, so a claim may hold twice what it takes
  const b = await bench(url);
  const sc = scope();
  await seed(b.store, sc, TOTAL / 2);
  await seed(b.store, sc, TOTAL / 2, { delayMs: 1 });
  await analyze(b);
  await new Promise((resolve) => setTimeout(resolve, 20));
  const r = await drain(b, sc, 16, 10, TOTAL);
  report('1. claim + complete, 16 workers, limit 10, half due delayed', `${fmt(r.jobsPerSec)} jobs/s`,
    `${r.calls} claims, ${r.short} short, ${r.empty} empty, ${r.retries} looked again`);
  await b.done();
}

async function addThroughput(url: string): Promise<void> {
  const sizes: Array<[number, number]> = [[1, 3_000], [10, 20_000], [100, 50_000], [1000, 50_000]];
  for (const [batch, total] of sizes) {
    const b = await bench(url);
    const sc = scope();
    // a queue that already has jobs, with statistics, as in steady state
    await seed(b.store, sc, 10_000);
    await analyze(b);
    const lat: number[] = [];
    const t0 = performance.now();
    for (let at = 0; at < total; at += batch) {
      const s = performance.now();
      await b.store.add(sc, Array.from({ length: batch }, () => job()));
      lat.push(performance.now() - s);
    }
    const seconds = (performance.now() - t0) / 1000;
    report(`2. add, batch ${batch}`, `${fmt(total / seconds)} rows/s`, `${fmt(lat.length / seconds)} calls/s, p50 ${ms(median(lat))}, p99 ${ms(quantile(lat, 0.99))}; ${fmt(total)} rows onto 10,000, one producer`);
    await b.done();
  }
}

/** Claim(1) + complete latency, with and without `delayed` not-yet-due rows in the same queue. */
async function delayedLatency(url: string): Promise<void> {
  const CALLS = 1000;
  const b = await bench(url);
  const sc = scope();
  const sample = async (): Promise<number[]> => {
    await seed(b.store, sc, CALLS);
    await b.pool.query(`ANALYZE "${b.schema}".jobs`);
    const lat: number[] = [];
    for (let i = 0; i < CALLS; i++) {
      const s = performance.now();
      const res = await b.store.claim(sc, req(1));
      lat.push(performance.now() - s);
      if (res.jobs.length !== 1) throw new Error('delayed latency: claim took nothing');
      await completeAll(b.store, sc, res.jobs);
    }
    return lat;
  };
  const without = await sample();
  const t0 = performance.now();
  await seed(b.store, sc, DELAYED, { delayMs: 86_400_000 });
  const seedSeconds = (performance.now() - t0) / 1000;
  const withRows = await sample();
  report('4. claim(1) latency, no delayed rows', `p50 ${ms(median(without))}, p99 ${ms(quantile(without, 0.99))}`, `${CALLS} claims`);
  report(`4. claim(1) latency, ${fmt(DELAYED)} not-yet-due delayed rows`, `p50 ${ms(median(withRows))}, p99 ${ms(quantile(withRows, 0.99))}`,
    `${CALLS} claims; delayed rows added in ${fmt(seedSeconds, 1)} s${DELAYED < 1_000_000 ? '; a local-sized run (the target is 1M: --delayed 1000000)' : ''}`);
  await b.done();
}

/** 10k active jobs, each renewed once per pass, `POOL_MAX` renews in flight. */
async function renewLoad(url: string): Promise<void> {
  const ACTIVE = 10_000;
  const b = await bench(url);
  const sc = scope();
  await seed(b.store, sc, ACTIVE);
  await analyze(b);
  const held: JobRecord[] = [];
  while (held.length < ACTIVE) held.push(...(await b.store.claim(sc, req(1000))).jobs);
  const passes: number[] = [];
  const lat: number[] = [];
  for (let pass = 0; pass < 3; pass++) {
    const t0 = performance.now();
    let next = 0;
    await Promise.all(Array.from({ length: POOL_MAX }, async () => {
      while (next < held.length) {
        const j = held[next++]!;
        const s = performance.now();
        const r = await b.store.renew(sc, { id: j.id, token: j.token, leaseMs: 60_000 });
        lat.push(performance.now() - s);
        if (!r.ok) throw new Error(`renew refused: ${r.reason}`);
      }
    }));
    passes.push(performance.now() - t0);
  }
  const pass = median(passes);
  report(`6. renew, ${fmt(ACTIVE)} active jobs`, `${fmt(ACTIVE / (pass / 1000))} renews/s`,
    `one pass of all ${fmt(ACTIVE)} in ${fmt(pass)} ms (${POOL_MAX} in flight), p50 ${ms(median(lat))}, p99 ${ms(quantile(lat, 0.99))}; renewing at leaseDuration / 3 keeps up while the lease is over ${fmt((pass * 3) / 1000, 1)} s`);
  await b.done();
}

/** A claim of 100 settled by 100 fenced completes, one after another or all at once, against one UPDATE of 100 rows. */
async function batchSettlement(url: string): Promise<void> {
  const REPS = 20;
  const b = await bench(url);
  const sc = scope();
  await seed(b.store, sc, REPS * 100 * 3);
  await analyze(b);
  const claim100 = async (): Promise<JobRecord[]> => (await b.store.claim(sc, req(100))).jobs;
  const time = async (fn: (jobs: JobRecord[]) => Promise<unknown>): Promise<number> => {
    const out: number[] = [];
    for (let i = 0; i < REPS; i++) {
      const jobs = await claim100();
      const s = performance.now();
      await fn(jobs);
      out.push(performance.now() - s);
    }
    return median(out);
  };
  const serial = await time((jobs) => completeAll(b.store, sc, jobs));
  const parallel = await time((jobs) => Promise.all(jobs.map(async (j) => {
    const r = await b.store.complete(sc, { id: j.id, token: j.token, result: null });
    if (!r.ok) throw new Error(`complete refused: ${r.reason}`);
  })));
  // a stand-in for a completeMany: the fenced state change of all 100 rows in one statement, without attempt rows,
  // retention or tombstones, so a lower bound
  const many = await time((jobs) => b.pool.query(
    `UPDATE "${b.schema}".jobs j SET state = 'completed', finished_at = clock_timestamp(), updated_at = clock_timestamp(),
       lease_owner = NULL, lease_expires_at = NULL, lease_claim_id = NULL, final_token = j.token, final_kind = 'complete',
       final_state = 'completed', rev = j.rev + 1
     FROM unnest($1::bigint[], $2::bigint[]) AS x(seq, token)
     WHERE j.seq = x.seq AND j.token = x.token AND j.state = 'active' AND j.lease_expires_at > clock_timestamp()`,
    [jobs.map((j) => j.seq), jobs.map((j) => j.token)],
  ));
  report('7. settle a claim of 100: 100 completes, one after another', ms(serial), `median of ${REPS}`);
  report(`7. settle a claim of 100: 100 completes at once (pool of ${POOL_MAX})`, ms(parallel), `median of ${REPS}`);
  report('7. settle a claim of 100: one UPDATE of 100 rows (imagined completeMany)', ms(many), `median of ${REPS}; lower bound, no attempt rows or retention`);
  await b.done();
}

/** The same work on a new schema whose jobs table was never analyzed: what a burst right after a deploy can see. */
async function unanalyzed(url: string): Promise<void> {
  const b = await bench(url);
  const sc = scope();
  const t0 = performance.now();
  for (let i = 0; i < 300; i++) await b.store.add(sc, Array.from({ length: 100 }, () => job()));
  const add = 30_000 / ((performance.now() - t0) / 1000);
  const cycle = (await drain(b, sc, 4, 10, 30_000)).jobsPerSec;
  const analyzed = await b.pool.query<{ n: string }>(
    `SELECT count(*) AS n FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = 'jobs' AND last_autoanalyze IS NOT NULL`, [b.schema]);
  report('never-analyzed table: add, batch 100, then claim + complete, 4 workers', `${fmt(add)} rows/s, then ${fmt(cycle)} jobs/s`,
    `30,000 jobs into a new schema with no ANALYZE${analyzed.rows[0]?.n === '1' ? ' (autovacuum analyzed it during the run)' : ''}; compare with 2. and the index-cost rows`);
  await b.done();
}

/** Add and claim + complete throughput with every index, and with jobs_changed and jobs_claim_lifo dropped. */
async function indexCost(url: string): Promise<void> {
  const RUNS = 3;
  const results = { full: { add1: [] as number[], add100: [] as number[], cycle: [] as number[] }, trimmed: { add1: [] as number[], add100: [] as number[], cycle: [] as number[] } };
  for (let run = 0; run < RUNS; run++) {
    // alternate the order, so neither set always runs on a warmer server
    for (const kind of run % 2 === 0 ? (['full', 'trimmed'] as const) : (['trimmed', 'full'] as const)) {
      const b = await bench(url, { withoutOptionalIndexes: kind === 'trimmed' });
      const sc = scope();
      await seed(b.store, sc, 10_000);
      await analyze(b);
      let t0 = performance.now();
      for (let i = 0; i < 2_000; i++) await b.store.add(sc, [job()]);
      results[kind].add1.push(2_000 / ((performance.now() - t0) / 1000));
      t0 = performance.now();
      for (let i = 0; i < 300; i++) await b.store.add(sc, Array.from({ length: 100 }, () => job()));
      results[kind].add100.push(30_000 / ((performance.now() - t0) / 1000));
      await analyze(b);
      const total = 42_000;
      results[kind].cycle.push((await drain(b, sc, 4, 10, total)).jobsPerSec);
      await b.done();
    }
  }
  const line = (label: string, key: 'add1' | 'add100' | 'cycle', unit: string): void => {
    const full = median(results.full[key]);
    const trimmed = median(results.trimmed[key]);
    const cost = ((trimmed - full) / trimmed) * 100;
    report(`index cost: ${label}`, `${fmt(full)} vs ${fmt(trimmed)} ${unit}`,
      `all indexes vs without jobs_changed and jobs_claim_lifo; the two cost ${fmt(cost, 1)}%; median of ${RUNS}`);
  };
  line('add, batch 1', 'add1', 'rows/s');
  line('add, batch 100', 'add100', 'rows/s');
  line('claim + complete, 4 workers, limit 10', 'cycle', 'jobs/s');
}

/** Add and claim + complete throughput with event publishing off and on; one raw listener hears the channel in both. */
async function eventsCost(url: string): Promise<void> {
  const RUNS = 3;
  const keys = ['add1', 'add100', 'cycle'] as const;
  const results = { off: { add1: [] as number[], add100: [] as number[], cycle: [] as number[] }, on: { add1: [] as number[], add100: [] as number[], cycle: [] as number[] } };
  let heard = 0;
  for (let run = 0; run < RUNS; run++) {
    for (const kind of run % 2 === 0 ? (['off', 'on'] as const) : (['on', 'off'] as const)) {
      const b = await bench(url, { publish: kind === 'on' });
      const sc = scope();
      const listener = new pg.Client({ connectionString: url });
      await listener.connect();
      let records = 0;
      listener.on('notification', (m) => {
        if (m.payload?.includes('"ev"')) records++;
      });
      await listener.query(`LISTEN "${channelName(b.schema, sc.namespace, sc.queue)}"`);
      await seed(b.store, sc, 10_000);
      await analyze(b);
      let t0 = performance.now();
      for (let i = 0; i < 1_000; i++) await b.store.add(sc, [job()]);
      results[kind].add1.push(1_000 / ((performance.now() - t0) / 1000));
      t0 = performance.now();
      for (let i = 0; i < 100; i++) await b.store.add(sc, Array.from({ length: 100 }, () => job()));
      results[kind].add100.push(10_000 / ((performance.now() - t0) / 1000));
      await analyze(b);
      results[kind].cycle.push((await drain(b, sc, 4, 10, 21_000)).jobsPerSec);
      await new Promise((resolve) => setTimeout(resolve, 100));
      if (kind === 'on') heard = records;
      else if (records !== 0) throw new Error(`events cost: ${records} records heard with publish off`);
      await listener.end();
      await b.done();
    }
  }
  const label = { add1: ['add, batch 1', 'rows/s'], add100: ['add, batch 100', 'rows/s'], cycle: ['claim + complete, 4 workers, limit 10', 'jobs/s'] };
  for (const key of keys) {
    const off = median(results.off[key]);
    const on = median(results.on[key]);
    report(`events: ${label[key][0]}`, `${fmt(off)} vs ${fmt(on)} ${label[key][1]}`,
      `publish false vs true; publishing costs ${fmt(((off - on) / off) * 100, 1)}%; median of ${RUNS}; one raw listener on the channel`);
  }
  report('events: records per run with publish true', fmt(heard), 'one per changed row: 11,000 adds, 21,000 claims, 21,000 completes');
}

/**
 * One subscriber pod (a Queue with a `queue.cluster` listener, its store listening) while 8 producers on another store
 * add 1000 rows per statement as fast as they can: the events per second it takes in, and whether its 10 000 backlog
 * overflowed (a `resync`). Then the memory the 60 s dedupe window holds at that rate.
 */
async function eventsSubscriber(url: string): Promise<void> {
  const TOTAL = 200_000;
  const PRODUCERS = 8;
  const b = await bench(url, { publish: true });
  const sc = scope();
  const sub = new PostgresStore({ connectionString: url, schema: b.schema });
  const queue = new Queue(sc.queue, { store: sub, namespace: sc.namespace, logger: false, scheduler: { enabled: false } });
  let added = 0;
  let resyncs = 0;
  let last = 0;
  queue.cluster.on('*', (e) => {
    if (e.event === 'added') added++;
    else if (e.event === 'resync') resyncs++;
    last = performance.now();
  });
  for (let i = 0; i < 500 && !queue.cluster.status().connected; i++) await new Promise((resolve) => setTimeout(resolve, 10));
  let next = 0;
  const t0 = performance.now();
  await Promise.all(Array.from({ length: PRODUCERS }, async () => {
    while (next < TOTAL) {
      next += 1000;
      await b.store.add(sc, Array.from({ length: 1000 }, () => job()));
    }
  }));
  const wrote = performance.now();
  const writeRate = next / ((wrote - t0) / 1000);
  for (let quiet = 0; quiet < 20 && added < next; quiet++) await new Promise((resolve) => setTimeout(resolve, 100));
  const took = (last - t0) / 1000;
  const rate = added / took;
  await queue.close();
  await sub.close();
  await b.done();
  report(`events: one subscriber, ${PRODUCERS} producers adding 1000 rows per statement`, `${fmt(rate)} events/s`,
    `${fmt(added)} of ${fmt(next)} added events received, ${resyncs} resync; producers wrote ${fmt(writeRate)} rows/s; last event ${ms(last - wrote)} after the last write`);
  // the dedupe window: one id per event for 60 s, ids shaped as core makes them (namespace:queue:jobId:rev:event)
  const held = Math.round(rate * 60);
  const gc = (globalThis as { gc?: () => void }).gc;
  const ids = new Map<string, number>();
  gc?.();
  const before = process.memoryUsage().heapUsed;
  const sample = Math.min(held, 500_000);
  for (let i = 0; i < sample; i++) ids.set(`${sc.namespace}:${sc.queue}:${randomUUID()}:${i % 7}:completed`, i);
  gc?.();
  const bytes = (process.memoryUsage().heapUsed - before) / sample;
  report('events: dedupe window at that rate', `${fmt(held)} event ids in 60 s`,
    `about ${fmt(bytes)} bytes each, ${fmt((bytes * held) / 1024 / 1024)} MB of heap (measured on ${fmt(sample)} ids)${gc ? '' : '; garbage included (run node with --expose-gc for live bytes)'}`);
  ids.clear();
}

const pgServer = await server();
try {
  const probe = new pg.Client({ connectionString: pgServer.url });
  await probe.connect();
  const version = (await probe.query<{ server_version: string }>('SHOW server_version')).rows[0]?.server_version;
  const sync = (await probe.query<{ synchronous_commit: string }>('SHOW synchronous_commit')).rows[0]?.synchronous_commit;
  await probe.end();
  console.error(`Postgres ${version} (${pgServer.source}), synchronous_commit ${sync}; ${cpus().length} × ${cpus()[0]?.model ?? 'cpu'}`);
  const groups = {
    claim: [claimThroughput], add: [addThroughput], delayed: [delayedLatency], renew: [renewLoad], settle: [batchSettlement],
    indexes: [indexCost], unanalyzed: [unanalyzed], events: [eventsCost, eventsSubscriber],
  } as const;
  const only = args.only?.split(',') ?? Object.keys(groups);
  for (const name of only) if (!(name in groups)) throw new Error(`--only: no group ${name}`);
  for (const name of only) for (const run of groups[name as keyof typeof groups]) await run(pgServer.url);
  console.log(`Postgres ${version} (${pgServer.source}), synchronous_commit ${sync}, Node ${process.version}, ${cpus().length} × ${cpus()[0]?.model ?? 'cpu'}\n`);
  console.log('| Benchmark | Result | Notes |\n|---|---|---|');
  for (const r of rows) console.log(`| ${r.bench} | ${r.result} | ${r.notes} |`);
} finally {
  await pgServer.stop();
}
