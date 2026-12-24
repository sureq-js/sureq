import { randomUUID } from 'node:crypto';
import { StoreFormatError, type Queue, type WorkerOptions } from '@sureq/core';
import pg from 'pg';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { migrate } from '../src/migrations/runner.js';
import { quoteIdent } from '../src/sql/ident.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { clientFor, K, K1, OLD, podOn, RECHECK_MS, type Backend, type Release } from './helpers/releases.js';

// Releases side by side on one database: each pod is a Queue on its own PostgresStore over one migrated schema, with
// its client's format support set to the release it plays. Real time throughout; every wait polls with a deadline.

/** The default run is quick; `SUREQ_STRESS_JOBS` sets the release size. */
const JOBS = Number(process.env['SUREQ_STRESS_JOBS'] ?? 2_000);
const PODS = 4;
const BATCH = 100;

const live: WorkerOptions = { pollMin: 50, pollMax: 50, pollJitter: 0, sweepInterval: 500, random: () => 0.5 };

// Assigned in beforeAll; afterAll checks them, so a failed setup is the error reported, not a TypeError.
let db: Backend;
let pool: pg.Pool;
const queues: Queue[] = [];
const stores: PostgresStore[] = [];

beforeAll(async () => {
  const url = await pgUrl();
  db = { url, schema: freshSchema('upgrade') };
  pool = new pg.Pool({ connectionString: url, max: 2 });
  await migrate({ connectionString: url, schema: db.schema });
});

afterEach(async () => {
  await Promise.all(queues.splice(0).map((q) => q.close({ timeoutMs: 1000 })));
  await Promise.all(stores.splice(0).map((s) => s.close()));
});

afterAll(async () => {
  try {
    if ((db as Backend | undefined) !== undefined) await dropSchema(db.url, db.schema);
  } finally {
    await (pool as pg.Pool | undefined)?.end();
  }
});

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** Polls `check` every 20 ms until it holds or `ms` pass. */
async function eventually(check: () => boolean | Promise<boolean>, ms: number): Promise<boolean> {
  const end = Date.now() + ms;
  for (;;) {
    if (await check()) return true;
    if (Date.now() > end) return false;
    await sleep(20);
  }
}

/** A pod of `rel` in namespace `ns`, closed after the test. */
function pod(rel: Release, namespace: string): Queue {
  const { queue, store } = podOn(db, rel, { namespace });
  queues.push(queue);
  stores.push(store);
  return queue;
}

/** Job states of a namespace, counted straight from the table. */
async function states(namespace: string): Promise<Record<string, number>> {
  const res = await pool.query<{ state: string; n: string }>(
    `SELECT state, count(*) AS n FROM ${quoteIdent(db.schema)}.jobs WHERE namespace = $1 GROUP BY state`, [namespace],
  );
  return Object.fromEntries(res.rows.map((r) => [r.state, Number(r.n)]));
}

/** Format versions of a namespace's job records, counted straight from the table. */
async function jobFormats(namespace: string): Promise<Record<number, number>> {
  const res = await pool.query<{ f: number; n: string }>(
    `SELECT format_version AS f, count(*) AS n FROM ${quoteIdent(db.schema)}.jobs WHERE namespace = $1 GROUP BY 1`, [namespace],
  );
  return Object.fromEntries(res.rows.map((r) => [r.f, Number(r.n)]));
}

describe('rolling upgrade on postgres', () => {
  it('upgrade: N-1 and N pods share a store after migrate with no lost or double-run jobs', async () => {
    const ns = `up-${randomUUID()}`;
    const calls = new Map<string, number>();
    const ranOn = new Map<string, number>();
    const ranBy = new Map<Queue, number>();
    const degraded = vi.fn();
    const errors: unknown[] = [];
    const listen = (q: Queue) => {
      q.on('degraded', degraded);
      q.on('error', (e) => void errors.push(e));
      return q;
    };
    const start = (rel: Release) => {
      const q = listen(pod(rel, ns));
      q.process((job) => {
        calls.set(job.id, (calls.get(job.id) ?? 0) + 1);
        ranOn.set(rel.sureqVersion, (ranOn.get(rel.sureqVersion) ?? 0) + 1);
        ranBy.set(q, (ranBy.get(q) ?? 0) + 1);
      }, { ...live, concurrency: 20 });
      return q;
    };
    const producer = listen(pod(K, ns));
    // the deep import is the module the queue uses: the same client, so the release set above is the one it runs with
    expect(clientFor(stores[0]!)).toBe(producer.internals.client);
    const pods = Array.from({ length: PODS }, () => start(K));
    let added = 0;
    const addSome = async () => {
      const n = Math.min(BATCH, JOBS - added);
      if (n > 0) await producer.addBulk(Array.from({ length: n }, (_, i) => ({ data: { n: added + i } })));
      added += n;
    };
    const perStep = Math.ceil(JOBS / BATCH / (PODS + 1));
    // an expand-release pod restarted mid-rollout opens on a namespace the switch release already raised to 2
    let restarted: Queue | undefined;
    for (let i = 0; i < PODS; i++) {
      for (let b = 0; b < perStep; b++) await addSome();
      await pods[i]!.close();
      pods[i] = start(K1);
      await pods[i]!.ready();
      if (i === 0) {
        restarted = start(K);
        await restarted.ready();
      }
      await sleep(200);
    }
    while (added < JOBS) await addSome();
    expect(await eventually(async () => (await states(ns))['completed'] === JOBS, 45_000)).toBe(true);
    expect(await states(ns)).toEqual({ completed: JOBS });
    expect(calls.size).toBe(JOBS);
    expect([...calls.values()].every((n) => n === 1)).toBe(true);
    // both releases did real work: the replace overlapped the load
    expect(ranOn.get(K.sureqVersion)).toBeGreaterThan(0);
    expect(ranOn.get(K1.sureqVersion)).toBeGreaterThan(0);
    expect(degraded).not.toHaveBeenCalled();
    expect(errors).toEqual([]);
    expect((await restarted!.health()).format).toMatchObject({ storeFormat: 2, degraded: false });
    expect(ranBy.get(restarted!)).toBeGreaterThan(0);
    const meta = await stores[0]!.getNamespaceMeta({ namespace: ns });
    expect(meta).toMatchObject({ formatVersion: 2, lastRaisedBy: K1.sureqVersion });
    // the producer stayed on the expand release: everything it wrote is format 1
    expect(await jobFormats(ns)).toEqual({ 1: JOBS });
  }, 60_000);

  it('upgrade: N-1 pods keep claiming and completing while migrate runs', async () => {
    const ns = `mig-${randomUUID()}`;
    const done: number[] = [];
    const errors: unknown[] = [];
    const producer = pod(K, ns);
    producer.on('error', (e) => void errors.push(e));
    for (let i = 0; i < 2; i++) {
      const q = pod(K, ns);
      q.on('error', (e) => void errors.push(e));
      q.process(() => void done.push(Date.now()), { ...live, concurrency: 10 });
    }
    let producing = true;
    let added = 0;
    const feed = (async () => {
      while (producing) {
        await producer.addBulk(Array.from({ length: 10 }, (_, i) => ({ data: { n: added + i } })));
        added += 10;
        await sleep(25);
      }
    })();
    expect(await eventually(() => done.length >= 20, 10_000)).toBe(true);
    const from = Date.now();
    for (let i = 0; i < 3; i++) {
      const report = await migrate({ connectionString: db.url, schema: db.schema });
      expect(report).toMatchObject({ applied: [] });
    }
    await sleep(500);
    const to = Date.now();
    producing = false;
    await feed;
    const window = [from, ...done.filter((t) => t >= from && t <= to), to];
    const longest = Math.max(...window.slice(1).map((t, i) => t - window[i]!));
    expect(longest).toBeLessThan(2000);
    expect(await eventually(async () => (await states(ns))['completed'] === added, 10_000)).toBe(true);
    expect(errors).toEqual([]);
  }, 30_000);

  it('upgrade: N pod before migrate fails with StoreFormatError and touches no data', async () => {
    const schema = freshSchema('unmigrated');
    try {
      const store = new PostgresStore({ connectionString: db.url, schema });
      stores.push(store);
      clientFor(store).__formatSupport = { ...K1 };
      const err = await store.open({ publish: false, podId: randomUUID() }).then(() => null, (e: unknown) => e);
      expect(err).toBeInstanceOf(StoreFormatError);
      expect(err).toMatchObject({ reason: 'missing' });
      const tables = await pool.query(`SELECT table_name FROM information_schema.tables WHERE table_schema = $1`, [schema]);
      expect(tables.rows).toEqual([]);
    } finally {
      await dropSchema(db.url, schema);
    }
  });

  it('upgrade: N-1 pod accepts records written by N', async () => {
    const ns = `fwd-${randomUUID()}`;
    const n = 50;
    const writer = pod(K1, ns);
    await writer.addBulk(Array.from({ length: n }, (_, i) => ({ data: { n: i } })));
    expect(await jobFormats(ns)).toEqual({ 2: n });
    const reader = pod(K, ns);
    const errors: unknown[] = [];
    const degraded = vi.fn();
    reader.on('error', (e) => void errors.push(e));
    reader.on('degraded', degraded);
    const calls = new Map<string, number>();
    reader.process((job) => void calls.set(job.id, (calls.get(job.id) ?? 0) + 1), { ...live, concurrency: 10 });
    expect(await eventually(async () => (await states(ns))['completed'] === n, 10_000)).toBe(true);
    expect(await states(ns)).toEqual({ completed: n });
    expect(calls.size).toBe(n);
    expect([...calls.values()].every((c) => c === 1)).toBe(true);
    expect(errors).toEqual([]);
    expect(degraded).not.toHaveBeenCalled();
  });

  it('upgrade: formatVersion newer than a pod understands makes that pod refuse to claim', async () => {
    const ns = `ahead-${randomUUID()}`;
    const old = pod(OLD, ns);
    const degraded = vi.fn();
    old.on('degraded', degraded);
    const errors: unknown[] = [];
    old.on('error', (e) => void errors.push(e.error));
    const ran: string[] = [];
    const worker = old.process((job) => void ran.push(job.id), live);
    await old.ready();
    // the raise lands after the old pod checked the format, so only its watch can see it
    await pod(K1, ns).ready();
    expect((await stores[0]!.getNamespaceMeta({ namespace: ns }))?.formatVersion).toBe(2);
    expect(await eventually(() => degraded.mock.calls.length > 0, RECHECK_MS + 10_000)).toBe(true);
    expect(degraded).toHaveBeenCalledTimes(1);
    expect((degraded.mock.calls[0]![0] as { error: StoreFormatError }).error).toMatchObject({ name: 'StoreFormatError', reason: 'too-new' });
    const h = await old.health();
    expect(h.format).toMatchObject({ storeFormat: 2, degraded: true });
    expect(h.warnings.map((w) => w.code)).toContain('STORE_FORMAT_AHEAD');
    // a claim sent just before the raise was seen may still return format-1 work; pause waits for it to end
    await worker.pause();
    worker.resume();
    // format-1 work it could read is still left alone: a degraded pod claims nothing
    await stores[1]!.add({ namespace: ns, queue: 'fmt' }, [{ id: 'later', data: '{}', formatVersion: 1, maxAttempts: 1 }]);
    await sleep(1000);
    expect(ran).toEqual([]);
    expect(await states(ns)).toEqual({ waiting: 1 });
    expect(degraded).toHaveBeenCalledTimes(1);
    // a refusal may also come as an error event; nothing else may
    for (const e of errors) expect(e).toBeInstanceOf(StoreFormatError);
  }, RECHECK_MS + 25_000);
});
