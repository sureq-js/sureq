import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue, type ClusterEvent } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { channelName } from '../src/sql/ident.js';
import { PostgresStore, type PostgresStoreOptions } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { proxy } from './helpers/proxy.js';

// Two pods on one schema: each pod is a Queue on its own PostgresStore, which core opens with publish on.

let url: string;
let pool: pg.Pool;
let schema: string;
const stores: PostgresStore[] = [];
const queues: Queue[] = [];

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('cluster');
  await migrate({ pool, schema });
});

afterAll(async () => {
  try {
    await Promise.all(queues.map((q) => q.close()));
    await Promise.all(stores.map((s) => s.close()));
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function eventually(check: () => boolean | Promise<boolean>, ms = 10_000): Promise<boolean> {
  const end = Date.now() + ms;
  for (;;) {
    if (await check()) return true;
    if (Date.now() > end) return false;
    await sleep(10);
  }
}

/** One pod: a store of its own on the shared schema and a queue on it. */
function pod(namespace: string, store: Partial<PostgresStoreOptions> = {}, pollIntervalMs = 250): Queue {
  const s = new PostgresStore({ connectionString: url, schema, ...store } as PostgresStoreOptions);
  stores.push(s);
  const queue = new Queue('q', { store: s, namespace, logger: false, events: { pollIntervalMs } });
  queues.push(queue);
  return queue;
}

/** Every cluster event the queue hears, in arrival order. */
function hear(queue: Queue): ClusterEvent[] {
  const heard: ClusterEvent[] = [];
  queue.cluster.on('*', (e) => void heard.push(e));
  return heard;
}

const SLIM = ['eventId', 'event', 'queue', 'jobId', 'state', 'attempt', 'reason', 'progress', 'at', 'origin'];

describe('cluster events on postgres', () => {
  it('events: completed on pod A received by pod B on postgres', async () => {
    const ns = `ns-${randomUUID()}`;
    const a = pod(ns);
    const b = pod(ns);
    const heard = hear(b);
    expect(await eventually(() => b.cluster.status().connected)).toBe(true);
    expect(b.cluster.status().mode).toBe('notify');
    const worker = a.process(async () => ({ ok: true }));
    const { job } = await a.add({ n: 1 });
    expect(await eventually(() => heard.some((e) => e.event === 'completed' && e.jobId === job.id))).toBe(true);
    await sleep(300);
    const mine = heard.filter((e) => e.jobId === job.id);
    expect(mine.map((e) => e.event)).toEqual(['added', 'active', 'completed']);
    const done = mine[2]!;
    expect(done).toMatchObject({ queue: 'q', state: 'completed', attempt: 1, origin: { workerId: worker.id } });
    expect(done.origin.podId).not.toBe('');
    // pushed by A: its pod id, the same on every record of A's writes
    expect(new Set(mine.map((e) => e.origin.podId)).size).toBe(1);
    for (const e of mine) expect(SLIM).toEqual(expect.arrayContaining(Object.keys(e)));
    expect((await b.getJob(job.id))?.state).toBe('completed');
  });

  it('events: a pod that awaited ready() hears the next add from another pod', async () => {
    const ns = `ns-${randomUUID()}`;
    const a = pod(ns);
    await a.ready();
    const missed: number[] = [];
    const notConnected: number[] = [];
    for (let round = 0; round < 20; round++) {
      // A long poll interval: only the live subscription can hear the add in time.
      const b = pod(ns, {}, 60_000);
      const heard = hear(b);
      await b.ready();
      if (!b.cluster.status().connected) notConnected.push(round);
      const { job } = await a.add({ round });
      if (!(await eventually(() => heard.some((e) => e.event === 'added' && e.jobId === job.id), 2000))) missed.push(round);
      await b.close();
    }
    expect({ missed, notConnected }).toEqual({ missed: [], notConnected: [] });
  }, 90_000);

  it('events: a job id removed and added again within the dedupe window is delivered again on another pod on postgres', async () => {
    const ns = `ns-${randomUUID()}`;
    const a = pod(ns);
    const b = pod(ns);
    const heard = hear(b);
    expect(await eventually(() => b.cluster.status().connected)).toBe(true);
    a.process(async () => 'done');
    const events = () => heard.filter((e) => e.jobId === 'again').map((e) => e.event);
    await a.add({ n: 1 }, { id: 'again' });
    expect(await eventually(() => events().includes('completed'))).toBe(true);
    expect(await a.remove('again')).toBe(true);
    // store time moves on, so the second life of the id is told apart from the first
    await sleep(5);
    await a.add({ n: 2 }, { id: 'again' });
    expect(await eventually(() => events().length === 6)).toBe(true);
    await sleep(300);
    expect(events()).toEqual(['added', 'active', 'completed', 'added', 'active', 'completed']);
  });

  it('events: listener kill switches to polling and back with resync', async () => {
    const ns = `ns-${randomUUID()}`;
    const via = await proxy(url);
    const a = pod(ns);
    // B's listener goes through the proxy; its pool does not
    const b = pod(ns, { listen: { connectionString: via.url } });
    const heard = hear(b);
    try {
      expect(await eventually(() => b.cluster.status().connected)).toBe(true);
      expect(b.cluster.status().mode).toBe('notify');
      a.process(async () => 'done');
      // kill the listener connection and refuse its reconnects: B falls back to polling after pollIntervalMs
      await via.cut();
      expect(await eventually(() => b.cluster.status().mode === 'polling')).toBe(true);
      const first = (await a.add({ n: 1 })).job;
      expect(await eventually(() => heard.some((e) => e.jobId === first.id && e.event === 'completed'))).toBe(true);
      // observed by polling: the pod id of its origin is empty
      const polled = heard.find((e) => e.jobId === first.id && e.event === 'completed')!;
      expect(polled).toMatchObject({ state: 'completed', origin: { podId: '' } });
      const before = heard.length;
      await via.reopen();
      expect(await eventually(() => b.cluster.status().mode === 'notify' && b.cluster.status().connected, 20_000)).toBe(true);
      expect(await eventually(() => heard.slice(before).some((e) => e.event === 'resync'))).toBe(true);
      const second = (await a.add({ n: 2 })).job;
      expect(await eventually(() => heard.some((e) => e.jobId === second.id && e.event === 'completed'))).toBe(true);
      // pushed again: A's pod id
      expect(heard.find((e) => e.jobId === second.id && e.event === 'completed')!.origin.podId).not.toBe('');
      // the job polled during the outage is reported once, not again after the reconnect: this also guards dedupe across
      // polling rounds whose 5 s lookbacks overlap
      expect(heard.filter((e) => e.jobId === first.id && e.event === 'completed')).toHaveLength(1);
    } finally {
      await via.end();
    }
  });

  it('events: a listen false pod sees the same completed through polling', async () => {
    const ns = `ns-${randomUUID()}`;
    const a = pod(ns);
    const b = pod(ns, { listen: false });
    const heardA = hear(a);
    const heardB = hear(b);
    expect(await eventually(() => a.cluster.status().connected && b.cluster.status().connected)).toBe(true);
    expect(b.cluster.status().mode).toBe('polling');
    a.process(async () => 'done');
    const { job } = await a.add({ n: 1 });
    expect(await eventually(() => heardB.some((e) => e.jobId === job.id && e.event === 'completed'))).toBe(true);
    const pushed = heardA.find((e) => e.jobId === job.id && e.event === 'completed');
    const polled = heardB.find((e) => e.jobId === job.id && e.event === 'completed')!;
    expect(polled).toMatchObject({ state: 'completed', attempt: 1, origin: { podId: '' } });
    // the same write: one event id on both paths
    expect(pushed?.eventId).toBe(polled.eventId);
    // B does not listen but still publishes: A hears B's add by push
    const fromB = (await b.add({ n: 2 })).job;
    expect(await eventually(() => heardA.some((e) => e.jobId === fromB.id && e.event === 'added'))).toBe(true);
    expect(heardA.find((e) => e.jobId === fromB.id && e.event === 'added')!.origin.podId).not.toBe('');
  });

  it('events: a polling pod hears one active per claim while the job reports progress', async () => {
    const ns = `ns-${randomUUID()}`;
    const b = pod(ns, { listen: false });
    const heard = hear(b);
    expect(await eventually(() => b.cluster.status().connected)).toBe(true);
    // each progress write raises the row's rev but not its updated_at, and the polls between them read it again
    b.process(async (_job, ctx) => {
      for (let i = 1; i <= 4; i++) {
        await sleep(600);
        await ctx.progress(i, 4);
      }
    });
    const { job } = await b.add({ n: 1 });
    expect(await eventually(() => heard.some((e) => e.jobId === job.id && e.event === 'completed'))).toBe(true);
    await sleep(500);
    expect(heard.filter((e) => e.jobId === job.id && e.event === 'active')).toHaveLength(1);
  });

  it('events: payloads never contain job data or result', async () => {
    const ns = `ns-${randomUUID()}`;
    const marker = `marker-${randomUUID()}`;
    const client = new pg.Client({ connectionString: url });
    await client.connect();
    const payloads: string[] = [];
    client.on('notification', (msg) => void payloads.push(msg.payload ?? ''));
    await client.query(`LISTEN "${channelName(schema, ns, 'q')}"`);
    try {
      const a = pod(ns);
      let fails = 0;
      a.process(async (job, ctx) => {
        const data = job.data as { marker: string; fail?: boolean };
        // progress is the one record field carrying a value the handler gives
        await ctx.progress({ pct: 50 });
        if (data.fail && fails++ === 0) throw new Error(`error ${data.marker}`);
        return { echo: data.marker };
      });
      const ok = (await a.add({ marker })).job;
      const retried = (await a.add({ marker, fail: true }, { maxAttempts: 2, backoff: 0 })).job;
      expect(await eventually(async () => (await a.getJob(ok.id))?.state === 'completed' && (await a.getJob(retried.id))?.state === 'completed')).toBe(true);
      await sleep(200);
      const records = payloads.filter((p) => p.includes('"ev"'));
      // add, claim and complete of each job, and the failed attempt
      expect(records.length).toBeGreaterThanOrEqual(7);
      // the progress went out on the channel with its value
      expect(records.filter((p) => p.includes('"o": "setProgress"') && p.includes('pct')).length).toBeGreaterThanOrEqual(1);
      expect(payloads.filter((p) => p.includes(marker))).toEqual([]);
    } finally {
      await client.end();
    }
  });
});
