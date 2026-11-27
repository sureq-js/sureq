import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue, type ClusterEvent, type JobEvent } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { channelName } from '../src/sql/ident.js';
import { PostgresStore } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// Two installs on one database in two schemas, with the same namespace and queue: neither hears the other's records.

let url: string;
let pool: pg.Pool;
let schemaA: string;
let schemaB: string;
const stores: PostgresStore[] = [];
const queues: Queue[] = [];

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schemaA = freshSchema('chana');
  schemaB = freshSchema('chanb');
  await migrate({ pool, schema: schemaA });
  await migrate({ pool, schema: schemaB });
});

afterAll(async () => {
  try {
    await Promise.all(queues.map((q) => q.close()));
    await Promise.all(stores.map((s) => s.close()));
    await dropSchema(url, schemaA);
    await dropSchema(url, schemaB);
  } finally {
    await pool.end();
  }
});

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function eventually(check: () => boolean, ms = 10_000): Promise<boolean> {
  const end = Date.now() + ms;
  for (;;) {
    if (check()) return true;
    if (Date.now() > end) return false;
    await sleep(10);
  }
}

/** A queue on its own store over `schema`; the safety polls are far too slow to explain any record heard. */
function install(schema: string, namespace: string): Queue {
  const store = new PostgresStore({ connectionString: url, schema });
  stores.push(store);
  const queue = new Queue('q', { store, namespace, logger: false, events: { pollIntervalMs: 60_000, finishedPollMs: 60_000 } });
  queues.push(queue);
  return queue;
}

function hear(queue: Queue): ClusterEvent[] {
  const heard: ClusterEvent[] = [];
  queue.cluster.on('*', (e) => void heard.push(e));
  return heard;
}

describe('event channel per schema', () => {
  it('channel name differs by schema for the same namespace and queue', () => {
    expect(channelName('s1', 'ns', 'q')).toMatch(/^sureq_[0-9a-f]{24}$/);
    expect(channelName('s1', 'ns', 'q')).not.toBe(channelName('s2', 'ns', 'q'));
  });

  it('two schemas with the same namespace and queue never receive each other\'s records', async () => {
    const ns = `ns-${randomUUID()}`;
    const a = install(schemaA, ns);
    const b = install(schemaB, ns);
    const heardA = hear(a);
    const heardB = hear(b);
    expect(await eventually(() => a.cluster.status().connected && b.cluster.status().connected)).toBe(true);

    // B holds a job with the id A is about to run, delayed so it never runs here.
    const { job: held } = await b.add('b-held', { id: 'shared', delay: '1h' });
    const onHeld: JobEvent[] = [];
    for (const ev of ['active', 'completed', 'failed'] as const) held.on(ev, (e) => void onHeld.push(e));

    a.process(async () => 1);
    const { job: ranOnA } = await a.add('a-runs', { id: 'shared' });
    expect(await eventually(() => heardA.some((e) => e.event === 'completed' && e.jobId === ranOnA.id))).toBe(true);

    // B still hears its own jobs.
    b.process(async (j) => (j.data === 'b-own' ? 2 : 0));
    const { job: own } = await b.add('b-own');
    expect(await eventually(() => heardB.some((e) => e.event === 'completed' && e.jobId === own.id))).toBe(true);
    await sleep(300);

    expect(onHeld).toEqual([]);
    // only B's own add of the held job
    expect(heardB.filter((e) => e.jobId === 'shared').map((e) => e.event)).toEqual(['added']);
    expect(heardA.some((e) => e.jobId === own.id)).toBe(false);
  }, 30_000);
});
