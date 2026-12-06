import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore, type PostgresStoreOptions } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// Transient database errors (a statement timeout, a deadlock between pods) are retried, and never read as an outage.

let url: string;
let pool: pg.Pool;
let schema: string;
const stores: PostgresStore[] = [];
const queues: Queue[] = [];

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('transient');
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

function pod(name: string, namespace: string, store: Partial<PostgresStoreOptions> = {}): Queue {
  const s = new PostgresStore({ connectionString: url, schema, ...store } as PostgresStoreOptions);
  stores.push(s);
  const queue = new Queue(name, { store: s, namespace, logger: false });
  queues.push(queue);
  return queue;
}

describe('transient errors on postgres', () => {
  it('transient: a complete that meets a statement timeout is retried and the job completes', async () => {
    const ns = `ns-${randomUUID()}`;
    const q = pod('q', ns, { statementTimeoutMs: 300 });
    const nonRetryable: unknown[] = [];
    q.on('error', ({ error }) => {
      if ((error as { retryable?: unknown }).retryable === false) nonRetryable.push(error);
    });
    const { job } = await q.add({});
    const locker = await pool.connect();
    try {
      q.process(async () => {
        // hold the job's row past the statement timeout, so the worker's complete is cancelled until it is let go
        await locker.query('BEGIN');
        await locker.query(`SELECT 1 FROM "${schema}".jobs WHERE namespace = $1 AND queue = 'q' AND id = $2 FOR UPDATE`, [ns, job.id]);
        setTimeout(() => void locker.query('ROLLBACK'), 1500);
        return 'r';
      }, { leaseDuration: '5s' });
      const end = Date.now() + 5000;
      let state: string | undefined;
      while (Date.now() < end) {
        state = (await q.getJob(job.id))?.state;
        if (state === 'completed') break;
        await sleep(50);
      }
      expect(state).toBe('completed');
      expect(nonRetryable).toEqual([]);
    } finally {
      locker.release();
    }
  });

  it('transient: concurrent adds of one id never put the client into reconnecting', async () => {
    const ns = `ns-${randomUUID()}`;
    const qs = Array.from({ length: 4 }, () => pod('dup', ns));
    let disconnected = 0;
    for (const q of qs) q.on('storeDisconnected', () => void (disconnected += 1));
    qs[0]!.process(async () => 'ok', { concurrency: 4 });
    const rejected: string[] = [];
    await Promise.all(qs.map(async (q) => {
      for (let i = 0; i < 300; i++) {
        await q.add({}, { id: `same-${i % 5}` }).catch((e: unknown) => void rejected.push(String((e as Error).message)));
      }
    }));
    expect(rejected.filter((m) => m.includes('reconnecting'))).toEqual([]);
    expect(disconnected).toBe(0);
    for (const q of qs) expect((await q.health()).store.state).toBe('connected');
  });
});
