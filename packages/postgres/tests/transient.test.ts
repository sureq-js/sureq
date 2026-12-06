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

  it('transient: a deadlock that outlasts the retries is a retryable error, not an outage', async () => {
    const ns = `ns-${randomUUID()}`;
    // a caller pool whose add statements fail with a deadlock while `deadlocking` is set; every other query is real
    const own = new pg.Pool({ connectionString: url, max: 4 });
    const real = own.query.bind(own) as (...args: unknown[]) => Promise<unknown>;
    let deadlocking = false;
    let deadlocks = 0;
    (own as { query: unknown }).query = (...args: unknown[]) => {
      const text = typeof args[0] === 'string' ? args[0] : (args[0] as { text?: string } | undefined)?.text;
      if (deadlocking && text !== undefined && /\bINSERT INTO\b/i.test(text)) {
        deadlocks += 1;
        return Promise.reject(Object.assign(new globalThis.Error('deadlock detected'), { code: '40P01' }));
      }
      return real(...args);
    };
    try {
      const store = new PostgresStore({ pool: own, schema });
      stores.push(store);
      const q = new Queue('q', { store, namespace: ns, logger: false });
      queues.push(q);
      let disconnected = 0;
      q.on('storeDisconnected', () => void (disconnected += 1));
      await q.add({}); // opens the store and creates the queue's row

      deadlocking = true;
      const e = await q.add({}).catch((x: unknown) => x);
      deadlocking = false;
      expect(deadlocks).toBeGreaterThanOrEqual(4);
      expect(e).toMatchObject({ code: 'STORE_ERROR', retryable: true });
      expect(disconnected).toBe(0);
      expect((await q.health()).store.state).toBe('connected');
      const { job } = await q.add({});
      expect((await q.getJob(job.id))?.state).toBe('waiting');
    } finally {
      await Promise.all(queues.splice(-1).map((q) => q.close()));
      await Promise.all(stores.splice(-1).map((s) => s.close()));
      await own.end();
    }
  });
});
