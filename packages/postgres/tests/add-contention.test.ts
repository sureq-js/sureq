import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// Pods adding the same ids while a worker completes them: the add paths and the worker's writes must lock in one order,
// so the server never has to break a deadlock between them.

let url: string;
let schema: string;

beforeAll(async () => {
  url = await pgUrl();
  schema = freshSchema('contention');
  const pool = new pg.Pool({ connectionString: url, max: 1 });
  try {
    await migrate({ pool, schema });
  } finally {
    await pool.end();
  }
});

afterAll(async () => {
  await dropSchema(url, schema);
});

/** The deadlocks the server has broken in this database so far, once every backend's counts have reached it. */
async function deadlocks(): Promise<number> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    await client.query('SELECT pg_stat_clear_snapshot()');
    const { rows } = await client.query<{ n: string }>(
      'SELECT deadlocks AS n FROM pg_stat_database WHERE datname = current_database()',
    );
    return Number(rows[0]?.n);
  } finally {
    await client.end();
  }
}

describe('add under contention on postgres', () => {
  it('add: concurrent adds of one id while a worker completes it meet no deadlock', async () => {
    const ns = `ns-${randomUUID()}`;
    // a short deadlock_timeout, so a deadlock is found (and the run moves on) in milliseconds rather than a second
    const pools = Array.from({ length: 4 }, () => new pg.Pool({ connectionString: url, max: 6, options: '-c deadlock_timeout=20ms' }));
    const stores = pools.map((pool) => new PostgresStore({ pool, schema }));
    const queues = stores.map((store) => new Queue('q', { store, namespace: ns, logger: false }));
    const before = await deadlocks();
    try {
      queues[0]!.process(async () => 'ok', { concurrency: 4 });
      const failures: unknown[] = [];
      await Promise.all(
        queues.map(async (q) => {
          for (let i = 0; i < 500; i++) await q.add({}, { id: `same-${i % 5}` }).catch((e: unknown) => failures.push(e));
        }),
      );
      expect(failures).toEqual([]);
    } finally {
      await Promise.all(queues.map((q) => q.close()));
      await Promise.all(stores.map((s) => s.close()));
      await Promise.all(pools.map((p) => p.end()));
    }
    // a backend reports its counts when it goes idle or exits; give the exits a moment to land
    await new Promise((r) => setTimeout(r, 1500));
    expect((await deadlocks()) - before).toBe(0);
  }, 110_000);
});
