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

/** Whether the test role may set superuser-only settings such as deadlock_timeout. */
async function superuser(): Promise<boolean> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    const { rows } = await client.query<{ su: string }>("SELECT current_setting('is_superuser') AS su");
    return rows[0]?.su === 'on';
  } finally {
    await client.end();
  }
}

/**
 * Counts the deadlocks (40P01) the server breaks on this pool's own connections. Other test files share the database,
 * so its database-wide count is not this test's. The store retries a deadlock, so the caller may never see one.
 */
function countDeadlocks(pool: pg.Pool, seen: { n: number }): void {
  pool.on('connect', (client) => {
    const query = client.query.bind(client) as (...args: unknown[]) => unknown;
    (client as unknown as { query: (...args: unknown[]) => unknown }).query = (...args: unknown[]) => {
      const result = query(...args);
      if (result instanceof Promise) result.catch((e: unknown) => { if ((e as { code?: string })?.code === '40P01') seen.n++; });
      return result;
    };
  });
}

describe('add under contention on postgres', () => {
  it('add: concurrent adds of one id while a worker completes it meet no deadlock', async () => {
    const ns = `ns-${randomUUID()}`;
    // a short deadlock_timeout, so a deadlock is found (and the run moves on) in milliseconds rather than a second;
    // only a superuser may set it
    const fast = (await superuser()) ? { options: '-c deadlock_timeout=20ms' } : {};
    const seen = { n: 0 };
    const pools = Array.from({ length: 4 }, () => new pg.Pool({ connectionString: url, max: 6, ...fast }));
    for (const pool of pools) countDeadlocks(pool, seen);
    const stores = pools.map((pool) => new PostgresStore({ pool, schema }));
    const queues = stores.map((store) => new Queue('q', { store, namespace: ns, logger: false }));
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
    expect(seen.n).toBe(0);
  }, 110_000);
});
