import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

let url: string;
let pool: pg.Pool;
let schema: string;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 2 });
  schema = freshSchema('obliterate');
  await migrate({ pool, schema });
});

afterAll(async () => {
  try {
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

describe('obliterate', () => {
  it('obliterate: a queue that reused one id more times than the page size is removed', async () => {
    const store = new PostgresStore({ connectionString: url, schema });
    const queue = new Queue('q', { store, namespace: `ns-${randomUUID()}`, logger: false });
    try {
      queue.process(async () => 'ok');
      for (let i = 0; i < 30; i++) {
        const { job } = await queue.add({ i }, { id: 'same' });
        await job.finished();
      }
      await queue.obliterate({ force: true, pageSize: 10 });
      expect(await queue.getJob('same')).toBeNull();
    } finally {
      await queue.close();
      await store.close();
    }
  }, 60_000);
});
