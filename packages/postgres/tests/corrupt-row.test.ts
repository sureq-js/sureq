import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import pg from 'pg';
import { Queue } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// A stored value whose kind byte is unknown (a hand-edited or damaged row) must cost only its own job: the jobs claimed
// with it run, and it fails for good as unreadable instead of failing the whole claim until every job is a poison pill.

let url: string;
let pool: pg.Pool;
let schema: string;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 2 });
  schema = freshSchema('corrupt');
  await migrate({ pool, schema });
});

afterAll(async () => {
  try {
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

describe('a damaged stored value', () => {
  it('pg: a job whose data has an unknown kind byte fails alone; the jobs claimed with it complete', async () => {
    const store = new PostgresStore({ connectionString: url, schema });
    const q = new Queue<{ n: number }>('q', { store, logger: false });
    try {
      await q.pause();
      for (const id of ['a', 'bad', 'c']) await q.add({ n: 1 }, { id });
      // 0x7b is '{': not one of the kind bytes the store writes
      await pool.query(`UPDATE ${schema}.jobs SET data = '\\x7b6e6f74206a736f6e'::bytea WHERE id = 'bad'`);
      const ran: string[] = [];
      q.process(async (job) => void ran.push(job.id), { concurrency: 3, pollMin: 20, pollMax: 50 });
      await q.resume();
      await vi.waitFor(async () => expect((await q.getCounts()).completed).toBe(2), { timeout: 10_000 });
      await vi.waitFor(async () => expect(await q.countDeadLetters()).toBe(1), { timeout: 10_000 });
      expect(ran.sort()).toEqual(['a', 'c']);
      const { jobs } = await q.getDeadLetters();
      expect(jobs[0]).toMatchObject({ id: 'bad', attempt: 1, crashCount: 0, deadLetter: { reason: 'unrecoverable' }, error: { code: 'DESERIALIZATION_FAILED' } });
    } finally {
      await q.close();
      await store.close();
    }
  });
});
