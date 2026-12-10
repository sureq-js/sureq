import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// Worker events as a queue on Postgres emits them, with several slots racing for the same jobs.

let url: string;
let schema: string;

beforeAll(async () => {
  url = await pgUrl();
  schema = freshSchema('worker_events');
  const pool = new pg.Pool({ connectionString: url, max: 2 });
  try {
    await migrate({ pool, schema });
  } finally {
    await pool.end();
  }
});

afterAll(async () => {
  await dropSchema(url, schema);
});

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

describe('worker events on postgres', () => {
  it('retrying describes the attempt that failed while other slots claim the job again', async () => {
    const store = new PostgresStore({ connectionString: url, schema });
    const queue = new Queue('retrying', { store, namespace: `ns-${randomUUID()}`, logger: false });
    try {
      const attempts: Record<number, number> = {};
      const states = new Set<string>();
      let failed = 0;
      queue.on('retrying', ({ job }) => {
        attempts[job.attempt] = (attempts[job.attempt] ?? 0) + 1;
        states.add(job.state);
      });
      queue.on('failed', () => void failed++);
      await queue.addBulk(Array.from({ length: 40 }, () => ({ data: {}, opts: { maxAttempts: 3, backoff: 0 } })));
      queue.process(() => Promise.reject(new Error('x')), { concurrency: 4 });
      for (let i = 0; i < 400 && failed < 40; i++) await sleep(25);
      expect(failed).toBe(40);
      expect(attempts).toEqual({ 1: 40, 2: 40 });
      expect([...states]).toEqual(['waiting']);
    } finally {
      await queue.close();
      await store.close();
    }
  });
});
