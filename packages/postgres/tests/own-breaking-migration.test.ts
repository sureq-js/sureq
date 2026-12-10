import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import pg from 'pg';
import { Queue } from '@sureq/core';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// This file's build ships a second, breaking migration, so the store's own compat is derived from it: the round trip
// migrate → open → add must work, not only verify().
vi.mock('../src/migrations/files.js', async (load) => {
  const real = await load<typeof import('../src/migrations/files.js')>();
  const breaking = real.parseMigration('0002_own.sql', '-- sureq:breaking\nCREATE TABLE IF NOT EXISTS own_breaking (id int);\n');
  return { ...real, SHIPPED: [...real.SHIPPED, breaking] };
});

const { migrate } = await import('../src/migrations/runner.js');
const { PostgresStore, schemaCompat } = await import('../src/index.js');

let url: string;
let pool: pg.Pool;
let schema: string;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 2 });
  schema = freshSchema('own');
});

afterAll(async () => {
  try {
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

describe('a build with its own breaking migration', () => {
  it('migrations: a build opens the schema after its own breaking migration and adds a job', async () => {
    expect(schemaCompat).toEqual({ required: 1, writes: 2, supportedMax: 2 });
    expect((await migrate({ pool, schema })).current).toBe(2);
    const { rows } = await pool.query<{ min: number }>(`SELECT max(min_reader_version) AS min FROM ${schema}.sureq_migrations`);
    expect(rows[0]?.min).toBe(2);
    const store = new PostgresStore({ connectionString: url, schema });
    const q = new Queue<{ n: number }>('q', { store, logger: false });
    try {
      await q.ready();
      const { added, job } = await q.add({ n: 1 }, { id: 'a' });
      expect(added).toBe(true);
      expect((await q.getJob(job.id))?.state).toBe('waiting');
    } finally {
      await q.close();
      await store.close();
    }
  });
});
