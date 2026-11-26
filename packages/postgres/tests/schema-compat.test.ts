import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { StoreFormatError } from '@sureq/core';
import type { NewJob } from '@sureq/core';
import { schemaCompat } from '../src/index.js';
import { PostgresStore } from '../src/index.js';
import { SHIPPED } from '../src/migrations/files.js';
import { migrate } from '../src/migrations/runner.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

let url: string;
let pool: pg.Pool;
const made: string[] = [];

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
});

afterAll(async () => {
  try {
    for (const s of made) await dropSchema(url, s);
  } finally {
    await pool.end();
  }
});

async function migrated(): Promise<string> {
  const schema = freshSchema('compat');
  made.push(schema);
  await migrate({ pool, schema });
  return schema;
}

async function addMigrationRow(schema: string, additive: boolean, minReader: number): Promise<void> {
  await pool.query(
    `INSERT INTO "${schema}".sureq_migrations (version, name, checksum, additive, min_reader_version) VALUES (2, 'future', 'x', $1, $2)`,
    [additive, minReader],
  );
}

const job = (): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3 });

describe('schema compatibility', () => {
  it('upgrade: schemaCompat.required <= writes <= supportedMax', () => {
    expect(schemaCompat.required).toBeLessThanOrEqual(schemaCompat.writes);
    expect(schemaCompat.writes).toBeLessThanOrEqual(schemaCompat.supportedMax);
    expect(schemaCompat.writes).toBe(Math.max(...SHIPPED.map((m) => m.version)));
  });

  it('upgrade: a store exposes schemaCompat', () => {
    const store = new PostgresStore({ connectionString: 'postgres://localhost/none', listen: false });
    expect(store.schemaCompat).toEqual(schemaCompat);
  });

  it('upgrade: a newer additive migration is accepted', async () => {
    const schema = await migrated();
    await addMigrationRow(schema, true, 0);
    const store = new PostgresStore({ connectionString: url, schema, listen: false });
    try {
      await store.open();
      const [outcome] = await store.add({ namespace: 'ns', queue: 'q' }, [job()]);
      expect(outcome?.status).toBe('added');
    } finally {
      await store.close();
    }
  });

  it('upgrade: a newer non-additive migration is refused and nothing is written', async () => {
    const schema = await migrated();
    await addMigrationRow(schema, false, 2);
    const count = async (table: string): Promise<number> =>
      Number((await pool.query<{ n: string }>(`SELECT count(*) AS n FROM "${schema}".${table}`)).rows[0]?.n);
    const before = [await count('jobs'), await count('queues')];
    const store = new PostgresStore({ connectionString: url, schema, listen: false });
    const error = await store.open().then(() => undefined, (e: unknown) => e);
    expect(error).toBeInstanceOf(StoreFormatError);
    expect(error).toMatchObject({ reason: 'too-new', found: 2, supported: 1 });
    await store.close();
    expect([await count('jobs'), await count('queues')]).toEqual(before);
  });
});
