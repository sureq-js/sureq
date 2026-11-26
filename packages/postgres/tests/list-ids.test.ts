import { describe, expect, it } from 'vitest';
import type { Pool } from 'pg';
import { StoreRequestError } from '@sureq/core';
import { list } from '../src/ops/read.js';

/** A pool that records each statement and its parameters, and answers no rows. */
function spyPool(): { pool: Pool; calls: { sql: string; params: unknown[] }[] } {
  const calls: { sql: string; params: unknown[] }[] = [];
  const pool = {
    query: async (sql: string, params: unknown[]) => {
      calls.push({ sql, params });
      return { rows: [], rowCount: 0 };
    },
  } as unknown as Pool;
  return { pool, calls };
}

const scope = { namespace: 'ns', queue: 'q' };
const ids = (n: number): string[] => Array.from({ length: n }, (_, i) => `job-${i}`);

describe('list by ids', () => {
  it('listIds: one statement reads 1000 ids', async () => {
    const { pool, calls } = spyPool();
    expect(await list({ pool, schema: 's' }, scope, { ids: ids(1000) })).toEqual([]);
    expect(calls).toHaveLength(1);
    expect(calls[0]!.sql).toMatch(/id = ANY\(\$3::text\[\]\)/);
    expect(calls[0]!.params.slice(0, 3)).toEqual(['ns', 'q', ids(1000)]);
  });

  it('listIds: refuses 1001 ids before sending SQL', async () => {
    const { pool, calls } = spyPool();
    await expect(list({ pool, schema: 's' }, scope, { ids: ids(1001) })).rejects.toBeInstanceOf(StoreRequestError);
    expect(calls).toHaveLength(0);
  });

  it('listIds: refuses no ids, a repeated id, an empty id, another field before sending SQL', async () => {
    const { pool, calls } = spyPool();
    const ctx = { pool, schema: 's' };
    for (const req of [{ ids: [] }, { ids: ['a', 'a'] }, { ids: [''] }, { ids: [1] }, { ids: 'a' }, { ids: ['a'], limit: 5 }]) {
      await expect(list(ctx, scope, req as never)).rejects.toBeInstanceOf(StoreRequestError);
    }
    expect(calls).toHaveLength(0);
  });
});
