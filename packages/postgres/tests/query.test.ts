import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import type { Pool } from 'pg';
import { StoreError, StoreUnavailableError } from '@sureq/core';
import { counts } from '../src/ops/read.js';
import { complete } from '../src/ops/finish.js';
import { query } from '../src/sql/query.js';

/** A pool whose first `failures` queries fail with `code`; later ones answer `rows`. */
function fakePool(failures: number, code: string, rows: Record<string, unknown>[] = [{}]): { pool: Pool; calls: () => number } {
  let calls = 0;
  const pool = {
    query: async () => {
      calls += 1;
      if (calls <= failures) throw Object.assign(new Error('could not serialize access: SELECT secret'), { code });
      return { rows, rowCount: rows.length };
    },
  } as unknown as Pool;
  return { pool, calls: () => calls };
}

const scope = { namespace: 'ns', queue: 'q' };

describe('conflict retry', () => {
  it('pg: a serialization failure or deadlock is tried again inside the adapter', async () => {
    for (const code of ['40001', '40P01']) {
      const once = fakePool(1, code, [{ x: 1 }]);
      expect((await query(once.pool, 'SELECT 1')).rows).toEqual([{ x: 1 }]);
      expect(once.calls()).toBe(2);
      // through a store operation: the second try's answer is the operation's answer
      const op = fakePool(1, code, [{ by_state: { waiting: 2 }, due: 0, paused: false }]);
      expect((await counts({ pool: op.pool, schema: 's' }, scope)).waiting).toBe(2);
      expect(op.calls()).toBe(2);
    }
  });

  it('pg: the last conflict surfaces as a retryable StoreError without the driver message', async () => {
    for (const code of ['40001', '40P01']) {
      const read = fakePool(5, code);
      const e = await counts({ pool: read.pool, schema: 's' }, scope).catch((x: unknown) => x);
      expect(read.calls()).toBe(4);
      expect(e).toBeInstanceOf(StoreError);
      expect(e).not.toBeInstanceOf(StoreUnavailableError);
      expect((e as StoreError).retryable).toBe(true);
      expect((e as StoreError).outcomeUnknown).toBe(false);
      expect((e as Error).message).not.toMatch(/secret|SELECT/);
      // a write: rolled back whole, so its outcome is known
      const write = fakePool(5, code);
      const w = await complete({ pool: write.pool, schema: 's', finalsTtlMs: 1000 }, scope, { id: 'a', token: 1, result: null }).catch((x: unknown) => x);
      expect(write.calls()).toBe(4);
      expect(w).toBeInstanceOf(StoreError);
      expect(w).not.toBeInstanceOf(StoreUnavailableError);
      expect((w as StoreError).outcomeUnknown).toBe(false);
    }
  });

  it('pg: other errors are not tried again', async () => {
    const other = fakePool(5, '42P01');
    const e = await counts({ pool: other.pool, schema: 's' }, scope).catch((x: unknown) => x);
    expect(other.calls()).toBe(1);
    expect(e).toBeInstanceOf(StoreError);
    expect(e).not.toBeInstanceOf(StoreUnavailableError);
  });

  it('pg: store operations send their SQL through the shared query helper', () => {
    const dir = join(__dirname, '../src');
    const files = ['store.ts', ...readdirSync(join(dir, 'ops')).map((f) => join('ops', f))];
    for (const file of files) {
      const text = readFileSync(join(dir, file), 'utf8');
      expect(text, file).not.toMatch(/pool\.query\(|pool\.query</);
    }
  });
});
