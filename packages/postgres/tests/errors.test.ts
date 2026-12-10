import { describe, expect, it } from 'vitest';
import { StoreError } from '@sureq/core';
import type { Pool } from 'pg';
import { mapPgError } from '../src/errors.js';
import { runKeyed } from '../src/ops/fenced.js';

const pgError = (code: string) => Object.assign(new globalThis.Error('canceling statement: SELECT secret'), { code });

describe('mapPgError transient codes', () => {
  it('errors: a statement timeout outside a transaction is a retryable StoreError', () => {
    // 57014 statement timeout, 25P03 idle-in-transaction timeout, 57P05 idle-session timeout
    for (const code of ['57014', '25P03', '57P05']) {
      for (const sent of [true, false]) {
        const e = mapPgError(pgError(code), 'complete', sent) as StoreError;
        expect(e, code).toMatchObject({ name: 'StoreError', code: 'STORE_ERROR', retryable: true, outcomeUnknown: sent });
        expect(e.message).not.toMatch(/secret|SELECT/);
      }
    }
  });

  it('errors: a full disk or a dropped database is not retryable but keeps its unknown outcome', () => {
    for (const code of ['53100', '57P04']) {
      expect(mapPgError(pgError(code), 'complete', true), code).toMatchObject({ code: 'STORE_ERROR', retryable: false, outcomeUnknown: true });
      expect(mapPgError(pgError(code), 'complete', false), code).toMatchObject({ retryable: false, outcomeUnknown: false });
    }
  });

  it('errors: a database that does not exist is not retryable', () => {
    expect(mapPgError(pgError('3D000'), 'open', false)).toMatchObject({ retryable: false });
  });

  it('errors: a conflict is a retryable StoreError, not an outage', () => {
    for (const code of ['40P01', '40001']) {
      const e = mapPgError(pgError(code), 'add', true) as StoreError;
      expect(e.code, code).toBe('STORE_ERROR');
      expect(e.retryable).toBe(true);
      expect(e.outcomeUnknown).toBe(false);
    }
  });

  it('errors: a singleton key lost on every try is a retryable conflict', async () => {
    let calls = 0;
    const pool = {
      query: async () => {
        calls += 1;
        throw Object.assign(new globalThis.Error('duplicate key'), { code: '23505', constraint: 'jobs_singleton' });
      },
    } as unknown as Pool;
    const e = (await runKeyed({ pool, schema: 's' }, 'release', () => ({ sql: 'SELECT 1', params: [] })).catch((x: unknown) => x)) as StoreError;
    expect(calls).toBe(3);
    expect(e).toMatchObject({ code: 'STORE_ERROR', retryable: true, outcomeUnknown: false });
  });
});
