import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { InvalidOptionError, Queue, StoreFormatError, StoreRequestError, StoreUnavailableError, StoreVersionError } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { checkServerVersion, connectionParams } from '../src/connection.js';
import { clockCte } from '../src/sql/clock.js';
import { resolveOptions } from '../src/options.js';
import { PostgresStore, poolOf, setCloseDeadline } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { recordSql } from './helpers/record.js';

let url: string;
let pool: pg.Pool;
let schema: string;
const made: string[] = [];

function schemaName(prefix?: string): string {
  const name = freshSchema(prefix);
  made.push(name);
  return name;
}

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 10 });
  schema = schemaName();
  await migrate({ pool, schema });
});

afterAll(async () => {
  try {
    for (const s of made) await dropSchema(url, s);
  } finally {
    await pool.end();
  }
});

async function caught(run: () => unknown): Promise<unknown> {
  try {
    await run();
  } catch (error) {
    return error;
  }
  return undefined;
}

describe('lifecycle', () => {
  it('pg: unsupported server version throws StoreVersionError', () => {
    const error = (() => {
      try {
        checkServerVersion(140010);
      } catch (e) {
        return e;
      }
      return undefined;
    })();
    expect(error).toBeInstanceOf(StoreVersionError);
    expect(error).toMatchObject({ found: '14.10', minimum: '15' });
    expect(checkServerVersion(150000)).toBeUndefined();
    expect(checkServerVersion(180003)).toBeUndefined();
    expect(checkServerVersion(190000)).toMatchObject({ code: 'PG_SERVER_VERSION_UNTESTED' });
  });

  it('pg: open on an unmigrated schema throws StoreFormatError', async () => {
    const empty = schemaName();
    const own = new PostgresStore({ connectionString: url, schema: empty, listen: false });
    const error = await caught(() => own.open());
    expect(error).toBeInstanceOf(StoreFormatError);
    expect(error).toMatchObject({ reason: 'missing', recordKind: 'schema' });
    // A failed open leaves nothing behind: the store is not open and its own pool is gone.
    expect(poolOf(own)).toBeUndefined();
    expect(await caught(() => own.now())).toBeInstanceOf(StoreRequestError);
    await own.close();
  });

  it('pg: ready on a database that does not exist fails at once, without waiting out its timeout', async () => {
    const missing = new URL(url);
    missing.pathname = `/sureq_missing_${process.pid}`;
    const own = new PostgresStore({ connectionString: missing.toString(), schema, listen: false });
    const q = new Queue('q', { store: own, logger: false });
    try {
      const started = Date.now();
      const error = await caught(() => q.ready({ timeoutMs: 20_000 }));
      expect(error).toMatchObject({ retryable: false });
      expect(Date.now() - started).toBeLessThan(5_000);
    } finally {
      await q.close();
      await own.close();
    }
  });

  it('pg: close ends only a pool the store created and is idempotent', async () => {
    const userPool = new pg.Pool({ connectionString: url, max: 2 });
    try {
      const given = new PostgresStore({ pool: userPool, schema, listen: false });
      await given.open();
      await given.open();
      expect(poolOf(given)).toBe(userPool);
      await given.close();
      await given.close();
      expect(userPool.ended).toBe(false);
      expect((await userPool.query<{ one: number }>('SELECT 1 AS one')).rows[0]?.one).toBe(1);
      expect(await caught(() => given.now())).toBeInstanceOf(StoreRequestError);

      const own = new PostgresStore({ connectionString: url, schema, listen: false });
      await Promise.all([own.open(), own.open()]);
      const created = poolOf(own);
      expect(created).toBeDefined();
      expect(created).not.toBe(userPool);
      await own.close();
      expect(created?.ended).toBe(true);
      await own.close();
      expect(await caught(() => own.now())).toBeInstanceOf(StoreRequestError);
    } finally {
      await userPool.end();
    }
  });

  it('pg: options reject both pool and connectionString, and unknown keys', () => {
    const both = (() => {
      try {
        new PostgresStore({ pool, connectionString: url });
      } catch (e) {
        return e;
      }
      return undefined;
    })();
    expect(both).toBeInstanceOf(InvalidOptionError);
    expect((both as InvalidOptionError).issues[0]).toMatchObject({ code: 'conflict' });
    expect(() => new PostgresStore({} as never)).toThrow(InvalidOptionError);

    const unknown = (() => {
      try {
        new PostgresStore({ connectionString: url, shema: 'x' } as never);
      } catch (e) {
        return e;
      }
      return undefined;
    })() as InvalidOptionError;
    expect(unknown).toBeInstanceOf(InvalidOptionError);
    expect(unknown.issues).toEqual([expect.objectContaining({ path: 'shema', code: 'unknown_option', suggestion: 'schema' })]);

    for (const bad of [
      { statementTimeoutMs: -1 },
      { statementTimeoutMs: 1.5 },
      { wakeCoalesceMs: 'x' },
      { finalsTtlMs: 0 },
      { listen: 'yes' },
      { listen: { url: 'x' } },
      { schema: '' },
      { applicationName: 3 },
      { clock: 1 },
      { onWarning: 'log' },
      { onWarning: null },
      { applicationName: 'a\0b' },
      { statementTimeoutMs: null },
      { wakeCoalesceMs: null },
      { finalsTtlMs: null },
      { schema: null },
      { applicationName: null },
      { schema: 'a"b' },
      { schema: 'a\nb' },
      { schema: 'a b' },
      { wakeCoalesceMs: 60_001 },
      { finalsTtlMs: 59_999 },
    ]) {
      const [key] = Object.keys(bad);
      const thrown = (() => {
        try {
          new PostgresStore({ connectionString: url, ...bad } as never);
        } catch (e) {
          return e;
        }
        return undefined;
      })();
      expect(thrown, JSON.stringify(bad)).toBeInstanceOf(InvalidOptionError);
      expect((thrown as InvalidOptionError).issues.map((i) => i.path.split('.')[0]), JSON.stringify(bad)).toContain(key);
    }
  });

  it('options: an application name is cut on a character boundary', () => {
    const o = resolveOptions({ connectionString: url, applicationName: 'x'.repeat(61) + '😀😀' });
    expect(o.applicationName).toBe('x'.repeat(61));
    expect(resolveOptions({ connectionString: url, applicationName: 'x'.repeat(60) + '😀' }).applicationName).toBe('x'.repeat(60));
  });

  it('pg: options take the documented defaults', () => {
    const o = resolveOptions({ connectionString: url });
    expect(o).toMatchObject({ schema: 'sureq', listen: {}, statementTimeoutMs: 30_000, wakeCoalesceMs: 10, finalsTtlMs: 600_000 });
    expect(o.applicationName).toMatch(/^sureq:.+/);
    expect(Buffer.byteLength(o.applicationName)).toBeLessThanOrEqual(63);
  });

  it('pg: statement timeout is a connection parameter and no SET LOCAL is issued on single-statement operations', async () => {
    const own = new PostgresStore({ connectionString: url, schema, listen: false, applicationName: 'sureq:test' });
    try {
      const { sql } = await recordSql(async () => {
        await own.open();
        await own.now();
      });
      expect(sql.filter((s) => /\bSET\b/i.test(s))).toEqual([]);
      const client = await poolOf(own)!.connect();
      try {
        const show = async (name: string): Promise<string> =>
          ((await client.query<Record<string, string>>(`SHOW ${name}`)).rows[0] as Record<string, string>)[name] as string;
        expect(await show('statement_timeout')).toBe('30s');
        expect(await show('idle_in_transaction_session_timeout')).toBe('30s');
        expect(await show('default_transaction_isolation')).toBe('read committed');
        expect(await show('search_path')).toBe(`"${schema}"`);
        expect(await show('application_name')).toBe('sureq:test');
      } finally {
        client.release();
      }
    } finally {
      await own.close();
    }
  });

  it('pg: the connection options quote the schema name', () => {
    expect(connectionParams(resolveOptions({ connectionString: url, schema: 'a_b$c' })).options).toBe(
      '-c default_transaction_isolation=read\\ committed -c search_path="a_b$c"',
    );
  });

  it('pg: now() reads the database clock, or the test clock when one is given', async () => {
    const real = new PostgresStore({ pool, schema, listen: false });
    const fake = new PostgresStore({ pool, schema, listen: false, ...({ clock: () => 1_700_000_000_123 } as object) });
    await real.open();
    await fake.open();
    try {
      const before = Date.now();
      const t = await real.now();
      expect(Number.isInteger(t)).toBe(true);
      expect(Math.abs(t - before)).toBeLessThan(60_000);
      expect(await fake.now()).toBe(1_700_000_000_123);
    } finally {
      await real.close();
      await fake.close();
    }
  });

  it('pg: clockCte is a materialised statement clock, with the test clock as a parameter', () => {
    const params: unknown[] = ['x'];
    expect(clockCte(params)).toBe('c AS MATERIALIZED (SELECT clock_timestamp() AS t)');
    expect(params).toEqual(['x']);
    expect(clockCte(params, () => 42)).toBe('c AS MATERIALIZED (SELECT to_timestamp($2 / 1000.0) AS t)');
    expect(params).toEqual(['x', 42]);
  });

  it('pg: capabilities and contract version', () => {
    const store = new PostgresStore({ pool, schema });
    expect(store.contractVersion).toBe(1);
    expect(store.capabilities).toMatchObject({
      transactions: true, skipLocked: true, notify: true, ttl: false, durable: true, shared: true, changeFeed: true,
      externalTransaction: true, migrations: false, singleNode: false, claimConstraints: false, boundedAdd: false, patch: false,
      deadlines: false, queueRecords: false, flows: false, logs: false, archive: false, audit: false, metricsHistory: false,
      listIds: true, limits: { maxIdBytes: 255, maxClaimLimit: 1000 },
    });
    expect(Object.isFrozen(store.capabilities)).toBe(true);
    expect(new PostgresStore({ pool, schema, listen: false }).capabilities.notify).toBe(false);
  });

  it('pg: subscribe with listen false, before open or with a bad scope throws StoreRequestError', async () => {
    const sc = { namespace: 'n', queue: 'q' };
    const quiet = new PostgresStore({ pool, schema, listen: false });
    expect(await caught(() => quiet.subscribe(sc, () => {}))).toBeInstanceOf(StoreRequestError);
    await quiet.open();
    const listening = new PostgresStore({ pool, schema });
    await listening.open();
    try {
      const error = await caught(() => quiet.subscribe(sc, () => {}));
      expect(error).toBeInstanceOf(StoreRequestError);
      expect((error as Error).message).toBe('subscribe needs wake-ups, which listen: false turns off');
      expect(await caught(() => listening.subscribe({ namespace: '', queue: 'q' }, () => {}))).toBeInstanceOf(StoreRequestError);
      expect(await caught(() => listening.subscribe(sc, 'x' as never))).toBeInstanceOf(StoreRequestError);
    } finally {
      await quiet.close();
      await listening.close();
    }
  });

  it('pg: calls before open throw StoreRequestError', async () => {
    const store = new PostgresStore({ pool, schema, listen: false });
    expect(await caught(() => store.now())).toBeInstanceOf(StoreRequestError);
  });

  it('pg: open refuses a pool whose transactions are not read committed', async () => {
    const strict = new pg.Pool({ connectionString: url, max: 2, options: '-c default_transaction_isolation=repeatable\\ read' });
    const store = new PostgresStore({ pool: strict, schema, listen: false });
    try {
      const error = await caught(() => store.open());
      expect(error).toBeInstanceOf(InvalidOptionError);
      expect((error as InvalidOptionError).issues[0]).toMatchObject({ path: 'pool', code: 'invalid_value' });
      expect(await caught(() => store.now())).toBeInstanceOf(StoreRequestError);
    } finally {
      await store.close();
      await strict.end();
    }
  });

  it('pg: open warns when synchronous_commit is off', async () => {
    const lax = new pg.Pool({ connectionString: url, max: 2, options: '-c synchronous_commit=off' });
    const warnings: { code: string; message: string }[] = [];
    const store = new PostgresStore({ pool: lax, schema, listen: false, onWarning: (w) => warnings.push(w) });
    try {
      await store.open();
      expect(warnings.map((w) => w.code)).toEqual(['PG_SYNCHRONOUS_COMMIT_OFF']);
      const quiet: unknown[] = [];
      const normal = new PostgresStore({ pool, schema, listen: false, onWarning: (w) => quiet.push(w) });
      await normal.open();
      await normal.close();
      expect(quiet).toEqual([]);
    } finally {
      await store.close();
      await lax.end();
    }
  });

  it('pg: close returns within its deadline while a statement holds every connection', async () => {
    const applicationName = `sq-close-${Math.random().toString(16).slice(2, 10)}`;
    // no server-side bound: only the close deadline ends the wait
    const store = new PostgresStore({ connectionString: url, schema, listen: false, statementTimeoutMs: 0, applicationName });
    await store.open();
    const sc = { namespace: `close-${applicationName}`, queue: 'q' };
    const job = () => ({ id: Math.random().toString(16).slice(2), data: '{}', formatVersion: 1, maxAttempts: 3 });
    await store.add(sc, [job()]);
    const holder = await pool.connect();
    try {
      await holder.query('BEGIN');
      await holder.query(`SELECT 1 FROM "${schema}".queues WHERE namespace = $1 AND queue = $2 FOR UPDATE`, [sc.namespace, sc.queue]);
      // ten adds wait on the lock, one per connection of the store's pool; the rest wait for a connection
      const calls = Array.from({ length: 13 }, () => store.add(sc, [job()]).then(() => 'ok', (e: unknown) => e));
      const until = Date.now() + 10_000;
      for (;;) {
        const { rows } = await pool.query(
          `SELECT count(*)::int AS n FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock'`,
          [applicationName],
        );
        if (rows[0].n >= 10 || Date.now() > until) break;
        await new Promise((r) => setTimeout(r, 10));
      }
      expect(poolOf(store)?.waitingCount).toBe(3);
      setCloseDeadline(store, 300);
      const started = Date.now();
      await store.close();
      expect(Date.now() - started).toBeLessThan(3000);
      const settled = await Promise.race([
        Promise.all(calls),
        new Promise<'hung'>((r) => setTimeout(() => r('hung'), 3000)),
      ]);
      expect(settled).not.toBe('hung');
      const outcomes = settled as unknown[];
      expect(outcomes.every((o) => o instanceof StoreUnavailableError)).toBe(true);
      // the calls that never got a connection wrote nothing
      expect(outcomes.filter((o) => (o as StoreUnavailableError).outcomeUnknown === false)).toHaveLength(3);
    } finally {
      await holder.query('ROLLBACK').catch(() => {});
      holder.release();
    }
  });

  it('pg: open on an unreachable server throws StoreUnavailableError and leaves no pool', async () => {
    const store = new PostgresStore({ connectionString: 'postgresql://u:p@127.0.0.1:1/x', schema, listen: false });
    const error = await caught(() => store.open());
    expect(error).toBeInstanceOf(StoreUnavailableError);
    expect(poolOf(store)).toBeUndefined();
  });
});
