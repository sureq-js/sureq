import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { InvalidOptionError, MigrationChecksumError, MigrationLockTimeoutError, StoreError, StoreFormatError, StoreUnavailableError } from '@sureq/core';
import { migrate, printSql, status, verify } from '../src/migrations/runner.js';
import { parseMigration, SHIPPED, type Migration } from '../src/migrations/files.js';
import { compatOf } from '../src/compat.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { fixtureSet } from './helpers/migrations.js';

let url: string;
let pool: pg.Pool;
const made: string[] = [];

function schemaName(prefix?: string): string {
  const name = freshSchema(prefix);
  made.push(name);
  return name;
}

async function rows<T extends pg.QueryResultRow>(sql: string, params: unknown[] = []): Promise<T[]> {
  return (await pool.query<T>(sql, params)).rows;
}

async function tableExists(schema: string, table: string): Promise<boolean> {
  const r = await rows<{ ok: boolean }>(`SELECT to_regclass($1) IS NOT NULL AS ok`, [`"${schema.replace(/"/g, '""')}".${table}`]);
  return r[0]?.ok === true;
}

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 40 });
});

afterAll(async () => {
  try {
    for (const s of made) await dropSchema(url, s);
  } finally {
    await pool.end();
  }
});

async function formatError(run: Promise<unknown>): Promise<StoreFormatError> {
  const error = await run.then(() => undefined, (e: unknown) => e);
  expect(error).toBeInstanceOf(StoreFormatError);
  return error as StoreFormatError;
}

describe('migrations', () => {
  it('migrations: fresh database reaches latest version', async () => {
    const schema = schemaName();
    const migrations = fixtureSet('basic');
    const report = await migrate({ pool, schema, migrations });
    expect(report).toMatchObject({ applied: [1, 2, 3], skipped: [], current: 3 });
    expect(await status({ pool, schema, migrations })).toEqual({ current: 3, latest: 3, pending: [], checksumOk: true });
    await verify({ pool, schema });
    expect(await tableExists(schema, 't_three')).toBe(true);
    const again = await migrate({ pool, schema, migrations });
    expect(again).toMatchObject({ applied: [], skipped: [1, 2, 3], current: 3 });
  });

  it('migrations: a fresh install leaves no table unanalyzed, so the first burst gets index plans', async () => {
    // reltuples -1 is a table Postgres never analyzed: its planner guesses can scan a whole queue for each add
    const schema = schemaName('analyze');
    await migrate({ pool, schema });
    const tables = await rows<{ relname: string; reltuples: number }>(
      `SELECT c.relname, c.reltuples FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relkind = 'r'`,
      [schema],
    );
    expect(tables.map((t) => t.relname)).toContain('jobs');
    expect(tables.filter((t) => t.reltuples < 0).map((t) => t.relname)).toEqual([]);
  });

  it('migrations: 20 concurrent migrate calls apply each migration exactly once', async () => {
    const schema = schemaName();
    const migrations = fixtureSet('basic');
    const reports = await Promise.all(Array.from({ length: 20 }, () => migrate({ connectionString: url, schema, migrations })));
    const applied = reports.flatMap((r) => r.applied).sort();
    expect(applied).toEqual([1, 2, 3]);
    const stored = await rows<{ version: number; applied_by: string }>(`SELECT version, applied_by FROM "${schema}".sureq_migrations ORDER BY version`);
    expect(stored.map((r) => r.version)).toEqual([1, 2, 3]);
    expect(new Set(stored.map((r) => r.applied_by)).size).toBe(1);
  });

  it('migrations: concurrent migrate while a pod runs verify never errors or deadlocks', async () => {
    const schema = schemaName();
    const migrations = fixtureSet('basic');
    await migrate({ pool, schema, migrations, target: 1 });
    let running = true;
    const seen: unknown[] = [];
    const prober = (async () => {
      while (running) {
        try {
          await verify({ pool, schema });
        } catch (e) {
          seen.push(e);
        }
      }
    })();
    try {
      await Promise.all(Array.from({ length: 5 }, () => migrate({ pool, schema, migrations })));
    } finally {
      running = false;
      await prober;
    }
    expect(seen).toEqual([]);
    expect((await status({ pool, schema, migrations })).current).toBe(3);
  });

  it('migrations: verify throws StoreFormatError on an unmigrated database', async () => {
    const schema = schemaName();
    const missingSchema = await formatError(verify({ pool, schema }));
    expect(missingSchema).toMatchObject({ reason: 'missing', recordKind: 'schema', found: null, supported: 1 });
    await pool.query(
      `CREATE SCHEMA "${schema}"; CREATE TABLE "${schema}".sureq_migrations (version int primary key, name text, checksum text, additive boolean not null, min_reader_version int not null, applied_at timestamptz default now(), applied_by text)`,
    );
    const emptyTable = await formatError(verify({ pool, schema }));
    expect(emptyTable).toMatchObject({ reason: 'missing', recordKind: 'schema' });
  });

  it('migrations: verify throws StoreFormatError for a non-additive newer schema', async () => {
    const schema = schemaName();
    await migrate({ pool, schema, migrations: fixtureSet('breaking') });
    const error = await formatError(verify({ pool, schema }));
    expect(error).toMatchObject({ reason: 'too-new', recordKind: 'schema', found: 2, supported: 1 });
  });

  it('migrations: verify accepts a newer additive schema (min_reader_version 0)', async () => {
    const schema = schemaName();
    await migrate({ pool, schema, migrations: fixtureSet('basic') });
    await expect(verify({ pool, schema })).resolves.toBeUndefined();
  });

  it('migrations: verify refuses a newer schema whose migration has min_reader_version above supportedMax', async () => {
    const schema = schemaName();
    await migrate({ pool, schema, migrations: fixtureSet('basic') });
    await pool.query(`UPDATE "${schema}".sureq_migrations SET min_reader_version = 7 WHERE version = 3`);
    const error = await formatError(verify({ connectionString: url, schema }));
    expect(error).toMatchObject({ reason: 'too-new', found: 7, supported: 1 });
  });

  it('migrations: every migration row records additive and min_reader_version', async () => {
    const additive = schemaName();
    await migrate({ pool, schema: additive, migrations: fixtureSet('basic') });
    const a = await rows(`SELECT version, name, additive, min_reader_version, length(checksum) AS len FROM "${additive}".sureq_migrations ORDER BY version`);
    expect(a).toEqual([
      { version: 1, name: 'one', additive: true, min_reader_version: 0, len: 64 },
      { version: 2, name: 'two', additive: true, min_reader_version: 0, len: 64 },
      { version: 3, name: 'three', additive: true, min_reader_version: 0, len: 64 },
    ]);
    const breaking = schemaName();
    await migrate({ pool, schema: breaking, migrations: fixtureSet('breaking') });
    const b = await rows(`SELECT version, additive, min_reader_version FROM "${breaking}".sureq_migrations ORDER BY version`);
    expect(b).toEqual([
      { version: 1, additive: true, min_reader_version: 0 },
      { version: 2, additive: false, min_reader_version: 2 },
    ]);
  });

  it('migrations: edited applied migration throws MigrationChecksumError', async () => {
    const schema = schemaName();
    const migrations = fixtureSet('basic');
    await migrate({ pool, schema, migrations, target: 2 });
    const edited: Migration[] = migrations.map((m) =>
      m.version === 2 ? parseMigration('0002_two.sql', `${m.sql}-- edited\n`) : m,
    );
    const error = await migrate({ pool, schema, migrations: edited }).then(() => undefined, (e: unknown) => e);
    expect(error).toBeInstanceOf(MigrationChecksumError);
    expect((error as MigrationChecksumError).version).toBe(2);
    expect(await status({ pool, schema, migrations: edited })).toMatchObject({ current: 2, pending: [3], checksumOk: false });
    expect(await tableExists(schema, 't_three')).toBe(false);
  });

  it('migrations: failed migration rolls back and later ones are not attempted', async () => {
    const schema = schemaName();
    const error = await migrate({ pool, schema, migrations: fixtureSet('broken') }).then(() => undefined, (e: unknown) => e);
    expect(error).toBeInstanceOf(StoreError);
    expect(String((error as Error).message)).not.toMatch(/THIS IS NOT SQL|CREATE TABLE/);
    const versions = await rows<{ version: number }>(`SELECT version FROM "${schema}".sureq_migrations ORDER BY version`);
    expect(versions.map((r) => r.version)).toEqual([1]);
    expect(await tableExists(schema, 't_two')).toBe(false);
    expect(await tableExists(schema, 't_three')).toBe(false);
  });

  it('migrations: failed first migration leaves no schema behind', async () => {
    const schema = schemaName();
    const bad = [parseMigration('0001_bad.sql', '-- sureq:additive\nTHIS IS NOT SQL;\n')];
    await expect(migrate({ pool, schema, migrations: bad })).rejects.toBeInstanceOf(StoreError);
    const found = await rows(`SELECT 1 FROM pg_namespace WHERE nspname = $1`, [schema]);
    expect(found).toEqual([]);
  });

  it('migrations: no-transaction migration is re-runnable after a crash', async () => {
    const schema = schemaName();
    const crashing = [parseMigration('0001_x.sql', '-- sureq:no-transaction\n-- sureq:additive\nCREATE TABLE IF NOT EXISTS nt_a (id int);\nTHIS IS NOT SQL;\n')];
    await expect(migrate({ pool, schema, migrations: crashing })).rejects.toBeInstanceOf(StoreError);
    expect(await rows(`SELECT version FROM "${schema}".sureq_migrations`)).toEqual([]);
    expect(await tableExists(schema, 'nt_a')).toBe(true);
    const fixed = fixtureSet('notx');
    expect(fixed[0]?.transactional).toBe(false);
    const first = await migrate({ pool, schema, migrations: fixed });
    expect(first.applied).toEqual([1]);
    expect(await migrate({ pool, schema, migrations: fixed })).toMatchObject({ applied: [], skipped: [1] });
  });

  it('migrations: dryRun and print return SQL and change nothing', async () => {
    const schema = schemaName();
    const migrations = fixtureSet('basic');
    const report = await migrate({ pool, schema, migrations, dryRun: true });
    expect(report).toMatchObject({ applied: [], current: 0 });
    expect(report.sql).toBeDefined();
    const sql = report.sql ?? [];
    expect(sql.length).toBeGreaterThan(0);
    expect(sql.join('\n')).toContain('CREATE TABLE t_two');
    expect(sql.join('\n')).toContain('sureq_migrations');
    expect(await rows(`SELECT 1 FROM pg_namespace WHERE nspname = $1`, [schema])).toEqual([]);
    // Applying the printed SQL by hand yields a schema that passes verify and status.
    await pool.query(sql.join('\n'));
    expect(await status({ pool, schema, migrations })).toEqual({ current: 3, latest: 3, pending: [], checksumOk: true });
    await verify({ pool, schema });
    expect((await migrate({ pool, schema, migrations, dryRun: true })).sql).toEqual([]);
  });

  it('migrations: custom schema name isolates two installs', async () => {
    const one = schemaName('one');
    const two = schemaName('two');
    await migrate({ pool, schema: one, migrations: fixtureSet('basic') });
    await migrate({ pool, schema: two, migrations: fixtureSet('breaking') });
    expect((await status({ pool, schema: one, migrations: fixtureSet('basic') })).current).toBe(3);
    expect((await status({ pool, schema: two, migrations: fixtureSet('breaking') })).current).toBe(2);
    expect(await tableExists(one, 't_three')).toBe(true);
    expect(await tableExists(two, 't_three')).toBe(false);
  });

  it('migrations: lock timeout throws MigrationLockTimeoutError', async () => {
    const schema = schemaName();
    const holder = new pg.Client({ connectionString: url });
    await holder.connect();
    try {
      await holder.query(`SELECT pg_advisory_lock(hashtextextended('sureq_migrate:' || $1::text, 0))`, [schema]);
      const error = await migrate({ pool, schema, migrations: fixtureSet('basic'), lockTimeoutMs: 200 }).then(() => undefined, (e: unknown) => e);
      expect(error).toBeInstanceOf(MigrationLockTimeoutError);
      expect((error as MigrationLockTimeoutError).waitedMs).toBe(200);
      expect(await rows(`SELECT 1 FROM pg_namespace WHERE nspname = $1`, [schema])).toEqual([]);
    } finally {
      await holder.end();
    }
    expect((await migrate({ pool, schema, migrations: fixtureSet('basic'), lockTimeoutMs: 5000 })).current).toBe(3);
  });

  it('migrations: a schema name with uppercase works end to end', async () => {
    const schema = 'Sureq_Test';
    const migrations = fixtureSet('basic');
    const cleanup = new pg.Client({ connectionString: url });
    await cleanup.connect();
    try {
      await cleanup.query(`DROP SCHEMA IF EXISTS "Sureq_Test" CASCADE`);
      expect(await migrate({ pool, schema, migrations })).toMatchObject({ applied: [1, 2, 3], current: 3 });
      expect(await migrate({ connectionString: url, schema, migrations })).toMatchObject({ applied: [], current: 3 });
      expect(await status({ pool, schema, migrations })).toMatchObject({ current: 3, checksumOk: true });
      await verify({ pool, schema });
      const lowered = await cleanup.query(`SELECT 1 FROM pg_namespace WHERE nspname = 'sureq_test'`);
      expect(lowered.rowCount).toBe(0);
    } finally {
      try {
        await cleanup.query(`DROP SCHEMA IF EXISTS "Sureq_Test" CASCADE`);
      } finally {
        await cleanup.end();
      }
    }
  });

  it('migrations: dryRun output for a first no-transaction file bootstraps in its own transaction', async () => {
    const schema = schemaName();
    const migrations = fixtureSet('notx');
    const sql = (await migrate({ pool, schema, migrations, dryRun: true })).sql ?? [];
    expect(sql[0]).toMatch(/^SET search_path TO [^\n]+;\nBEGIN;\nCREATE SCHEMA IF NOT EXISTS/);
    expect(sql[0]).toMatch(/COMMIT;$/);
    expect(sql[1]).toContain('runs outside a transaction');
    expect(sql[1]).not.toContain('BEGIN;');
    expect(await rows(`SELECT 1 FROM pg_namespace WHERE nspname = $1`, [schema])).toEqual([]);
  });

  it('migrations: an unreachable database gives StoreUnavailableError from migrate, status and verify', async () => {
    const connectionString = 'postgresql://postgres:postgres@127.0.0.1:1/postgres';
    const migrations = fixtureSet('basic');
    const runs = [
      migrate({ connectionString, migrations }),
      migrate({ connectionString, migrations, dryRun: true }),
      status({ connectionString, migrations }),
      verify({ connectionString }),
    ];
    for (const run of runs) {
      const error = await run.then(() => undefined, (e: unknown) => e);
      expect(error).toBeInstanceOf(StoreUnavailableError);
      expect((error as StoreUnavailableError).outcomeUnknown).toBe(false);
    }
  });

  it('migrations: an unknown or misspelt sureq directive is rejected', () => {
    for (const header of ['-- sureq: breaking', '-- sureq:breakng', '--sureq:Breaking', '-- sureq:no-transactions']) {
      expect(() => parseMigration('0001_a.sql', `${header}\nSELECT 1;\n`)).toThrow(/directive/);
    }
    expect(parseMigration('0001_a.sql', '--  sureq:breaking  \nSELECT 1;\n').additive).toBe(false);
  });

  it('migrations: an indented or no-space directive is read, and an upper-case one is rejected', () => {
    expect(parseMigration('0001_a.sql', '  -- sureq:breaking\nSELECT 1;\n').additive).toBe(false);
    expect(parseMigration('0001_a.sql', '\t--sureq:breaking\nSELECT 1;\n').additive).toBe(false);
    expect(parseMigration('0001_a.sql', '--sureq:breaking\nSELECT 1;\n').additive).toBe(false);
    expect(parseMigration('0001_a.sql', '-- a comment\n  -- sureq:no-transaction\n-- sureq:additive\nSELECT 1;\n').transactional).toBe(false);
    for (const header of ['-- SUREQ:breaking', '  -- Sureq:breaking', '--SUREQ:BREAKING']) {
      expect(() => parseMigration('0001_a.sql', `${header}\nSELECT 1;\n`)).toThrow(/directive/);
    }
  });
  it('migrations: a build opens the schema after its own breaking migration', async () => {
    const schema = schemaName('own');
    const migrations = [SHIPPED[0] as Migration, parseMigration('0002_x.sql', '-- sureq:breaking\nCREATE TABLE t_x (id int);\n')];
    expect(compatOf(migrations)).toEqual({ required: 1, writes: 2, supportedMax: 2 });
    await migrate({ pool, schema, migrations });
    await expect(verify({ pool, schema, migrations })).resolves.toBeUndefined();
  });

  it('migrations: a file without a directive is refused', () => {
    expect(() => parseMigration('0001_a.sql', 'SELECT 1;\n')).toThrow(/sureq:additive or sureq:breaking/);
    expect(() => parseMigration('0001_a.sql', '-- sureq:no-transaction\nSELECT 1;\n')).toThrow(/sureq:additive or sureq:breaking/);
  });

  it('migrations: a no-transaction file with a dollar-quoted body is refused', () => {
    const head = '-- sureq:no-transaction\n-- sureq:additive\n';
    expect(() => parseMigration('0001_a.sql', `${head}DO $$ BEGIN PERFORM 1; END $$;\n`)).toThrow(/dollar/);
    expect(() => parseMigration('0001_a.sql', `${head}DO $body$ BEGIN\n  PERFORM 1;\nEND $body$;\n`)).toThrow(/dollar/);
    expect(parseMigration('0001_a.sql', '-- sureq:additive\nDO $$ BEGIN PERFORM 1; END $$;\n').transactional).toBe(true);
  });

  it('migrations: a changed backend under the lock stops the run', async () => {
    const schema = schemaName('moved');
    const backing = new pg.Pool({ connectionString: url, max: 2 });
    let releasedBroken: boolean | undefined;
    try {
      // A transaction pooler: after the lock statement, the next statements land on another server connection.
      const moving = {
        connect: async () => {
          const a = await backing.connect();
          const b = await backing.connect();
          let current = a;
          return {
            query: async (...args: Parameters<pg.PoolClient['query']>) => {
              const result = await (current.query as (...x: unknown[]) => Promise<unknown>)(...args);
              if (String(args[0]).includes('pg_advisory_lock(')) current = b;
              return result;
            },
            release: (broken?: boolean) => {
              releasedBroken = broken;
              a.release(broken);
              b.release(broken);
            },
          };
        },
      } as unknown as pg.Pool;
      const error = await migrate({ pool: moving, schema, migrations: fixtureSet('basic') }).then(() => undefined, (e: unknown) => e);
      expect(error).toBeInstanceOf(StoreError);
      expect((error as Error).message).toContain('the connection changed under the migration lock; run migrate on a direct or session-mode connection');
      expect(await rows(`SELECT 1 FROM pg_namespace WHERE nspname = $1`, [schema])).toEqual([]);
      expect(releasedBroken).toBe(true);
    } finally {
      await backing.end();
    }
    // true for this fake pool only: ending it closes the server connection; a real pooler may keep the lock held
    expect((await migrate({ pool, schema, migrations: fixtureSet('basic'), lockTimeoutMs: 2000 })).current).toBe(3);
  });

  it('migrations: two runs sharing one server connection do not both migrate', async () => {
    const schema = schemaName('shared');
    const shared = new pg.Client({ connectionString: url });
    await shared.connect();
    try {
      // A transaction pooler reusing one server connection: the lock is re-entrant there, so both runs would get it.
      const sharing = {
        connect: async () => ({ query: shared.query.bind(shared), release: () => {} }),
      } as unknown as pg.Pool;
      const migrations = fixtureSet('basic');
      const results = await Promise.allSettled([migrate({ pool: sharing, schema, migrations }), migrate({ pool: sharing, schema, migrations })]);
      const done = results.filter((r) => r.status === 'fulfilled');
      const failed = results.filter((r): r is PromiseRejectedResult => r.status === 'rejected');
      expect(done.length).toBe(1);
      expect(failed.length).toBe(1);
      expect(failed[0]?.reason).toBeInstanceOf(StoreError);
      expect(String((failed[0]?.reason as Error).message)).toContain('another migrate holds the migration lock on this connection');
      expect((await status({ pool, schema, migrations })).current).toBe(3);
      expect((await shared.query(`SELECT count(*)::int AS n FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()`)).rows[0]).toEqual({ n: 0 });
    } finally {
      await shared.end();
    }
  });

  it('migrations: migrate, print and status refuse a schema name the store cannot open', async () => {
    for (const schema of ['Sureq-Test', '1abc', 'a b']) {
      await expect(migrate({ pool, schema, migrations: fixtureSet('basic') })).rejects.toBeInstanceOf(InvalidOptionError);
      expect(() => printSql({ schema })).toThrow(InvalidOptionError);
      await expect(status({ pool, schema })).rejects.toBeInstanceOf(InvalidOptionError);
    }
    expect(printSql({ schema: 'Ok_$1' }).length).toBeGreaterThan(0);
  });

  it('migrations: migrate, print and status refuse a non-string schema with InvalidOptionError', async () => {
    for (const schema of [true, Number.NaN, 5, null] as unknown as string[]) {
      await expect(migrate({ pool, schema, migrations: fixtureSet('basic') })).rejects.toBeInstanceOf(InvalidOptionError);
      expect(() => printSql({ schema })).toThrow(InvalidOptionError);
      await expect(status({ pool, schema })).rejects.toBeInstanceOf(InvalidOptionError);
    }
  });

  it('migrations: migrate refuses null, wrongly typed and unknown options before it touches the database', async () => {
    const schema = schemaName('mopts');
    for (const bad of [
      { dryRun: null },
      { dryRun: 0 },
      { dryRun: 'yes' },
      { target: null },
      { target: '1' },
      { lockTimeoutMs: null },
      { pool: null },
      { dryrun: true },
    ]) {
      await expect(migrate({ pool, schema, ...(bad as object) }), JSON.stringify(bad)).rejects.toBeInstanceOf(InvalidOptionError);
    }
    expect(await tableExists(schema, 'sureq_migrations')).toBe(false);
    await expect(status({ pool, schema, target: 1 } as never)).rejects.toBeInstanceOf(InvalidOptionError);
  });
});
