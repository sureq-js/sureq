import { randomUUID } from 'node:crypto';
import type pg from 'pg';
import type { Pool } from 'pg';
import { InvalidOptionError, MigrationChecksumError, MigrationLockTimeoutError, StoreError, StoreFormatError, isSureQError } from '@sureq/core';
import { compatOf, schemaCompat } from '../compat.js';
import { lease, withLease, checkConnectionOptions } from '../connection.js';
import { mapPgError } from '../errors.js';
import { quoteIdent, quoteSchema } from '../sql/ident.js';
import { SHIPPED, type Migration } from './files.js';
import { SQLSTATE } from '../sql/codes.js';

/** Options of `migrate`. Give exactly one of `pool` and `connectionString`. */
export interface MigrateOptions {
  /** A `pg` pool you own; it is not ended. */
  pool?: Pool;
  /** Where to connect; the connection is closed when the call ends. */
  connectionString?: string;
  /** Default `'sureq'`. */
  schema?: string;
  /** Default: the latest shipped version. */
  target?: number;
  /** Return the SQL and execute nothing. */
  dryRun?: boolean;
  /** How long to wait for the migration lock. Default 60 000. */
  lockTimeoutMs?: number;
}
/** What `migrate` did. */
export interface MigrationReport {
  /** Versions this call applied; empty with `dryRun`. */
  applied: number[];
  /** Versions up to the target that were already applied. */
  skipped: number[];
  /** The newest applied version when the call ends; `0` when none is. */
  current: number;
  /** With `dryRun`: the SQL that would run, in order. */
  sql?: string[];
}
/** Options of `status` and `verify`. Give exactly one of `pool` and `connectionString`. */
export interface StatusOptions {
  /** A `pg` pool you own; it is not ended. */
  pool?: Pool;
  /** Where to connect; the connection is closed when the call ends. */
  connectionString?: string;
  /** Default `'sureq'`. */
  schema?: string;
}
/** Options of `verify`: the same as those of `status`. */
export type VerifyOptions = StatusOptions;
/** The migrations of a schema. */
export interface MigrationStatus {
  /** The newest applied version; `0` when none is. */
  current: number;
  /** The newest version this build ships. */
  latest: number;
  /** Shipped versions not applied yet. */
  pending: number[];
  /** Whether every applied migration still matches the file this build ships. */
  checksumOk: boolean;
}

/** Options that tests use to substitute a migration set; not part of the public types. */
export interface InternalMigrationOptions {
  migrations?: readonly Migration[];
}

const DEFAULT_SCHEMA = 'sureq';
const DEFAULT_LOCK_TIMEOUT_MS = 60_000;
const TABLE = 'sureq_migrations';

interface AppliedRow {
  version: number;
  checksum: string | null;
}

function invalid(path: string, message: string): never {
  throw new InvalidOptionError('@sureq/postgres', [{ path, code: 'invalid_value', message }]);
}

const OPTION_TYPES: Record<string, string> = {
  pool: 'object',
  connectionString: 'string',
  schema: 'string',
  target: 'number',
  dryRun: 'boolean',
  lockTimeoutMs: 'number',
};

/** Refuses an unknown key, a null and a value of the wrong type, as the store constructor does: a `dryRun: 0` must not migrate. */
function checkOptions(opts: unknown, keys: readonly string[]): void {
  if (typeof opts !== 'object' || opts === null) invalid('options', 'options must be an object');
  for (const [key, value] of Object.entries(opts)) {
    if (key === 'migrations' || value === undefined) continue;
    if (!keys.includes(key)) invalid(key, `unknown option ${key}; expected one of ${keys.join(', ')}`);
    if (value === null || typeof value !== OPTION_TYPES[key]) invalid(key, `${key} must be a ${OPTION_TYPES[key]}`);
  }
}

const MIGRATE_KEYS = ['pool', 'connectionString', 'schema', 'target', 'dryRun', 'lockTimeoutMs'];
const STATUS_KEYS = ['pool', 'connectionString', 'schema'];

function sqlText(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function bootstrapSql(schema: string): string {
  const s = quoteIdent(schema);
  return (
    `CREATE SCHEMA IF NOT EXISTS ${s};\n` +
    `CREATE TABLE IF NOT EXISTS ${s}.${TABLE} (\n` +
    `  version int primary key, name text, checksum text, additive boolean not null,\n` +
    `  min_reader_version int not null, applied_at timestamptz default now(), applied_by text\n);`
  );
}

function insertSql(schema: string, m: Migration): string {
  return (
    `INSERT INTO ${quoteIdent(schema)}.${TABLE} (version, name, checksum, additive, min_reader_version, applied_by)\n` +
    `VALUES (${m.version}, ${sqlText(m.name)}, ${sqlText(m.checksum)}, ${m.additive}, ${m.additive ? 0 : m.version}, current_user);`
  );
}

/** One statement per `;` at a line end: no-transaction files cannot be sent as one multi-statement query. */
function splitStatements(text: string): string[] {
  return text
    .split(/;[ \t]*(?:\r?\n|$)/)
    .map((part) => part.trim())
    .filter((part) => part !== '' && !part.split(/\r?\n/).every((l) => l.trim() === '' || l.trim().startsWith('--')))
    .map((part) => `${part};`);
}

async function tableExists(client: pg.ClientBase, schema: string): Promise<boolean> {
  const r = await client.query<{ ok: boolean }>(`SELECT to_regclass(quote_ident($1::text) || '.${TABLE}') IS NOT NULL AS ok`, [schema]);
  return r.rows[0]?.ok === true;
}

async function readApplied(client: pg.ClientBase, schema: string): Promise<AppliedRow[]> {
  if (!(await tableExists(client, schema))) return [];
  const r = await client.query<AppliedRow>(`SELECT version, checksum FROM ${quoteIdent(schema)}.${TABLE} ORDER BY version`);
  return r.rows;
}

/** Throws when an applied migration this build ships differs from the shipped file. */
function assertChecksums(applied: readonly AppliedRow[], migrations: readonly Migration[]): void {
  const byVersion = new Map(migrations.map((m) => [m.version, m]));
  for (const row of applied) {
    const shipped = byVersion.get(row.version);
    if (shipped && shipped.checksum !== row.checksum) throw new MigrationChecksumError({ version: row.version });
  }
}

function checksumsMatch(applied: readonly AppliedRow[], migrations: readonly Migration[]): boolean {
  try {
    assertChecksums(applied, migrations);
    return true;
  } catch {
    return false;
  }
}

function resolveTarget(opts: MigrateOptions, migrations: readonly Migration[]): number {
  const latest = migrations.length;
  const target = opts.target ?? latest;
  if (!Number.isInteger(target) || target < 0 || target > latest) invalid('target', `target must be an integer from 0 to ${latest}`);
  return target;
}

function resolveLockTimeout(opts: MigrateOptions): number {
  const ms = opts.lockTimeoutMs ?? DEFAULT_LOCK_TIMEOUT_MS;
  if (!Number.isInteger(ms) || ms < 0) invalid('lockTimeoutMs', 'lockTimeoutMs must be a non-negative integer');
  return ms;
}

function planDryRun(schema: string, pending: readonly Migration[], bootstrapNeeded: boolean): string[] {
  let needBootstrap = bootstrapNeeded;
  const out: string[] = [];
  const steps: string[] = [];
  // Same as a real run: the bootstrap shares the first transaction, or has its own when the first file runs outside one.
  if (needBootstrap && pending[0]?.transactional === false) {
    steps.push(`BEGIN;\n${bootstrapSql(schema)}\nCOMMIT;`);
    needBootstrap = false;
  }
  pending.forEach((m, i) => {
    const boot = i === 0 && needBootstrap ? `${bootstrapSql(schema)}\n` : '';
    const body = `${boot}${m.sql.endsWith('\n') ? m.sql : `${m.sql}\n`}${insertSql(schema, m)}`;
    steps.push(m.transactional ? `BEGIN;\n${body}\nCOMMIT;` : `-- migration ${m.version} runs outside a transaction\n${body}`);
  });
  if (pending.length === 0 && needBootstrap) steps.push(`BEGIN;\n${bootstrapSql(schema)}\nCOMMIT;`);
  if (steps.length > 0) out.push(`SET search_path TO ${quoteIdent(schema)};\n${steps[0] as string}`, ...steps.slice(1));
  return out;
}

/**
 * The SQL a fresh schema runs to reach `target` (default: the latest shipped version), bookkeeping inserts included.
 * It reads nothing from a database.
 */
export function printSql(opts: { schema?: string; target?: number } & InternalMigrationOptions = {}): string[] {
  checkOptions(opts, ['schema', 'target']);
  const schema = opts.schema ?? DEFAULT_SCHEMA;
  quoteSchema(schema);
  const migrations = opts.migrations ?? SHIPPED;
  const target = resolveTarget(opts, migrations);
  return planDryRun(
    schema,
    migrations.filter((m) => m.version <= target),
    true,
  );
}

export async function migrate(opts: MigrateOptions & InternalMigrationOptions): Promise<MigrationReport> {
  checkOptions(opts, MIGRATE_KEYS);
  checkConnectionOptions(opts);
  const schema = opts.schema ?? DEFAULT_SCHEMA;
  quoteSchema(schema);
  const migrations = opts.migrations ?? SHIPPED;
  const target = resolveTarget(opts, migrations);
  const lockTimeoutMs = resolveLockTimeout(opts);

  if (opts.dryRun) {
    try {
      return await withLease(opts, async (client) => {
        const exists = await tableExists(client, schema);
        const applied = await readApplied(client, schema);
        assertChecksums(applied, migrations);
        const have = new Set(applied.map((r) => r.version));
        const pending = migrations.filter((m) => m.version <= target && !have.has(m.version));
        return {
          applied: [],
          skipped: applied.map((r) => r.version).filter((v) => v <= target),
          current: applied.at(-1)?.version ?? 0,
          sql: planDryRun(schema, pending, !exists),
        };
      });
    } catch (error) {
      throw mapPgError(error, 'migrate', false);
    }
  }

  let held: Awaited<ReturnType<typeof lease>>;
  try {
    held = await lease(opts);
  } catch (error) {
    throw mapPgError(error, 'migrate', false);
  }
  let locked = false;
  let owned = false;
  const token = randomUUID();
  let broken = false;
  try {
    const client = held.client;
    try {
      await client.query(`SELECT set_config('lock_timeout', $1::text, false)`, [String(Math.max(lockTimeoutMs, 1))]);
      let previous: string | null | undefined;
      try {
        // The owner token tells this run from another one on the same server connection, where the lock is re-entrant
        // (a transaction pooler reusing one connection). The previous owner is read before the lock; another run's
        // token is never overwritten.
        const r = await client.query<{ previous: string | null }>(
          `SELECT s.previous, pg_advisory_lock(hashtextextended('sureq_migrate:' || $1::text, 0)),
                  set_config('sureq.migrate_owner', CASE WHEN coalesce(s.previous, '') = '' THEN $2::text ELSE s.previous END, false)
             FROM (SELECT current_setting('sureq.migrate_owner', true) AS previous OFFSET 0) s`,
          [schema, token],
        );
        locked = true;
        previous = r.rows[0]?.previous;
      } catch (error) {
        if ((error as { code?: string }).code === SQLSTATE.LOCK_NOT_AVAILABLE) throw new MigrationLockTimeoutError({ waitedMs: lockTimeoutMs });
        throw error;
      }
      if (previous) {
        throw new StoreError(
          'another migrate holds the migration lock on this connection; run migrate on a direct or session-mode connection',
          { operation: 'migrate', retryable: false, outcomeUnknown: false },
        );
      }
      owned = true;
      const onLockBackend = () => assertBackend(client, token);
      await onLockBackend();
      await client.query(`SELECT set_config('search_path', $1::text, false)`, [quoteIdent(schema)]);
      await client.query(`RESET lock_timeout`);
      return await applyPending(client, schema, migrations, target, onLockBackend);
    } catch (error) {
      broken = true;
      throw isSureQError(error) ? error : mapPgError(error, 'migrate', true);
    } finally {
      try {
        let unlocked = true;
        if (locked) {
          // Clears the owner token only when it is this run's, then drops this run's hold on the lock.
          const r = await client.query<{ ok: boolean }>(
            `SELECT CASE WHEN current_setting('sureq.migrate_owner', true) = $2::text THEN set_config('sureq.migrate_owner', '', false) END,
                    pg_advisory_unlock(hashtextextended('sureq_migrate:' || $1::text, 0)) AS ok`,
            [schema, token],
          );
          unlocked = r.rows[0]?.ok === true;
        }
        // A run refused on a shared connection leaves the owner's settings alone.
        if (owned) await client.query(`RESET lock_timeout; RESET search_path`);
        // A lock this session could not release sits on another server connection: discard this one, not reuse it.
        broken = !unlocked || !owned;
      } catch {
        broken = true;
      }
    }
  } finally {
    await held.release(broken);
  }
}

/**
 * Throws when the connection is no longer the server session where this run took the migration lock (its owner token
 * is not there), as through a transaction pooler, where each statement can land on another server connection.
 */
async function assertBackend(client: pg.ClientBase, token: string): Promise<void> {
  const r = await client.query<{ owner: string | null }>(`SELECT current_setting('sureq.migrate_owner', true) AS owner`);
  if (r.rows[0]?.owner !== token) {
    throw new StoreError('the connection changed under the migration lock; run migrate on a direct or session-mode connection', {
      operation: 'migrate',
      retryable: false,
      outcomeUnknown: false,
    });
  }
}

async function inTransaction(client: pg.ClientBase, work: () => Promise<void>): Promise<void> {
  await client.query('BEGIN');
  try {
    await work();
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  }
}

async function applyPending(
  client: pg.ClientBase,
  schema: string,
  migrations: readonly Migration[],
  target: number,
  onLockBackend: () => Promise<void>,
): Promise<MigrationReport> {
  let needBootstrap = !(await tableExists(client, schema));
  const applied = await readApplied(client, schema);
  assertChecksums(applied, migrations);
  const have = new Set(applied.map((r) => r.version));
  const report: MigrationReport = {
    applied: [],
    skipped: applied.map((r) => r.version).filter((v) => v <= target),
    current: applied.at(-1)?.version ?? 0,
  };
  const pending = migrations.filter((m) => m.version <= target && !have.has(m.version));
  if (needBootstrap && !pending[0]?.transactional) {
    await inTransaction(client, async () => {
      await onLockBackend();
      await client.query(bootstrapSql(schema));
    });
    needBootstrap = false;
  }
  for (const m of pending) {
    try {
      if (m.transactional) {
        // Checked inside the transaction: a pooler keeps a transaction on one server connection.
        await inTransaction(client, async () => {
          await onLockBackend();
          if (needBootstrap) await client.query(bootstrapSql(schema));
          await client.query(m.sql);
          await client.query(insertSql(schema, m));
        });
      } else {
        for (const statement of splitStatements(m.sql)) {
          // Best effort: these statements (CREATE INDEX CONCURRENTLY) cannot share a transaction with the check.
          await onLockBackend();
          await client.query(statement);
        }
        await inTransaction(client, async () => {
          await onLockBackend();
          await client.query(insertSql(schema, m));
        });
      }
    } catch (error) {
      throw mapPgError(error, 'migrate', true, { migration: m.version });
    }
    needBootstrap = false;
    report.applied.push(m.version);
    report.current = m.version;
  }
  if (report.applied.length > 0) await analyzeNew(client, schema);
  return report;
}

/**
 * Analyzes the schema's tables that Postgres never analyzed (`reltuples` -1), such as the ones a first migration
 * created. Without statistics the planner can scan a whole queue for each add until autovacuum gets to the table, which
 * made a fresh install's first burst about 16 times slower. Tables that already have statistics are left alone, so a
 * later migration never analyzes a large table. Best effort: the migrations are committed, and autovacuum analyzes the
 * tables later anyway, so a failure here does not fail `migrate`.
 */
async function analyzeNew(client: pg.ClientBase, schema: string): Promise<void> {
  try {
    const { rows } = await client.query<{ relname: string }>(
      `SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relkind = 'r' AND c.reltuples < 0`,
      [schema],
    );
    if (rows.length > 0) await client.query(`ANALYZE ${rows.map((r) => `${quoteIdent(schema)}.${quoteIdent(r.relname)}`).join(', ')}`);
  } catch {
    // see above: statistics are an optimisation, and autovacuum gathers them later
  }
}

export async function status(opts: StatusOptions & InternalMigrationOptions): Promise<MigrationStatus> {
  checkOptions(opts, STATUS_KEYS);
  checkConnectionOptions(opts);
  const schema = opts.schema ?? DEFAULT_SCHEMA;
  quoteSchema(schema);
  const migrations = opts.migrations ?? SHIPPED;
  try {
    return await withLease(opts, async (client) => {
      const applied = await readApplied(client, schema);
      const have = new Set(applied.map((r) => r.version));
      return {
        current: applied.at(-1)?.version ?? 0,
        latest: migrations.length,
        pending: migrations.filter((m) => !have.has(m.version)).map((m) => m.version),
        checksumOk: checksumsMatch(applied, migrations),
      };
    });
  } catch (error) {
    throw mapPgError(error, 'status', false);
  }
}

/** The startup check: one SELECT, no locks, no DDL. */
export async function verify(opts: VerifyOptions & InternalMigrationOptions): Promise<void> {
  checkOptions(opts, STATUS_KEYS);
  checkConnectionOptions(opts);
  const schema = opts.schema ?? DEFAULT_SCHEMA;
  const compat = opts.migrations ? compatOf(opts.migrations) : schemaCompat;
  const sql = `SELECT max(version) AS current, max(min_reader_version) AS min_reader FROM ${quoteSchema(schema)}.${TABLE}`;
  let row: { current: number | null; min_reader: number | null } | undefined;
  try {
    row = opts.pool
      ? (await opts.pool.query<{ current: number | null; min_reader: number | null }>(sql)).rows[0]
      : await withLease(opts, async (client) => (await client.query<{ current: number | null; min_reader: number | null }>(sql)).rows[0]);
  } catch (error) {
    const code = (error as { code?: string }).code;
    if (code === SQLSTATE.UNDEFINED_TABLE || code === SQLSTATE.INVALID_SCHEMA_NAME) {
      throw new StoreFormatError({ reason: 'missing', found: null, supported: compat.required, recordKind: 'schema' });
    }
    throw mapPgError(error, 'verify', false);
  }
  const current = row?.current ?? null;
  if (current === null) {
    throw new StoreFormatError({ reason: 'missing', found: null, supported: compat.required, recordKind: 'schema' });
  }
  if (current < compat.required) {
    throw new StoreFormatError({ reason: 'too-old', found: current, supported: compat.required, recordKind: 'schema' });
  }
  const minReader = row?.min_reader ?? 0;
  if (minReader > compat.supportedMax) {
    throw new StoreFormatError({ reason: 'too-new', found: minReader, supported: compat.supportedMax, recordKind: 'schema' });
  }
}
