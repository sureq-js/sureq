import pg from 'pg';
import type { Pool, PoolClient } from 'pg';
import { InvalidOptionError, StoreVersionError } from '@sureq/core';
import type { PostgresStoreWarning, ResolvedOptions } from './options.js';
import { quoteIdent } from './sql/ident.js';

/** Where to connect: an existing pool or a connection string, exactly one. */
export interface ConnectionOptions {
  pool?: Pool;
  connectionString?: string;
}

/** A client held for one operation; always call `release`. */
export interface Lease {
  client: pg.ClientBase;
  /** Hands the connection back (pool) or ends it (own client). `broken` discards it instead of reusing it. */
  release(broken?: boolean): Promise<void>;
}

export function checkConnectionOptions(opts: ConnectionOptions): void {
  if ((opts.pool === undefined) === (opts.connectionString === undefined)) {
    throw new InvalidOptionError('@sureq/postgres', [
      { path: 'pool', code: 'conflict', message: 'Give exactly one of pool or connectionString' },
    ]);
  }
}

/** Takes a dedicated connection. */
export async function lease(opts: ConnectionOptions): Promise<Lease> {
  checkConnectionOptions(opts);
  if (opts.pool) {
    const client: PoolClient = await opts.pool.connect();
    return { client, release: async (broken = false) => client.release(broken) };
  }
  const client = new pg.Client({ connectionString: opts.connectionString });
  // A dropped connection must not become an unhandled 'error' event; the pending query rejects instead.
  client.on('error', () => {});
  await client.connect();
  return { client, release: () => client.end().catch(() => {}) };
}

/** Runs `work` on a leased connection and always releases it. */
export async function withLease<T>(opts: ConnectionOptions, work: (client: pg.ClientBase) => Promise<T>): Promise<T> {
  const held = await lease(opts);
  try {
    return await work(held.client);
  } finally {
    await held.release();
  }
}

const MIN_SERVER_VERSION = 150000;
const NEWEST_TESTED_MAJOR = 18;

function versionText(num: number): string {
  return `${Math.floor(num / 10000)}.${num % 10000}`;
}

/**
 * Checks `server_version_num`: below the supported minimum throws `StoreVersionError`; a major newer than the newest
 * tested one is allowed and returns a warning.
 */
export function checkServerVersion(num: number): PostgresStoreWarning | undefined {
  if (!Number.isInteger(num) || num < MIN_SERVER_VERSION) {
    throw new StoreVersionError(`Postgres ${versionText(num)} is not supported; the oldest supported version is 15`, {
      found: versionText(num),
      minimum: String(MIN_SERVER_VERSION / 10000),
    });
  }
  const major = Math.floor(num / 10000);
  if (major > NEWEST_TESTED_MAJOR) {
    return {
      code: 'PG_SERVER_VERSION_UNTESTED',
      message: `Postgres ${major} is newer than the newest tested version (${NEWEST_TESTED_MAJOR}); it is used as is`,
    };
  }
  return undefined;
}

/** A value inside the libpq `options` string: spaces and backslashes are escaped with a backslash. */
function optionValue(value: string): string {
  return value.replace(/[\\ ]/g, (ch) => `\\${ch}`);
}

/**
 * Settings of every connection the store creates, sent when the connection starts: the statement timeout (never
 * `SET LOCAL`), `READ COMMITTED` and the schema as the search path.
 */
export function connectionParams(opts: ResolvedOptions): pg.PoolConfig {
  return {
    statement_timeout: opts.statementTimeoutMs,
    idle_in_transaction_session_timeout: opts.statementTimeoutMs,
    application_name: opts.applicationName,
    options: `-c default_transaction_isolation=${optionValue('read committed')} -c search_path=${optionValue(quoteIdent(opts.schema))}`,
  };
}

/** The pool the store owns, for a `connectionString`. */
export function createPool(opts: ResolvedOptions & { connectionString: string }): pg.Pool {
  const pool = new pg.Pool({ connectionString: opts.connectionString, ...connectionParams(opts) });
  // An idle client that loses its connection must not become an unhandled 'error' event; the pool drops it. The
  // driver's message may quote SQL, so only its code is passed on.
  pool.on('error', (error: Error & { code?: unknown }) => {
    const code = typeof error.code === 'string' ? ` (${error.code})` : '';
    try {
      opts.onWarning({ code: 'PG_IDLE_CLIENT_ERROR', message: `An idle pool connection failed${code}; the pool replaces it` });
    } catch {
      // a warning listener must not break the store
    }
  });
  return pool;
}
