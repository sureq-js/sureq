import pg from 'pg';
import type { Pool, PoolClient } from 'pg';
import { InvalidOptionError, StoreUnavailableError, StoreVersionError } from '@sureq/core';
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

/**
 * How long a connection the store opens itself may take to start (its own pool, and the connection `migrate`, `status`
 * and the command line take); without a bound, a host that never answers holds the caller until the operating system
 * gives up. A pool the caller gives keeps its own settings.
 */
export const CONNECT_TIMEOUT_MS = 10_000;

/** Takes a dedicated connection. */
export async function lease(opts: ConnectionOptions): Promise<Lease> {
  checkConnectionOptions(opts);
  if (opts.pool) {
    const client: PoolClient = await opts.pool.connect();
    return { client, release: async (broken = false) => client.release(broken) };
  }
  const client = new pg.Client({ connectionString: opts.connectionString, connectionTimeoutMillis: CONNECT_TIMEOUT_MS });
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
  const pool = new pg.Pool({
    connectionString: opts.connectionString,
    connectionTimeoutMillis: CONNECT_TIMEOUT_MS,
    ...connectionParams(opts),
  });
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

/** How long `close` lets the calls of the pool it owns finish: the statement timeout and a margin, else 30 s. */
export function closeDeadlineMs(statementTimeoutMs: number): number {
  return statementTimeoutMs > 0 ? statementTimeoutMs + 5_000 : 30_000;
}

/** How long `endPool` waits for the pool to finish ending after it closed the connections still busy. */
export const END_GRACE_MS = 2_000;

/** The parts of a `pg` pool that `endPool` reaches into once its deadline has passed. */
interface PoolInternals {
  _pendingQueue?: { callback: (error: Error) => void }[];
  _clients?: { end?: () => unknown }[];
}

/**
 * Ends a pool the store owns, within `deadlineMs`. First the requests waiting for a connection get one (`end` would
 * drop them, and they would never settle), then the pool ends once its calls are done. At the deadline a request
 * still waiting fails with `StoreUnavailableError` (nothing of it was sent) and every connection still busy is closed,
 * so its call fails too; `close` never waits longer than that.
 */
export async function endPool(pool: Pool, deadlineMs: number): Promise<void> {
  const deadline = Date.now() + deadlineMs;
  while (pool.waitingCount > 0 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 5));
  const internals = pool as unknown as PoolInternals;
  for (const waiting of internals._pendingQueue?.splice(0) ?? []) {
    waiting.callback(
      new StoreUnavailableError('The store was closed before the call got a connection', {
        operation: 'close',
        retryable: true,
        outcomeUnknown: false,
      }),
    );
  }
  const ended = pool.end();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = await Promise.race([
    ended.then(() => false),
    new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(true), Math.max(0, deadline - Date.now()));
    }),
  ]);
  clearTimeout(timer);
  if (!late) return;
  for (const client of [...(internals._clients ?? [])]) {
    try {
      void Promise.resolve(client.end?.()).catch(() => {});
    } catch {
      // a client that cannot end is dropped with the pool
    }
  }
  // pg-pool's private fields may be absent, and then nothing above forced the end: wait a short grace period, then
  // return anyway. A late failure of `end` has no one left to hear it.
  ended.catch(() => {});
  let graceTimer: ReturnType<typeof setTimeout> | undefined;
  await Promise.race([
    ended,
    new Promise<void>((resolve) => {
      graceTimer = setTimeout(resolve, END_GRACE_MS);
    }),
  ]).catch(() => {});
  clearTimeout(graceTimer);
}
