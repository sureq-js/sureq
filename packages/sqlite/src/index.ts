import { InvalidOptionError, type ConfigIssue, type Store } from '@sureq/core';
import { createStore } from '@sureq/store-builder';
import { sqliteBackend } from './backend.js';

/** Options of `createSqliteStore`. */
export interface SqliteStoreOptions {
  /** The database file, on a local disk. It is created when missing; its directory must exist. */
  path: string;
  /** How long a call waits, in ms, while another process writes to the file, before it fails with a retryable `StoreError`. Default 5000. */
  busyTimeoutMs?: number;
}

const KEYS = ['path', 'busyTimeoutMs'];

/**
 * A store that keeps jobs in one SQLite file, for one machine: one process, or several processes on the same host.
 * Its tables are created when the store opens. Close the queues first, then the store.
 *
 * @example
 * ```ts
 * const store = createSqliteStore({ path: './jobs.db' });
 * const queue = new Queue('emails', { store });
 * ```
 */
export function createSqliteStore(options: SqliteStoreOptions): Store {
  const issues: ConfigIssue[] = [];
  if (typeof options !== 'object' || options === null) issues.push({ path: 'options', code: 'invalid_type', message: 'options must be an object' });
  else {
    for (const key of Object.keys(options)) if (!KEYS.includes(key)) issues.push({ path: key, code: 'unknown_option', message: `unknown option; the options are ${KEYS.join(' and ')}` });
    const { path, busyTimeoutMs } = options;
    if (typeof path !== 'string' || path === '') issues.push({ path: 'path', code: 'invalid_type', message: 'path must be a non-empty string' });
    // an in-memory database is neither durable nor shared, which this store declares
    else if (path === ':memory:' || path.startsWith('file:')) issues.push({ path: 'path', code: 'invalid_value', message: 'path must be a plain file path; for jobs in memory use MemoryStore from @sureq/core' });
    if (busyTimeoutMs !== undefined && !(Number.isSafeInteger(busyTimeoutMs) && busyTimeoutMs >= 0 && busyTimeoutMs <= 2 ** 31 - 1)) {
      issues.push({ path: 'busyTimeoutMs', code: 'out_of_range', message: 'busyTimeoutMs must be an integer from 0 to 2147483647' });
    }
  }
  if (issues.length > 0) throw new InvalidOptionError('@sureq/sqlite', issues);
  return createStore(sqliteBackend({ path: options.path, busyTimeoutMs: options.busyTimeoutMs ?? 5000 }));
}
