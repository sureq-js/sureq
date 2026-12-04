import type pg from 'pg';
import { SQLSTATE } from './codes.js';

// Every store operation sends its SQL through here. A serialization failure (40001) or a deadlock (40P01) rolls the
// statement or transaction back whole, so nothing it did is kept and it can be tried again. It is tried once more;
// a second conflict is left to the caller, whose error mapping reports it as a transient StoreUnavailableError.

/** Anything that runs a query: a pool, or a client that holds a connection. */
export type Queryable = Pick<pg.Pool, 'query'> | pg.ClientBase;

/** A serialization failure or a deadlock: the work was rolled back whole. */
export function isConflict(error: unknown): boolean {
  const code = (error as { code?: unknown } | null)?.code;
  return code === SQLSTATE.SERIALIZATION_FAILURE || code === SQLSTATE.DEADLOCK_DETECTED;
}

/**
 * Runs `work`, and runs it once more when it fails with a serialization failure or a deadlock. `work` must be a whole
 * statement in autocommit or a whole transaction, so the failed try left nothing behind. Other errors, and a second
 * conflict, are thrown as they are.
 */
export async function retryConflict<T>(work: () => Promise<T>): Promise<T> {
  try {
    return await work();
  } catch (error) {
    if (!isConflict(error)) throw error;
  }
  return work();
}

/** One statement in autocommit, tried once more on a serialization failure or a deadlock. */
export function query(db: Pick<pg.Pool, 'query'>, sql: string, params?: unknown[]): Promise<pg.QueryResult> {
  return retryConflict(() => db.query(sql, params));
}
