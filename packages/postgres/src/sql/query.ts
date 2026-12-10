import type pg from 'pg';
import { SQLSTATE } from './codes.js';

// Every store operation sends its SQL through here. A serialization failure (40001) or a deadlock (40P01) rolls the
// statement or transaction back whole, so nothing it did is kept and it can be tried again. It is tried a few times,
// with a short random wait between tries; the last conflict is left to the caller, whose error mapping reports it as a
// retryable StoreError (contention, not an outage).

/** Anything that runs a query: a pool, or a client that holds a connection. */
export type Queryable = Pick<pg.Pool, 'query'> | pg.ClientBase;

/** A serialization failure or a deadlock: the work was rolled back whole. */
export function isConflict(error: unknown): boolean {
  const code = (error as { code?: unknown } | null)?.code;
  return code === SQLSTATE.SERIALIZATION_FAILURE || code === SQLSTATE.DEADLOCK_DETECTED;
}

/**
 * Runs `work` up to `tries` times while it fails with a serialization failure or a deadlock, waiting 10 to 50 ms
 * (random, so the competing calls fall apart) between tries. `work` must be a whole statement in autocommit or a whole
 * transaction, so a failed try left nothing behind. Other errors, and the last conflict, are thrown as they are.
 */
export async function retryConflict<T>(work: () => Promise<T>, tries = 4): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await work();
    } catch (error) {
      if (!isConflict(error) || attempt >= tries) throw error;
    }
    await new Promise((resolve) => setTimeout(resolve, 10 + Math.random() * 40));
  }
}

/** One statement in autocommit, tried again on a serialization failure or a deadlock. */
export function query(db: Pick<pg.Pool, 'query'>, sql: string, params?: unknown[]): Promise<pg.QueryResult> {
  return retryConflict(() => db.query(sql, params));
}
