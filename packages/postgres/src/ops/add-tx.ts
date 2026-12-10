import { InvalidTransactionError, StoreError } from '@sureq/core';
import type { AddOutcome, NewJob, Scope, SqlExecutor } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { wakeIn } from '../notify.js';
import type pg from 'pg';
import { clockCte } from '../sql/clock.js';
import { channelName } from '../sql/ident.js';
import { retryConflict } from '../sql/query.js';
import {
  MAX_TRIES, MissingQueueRow, answer, isHolderConflict, makesClaimable, needsWrite, planEvents, readAndPlan, writePlan,
  type AddContext, type Planned,
} from './add.js';
import { ts } from './add-sql.js';
import { SQLSTATE } from '../sql/codes.js';

const OP = 'add';
// The only transaction-control statements SureQ sends on a caller's handle.
const SAVEPOINT = 'SAVEPOINT sureq_add';
const RELEASE = 'RELEASE SAVEPOINT sureq_add';
const ROLLBACK_TO = 'ROLLBACK TO SAVEPOINT sureq_add';
/**
 * How long a transactional add waits for a client of the store's pool to insert a missing queue row. The caller's
 * handle may be the pool's last client, so the wait is bounded and the row is then inserted on the handle instead. The
 * insert's own wait on a lock is bounded the same.
 */
export const QUEUE_ROW_ACQUIRE_MS = 1000;

/**
 * The last add queued on each handle. Two adds on one connection would interleave their savepoint statements, and the
 * release or rollback of one would take the other's work with it, so the adds on a handle run one at a time.
 */
const chains = new WeakMap<object, Promise<unknown>>();

/**
 * The queue rows each handle inserted itself, by schema and scope. The caller's transaction already sees such a row,
 * and the store's pool would wait on it until that transaction ends, which it cannot while it awaits this add, so a
 * later add on the handle does not insert it on the pool again.
 */
const insertedOn = new WeakMap<object, Set<string>>();

/**
 * Adds jobs on the caller's transaction `handle`, under the savepoint `sureq_add`, after the adds already queued on it.
 * The add always plans over the rows it locks (never the one-statement path), sends its event records and wake-up on
 * the handle, so both are delivered when the caller commits and dropped when it rolls back, and never begins, commits
 * or rolls back the caller's transaction. A failure rolls the savepoint back, leaving the transaction usable unless the
 * connection is gone; every error it throws has `outcomeUnknown: false`.
 */
export function addInTransaction(ctx: AddContext, handle: SqlExecutor, scope: Scope, jobs: NewJob[], atomic: boolean): Promise<AddOutcome[]> {
  const previous = chains.get(handle) ?? Promise.resolve();
  const run = previous.then(() => addOnHandle(ctx, handle, scope, jobs, atomic));
  const tail = run.catch(() => {});
  chains.set(handle, tail);
  void tail.then(() => {
    if (chains.get(handle) === tail) chains.delete(handle);
  });
  return run;
}

async function addOnHandle(ctx: AddContext, handle: SqlExecutor, scope: Scope, jobs: readonly NewJob[], atomic: boolean): Promise<AddOutcome[]> {
  let saved = false;
  try {
    await handle.query(SAVEPOINT);
    saved = true;
    if (!ctx.checked.has(handle)) await checkHandle(ctx, handle);
    const { planned, onHandle } = await planAndWrite(ctx, handle, scope, jobs, atomic);
    const outcomes = answer(planned, jobs);
    if (planned.plan.rejectedAt !== undefined) {
      // an atomic add with a rejection keeps nothing; its writes were made only to number the answer
      await handle.query(ROLLBACK_TO);
    } else {
      if (ctx.events) {
        const { sql, params } = planEvents(ctx.schema, scope, ctx.events, OP, planned, false);
        await handle.query(sql, params);
      }
      if (makesClaimable(planned.plan)) await wakeIn(handle, channelName(ctx.schema, scope.namespace, scope.queue));
    }
    await handle.query(RELEASE);
    if (onHandle && planned.plan.rejectedAt === undefined) {
      const keys = insertedOn.get(handle) ?? new Set<string>();
      keys.add(rowKey(ctx, scope));
      insertedOn.set(handle, keys);
    }
    return outcomes;
  } catch (error) {
    if (saved) {
      // a failure here means the connection is gone, and the caller's transaction with it
      await handle.query(ROLLBACK_TO).catch(() => {});
      await handle.query(RELEASE).catch(() => {});
    }
    // an error of the store's own pool was mapped where it happened, and passes through as it is
    throw mapPgError(error, OP, false, undefined, true);
  }
}

/** The handle must see this store's schema on this store's database; once per handle object. */
async function checkHandle(ctx: AddContext, handle: SqlExecutor): Promise<void> {
  const { rows } = await handle.query('SELECT to_regclass($1) IS NOT NULL AS ok, current_database() AS db', [ts(ctx.schema, 'jobs')]);
  const row = rows[0] as { ok?: unknown; db?: unknown } | undefined;
  if (row?.ok !== true || row.db !== ctx.database) throw new InvalidTransactionError({ reason: 'foreign-transaction' });
  ctx.checked.add(handle);
}

/**
 * Plans over the locked rows and writes the plan.
 *
 * The queue row is made sure of on the store's pool first (`ensureQueueRow`), so the caller's transaction never holds
 * a new queue row that every other add to the queue would wait on. When the read finds no row all the same (an
 * obliterate deleted it since the queue was marked), the savepoint is rolled back and the row ensured again. Only when
 * the pool gave no client in time, its insert waited too long on a lock, or the row is still missing, is it inserted
 * on the handle. A row the handle inserted is not ensured on the pool again: the pool would wait on it. The queue row
 * is read `FOR KEY SHARE`, as a claim reads it, since the lock lasts as long as the caller's transaction.
 *
 * A holder a concurrent transaction committed after the read makes the write fail on a unique index: the savepoint is
 * rolled back (and kept) and the add planned again over what is now committed. A serialization failure or deadlock is
 * never retried here: it is the caller's transaction to try again. Every try counts against MAX_TRIES.
 */
async function planAndWrite(
  ctx: AddContext,
  handle: SqlExecutor,
  scope: Scope,
  jobs: readonly NewJob[],
  atomic: boolean,
): Promise<{ planned: Planned; onHandle: boolean }> {
  const key = `${scope.namespace}\u0000${scope.queue}`;
  let pooled = false;
  let insertOnHandle = false;
  const ensure = async (): Promise<void> => {
    pooled = true;
    if (await ensureQueueRow(ctx, scope)) ctx.ensured.add(key);
    else insertOnHandle = true;
  };
  // a row this handle inserted is seen by the read; if it is gone (rolled back), the read reports it missing
  if (!ctx.ensured.has(key) && insertedOn.get(handle)?.has(rowKey(ctx, scope)) !== true) await ensure();
  for (let attempt = 1; ; attempt++) {
    try {
      const planned = await readAndPlan(ctx, handle, scope, jobs, atomic, true, insertOnHandle, 'FOR KEY SHARE');
      if (needsWrite(planned)) await writePlan(ctx, handle, scope, planned.plan, planned.now);
      return { planned, onHandle: insertOnHandle };
    } catch (error) {
      const missing = error instanceof MissingQueueRow;
      if (!missing && !isHolderConflict(error)) throw error;
      // a failed rollback leaves the transaction unusable: report what went wrong first
      await handle.query(ROLLBACK_TO).catch(() => {
        throw error;
      });
      if (missing) {
        ctx.ensured.delete(key);
        insertedOn.get(handle)?.delete(rowKey(ctx, scope));
        if (pooled) insertOnHandle = true;
        else await ensure();
      }
      if (attempt >= MAX_TRIES) {
        throw new StoreError('add kept meeting concurrent adds of the same ids or keys; it can be retried', {
          operation: OP,
          retryable: true,
          outcomeUnknown: false,
        });
      }
    }
  }
}

function rowKey(ctx: AddContext, scope: Scope): string {
  return `${ctx.schema}\u0000${scope.namespace}\u0000${scope.queue}`;
}

/**
 * Inserts the queue's row, when missing, in a short transaction on the store's pool; true once it exists. False when no
 * client arrived within QUEUE_ROW_ACQUIRE_MS (one that arrives later is released at once), or when the insert waited
 * that long on a lock (a row an open transaction inserted, perhaps the caller's own): the caller then inserts the row
 * on its handle. The lock timeout is set on the pool's own connection, for that transaction only.
 *
 * Under READ COMMITTED each later statement on the handle sees the committed row. Under REPEATABLE READ or
 * SERIALIZABLE the caller's snapshot may predate it: the read then finds no row, and the insert on the handle may fail
 * with a serialization failure, a retryable StoreError (a conflict, not an outage).
 *
 * Its errors are the store's own (a statement timeout of the store's pool, not of the caller's transaction), mapped
 * here with nothing sent on the caller's transaction.
 */
async function ensureQueueRow(ctx: AddContext, scope: Scope): Promise<boolean> {
  let client: pg.PoolClient | undefined;
  try {
    client = await acquire(ctx.pool, QUEUE_ROW_ACQUIRE_MS);
  } catch (error) {
    throw mapPgError(error, OP, false);
  }
  if (client === undefined) return false;
  const c = client;
  let broken = false;
  const insert = async (): Promise<void> => {
    try {
      await c.query('BEGIN');
      await c.query(`SET LOCAL lock_timeout = '${QUEUE_ROW_ACQUIRE_MS}ms'`);
      const params: unknown[] = [scope.namespace, scope.queue];
      await c.query(
        `WITH ${clockCte(params, ctx.clock)} INSERT INTO ${ts(ctx.schema, 'queues')} (namespace, queue, updated_at)
         SELECT $1, $2, t FROM c ON CONFLICT DO NOTHING`,
        params,
      );
      await c.query('COMMIT');
    } catch (error) {
      // a rollback that fails means the connection is gone: it is not given back to the pool
      await c.query('ROLLBACK').catch(() => {
        broken = true;
      });
      throw error;
    }
  };
  try {
    await retryConflict(insert);
    return true;
  } catch (error) {
    if (!broken && (error as { code?: unknown }).code === SQLSTATE.LOCK_NOT_AVAILABLE) return false;
    throw mapPgError(error, OP, false);
  } finally {
    c.release(broken);
  }
}

/** A client of `pool`, or undefined after `ms`; a client that arrives later is released at once. */
async function acquire(pool: pg.Pool, ms: number): Promise<pg.PoolClient | undefined> {
  const pending = pool.connect();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<undefined>((resolve) => {
    timer = setTimeout(() => resolve(undefined), ms);
  });
  try {
    const client = await Promise.race([pending, late]);
    if (client === undefined) pending.then((c) => c.release(), () => {});
    return client;
  } finally {
    clearTimeout(timer);
  }
}
