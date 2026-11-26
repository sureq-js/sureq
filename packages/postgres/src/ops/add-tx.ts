import { InvalidTransactionError, StoreError } from '@sureq/core';
import type { AddOutcome, NewJob, Scope, SqlExecutor } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { wakeIn } from '../notify.js';
import { clockCte } from '../sql/clock.js';
import { channelName } from '../sql/ident.js';
import { query } from '../sql/query.js';
import {
  MAX_TRIES, answer, isHolderConflict, makesClaimable, needsWrite, planEvents, readAndPlan, writePlan, type AddContext, type Planned,
} from './add.js';
import { ts } from './add-sql.js';

const OP = 'add';
// The only transaction-control statements SureQ sends on a caller's handle.
const SAVEPOINT = 'SAVEPOINT sureq_add';
const RELEASE = 'RELEASE SAVEPOINT sureq_add';
const ROLLBACK_TO = 'ROLLBACK TO SAVEPOINT sureq_add';

/**
 * The last add queued on each handle. Two adds on one connection would interleave their savepoint statements, and the
 * release or rollback of one would take the other's work with it, so the adds on a handle run one at a time.
 */
const chains = new WeakMap<object, Promise<unknown>>();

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
    if (!ctx.ensured.has(`${scope.namespace}\u0000${scope.queue}`)) await ensureQueueRow(ctx, scope);
    if (!ctx.checked.has(handle)) await checkHandle(ctx, handle);
    const planned = await planAndWrite(ctx, handle, scope, jobs, atomic);
    const outcomes = answer(planned, jobs);
    if (planned.plan.rejectedAt !== undefined) {
      // an atomic add with a rejection keeps nothing; its writes were made only to number the answer
      await handle.query(ROLLBACK_TO);
    } else {
      if (ctx.events) {
        const { sql, params } = planEvents(scope, ctx.events, OP, planned, false);
        await handle.query(sql, params);
      }
      if (makesClaimable(planned.plan)) await wakeIn(handle, channelName(scope.namespace, scope.queue));
    }
    await handle.query(RELEASE);
    return outcomes;
  } catch (error) {
    if (saved) {
      // a failure here means the connection is gone, and the caller's transaction with it
      await handle.query(ROLLBACK_TO).catch(() => {});
      await handle.query(RELEASE).catch(() => {});
    }
    throw mapPgError(error, OP, false, undefined, true);
  }
}

/**
 * Inserts the queue's row, when missing, in autocommit on the store's pool. Left to the caller's transaction, a new
 * row would stay uncommitted, and every other add to the queue would wait on it until that transaction ends. Sent
 * before any statement on the handle that takes a snapshot, so a repeatable-read or serializable transaction that has
 * not read yet sees it. The queue is not marked as ensured: only the store's own adds do that.
 */
async function ensureQueueRow(ctx: AddContext, scope: Scope): Promise<void> {
  const params: unknown[] = [scope.namespace, scope.queue];
  await query(
    ctx.pool,
    `WITH ${clockCte(params, ctx.clock)} INSERT INTO ${ts(ctx.schema, 'queues')} (namespace, queue, updated_at)
     SELECT $1, $2, t FROM c ON CONFLICT DO NOTHING`,
    params,
  );
}

/** The handle must see this store's schema on this store's database; once per handle object. */
async function checkHandle(ctx: AddContext, handle: SqlExecutor): Promise<void> {
  const { rows } = await handle.query('SELECT to_regclass($1) IS NOT NULL AS ok, current_database() AS db', [ts(ctx.schema, 'jobs')]);
  const row = rows[0] as { ok?: unknown; db?: unknown } | undefined;
  if (row?.ok !== true || row.db !== (await ctx.database())) throw new InvalidTransactionError({ reason: 'foreign-transaction' });
  ctx.checked.add(handle);
}

/**
 * Plans over the locked rows and writes the plan. A holder a concurrent transaction committed after the read makes the
 * write fail on a unique index: the savepoint is rolled back (and kept) and the add planned again over what is now
 * committed. A serialization failure or deadlock is never retried here: it is the caller's transaction to try again.
 */
async function planAndWrite(ctx: AddContext, handle: SqlExecutor, scope: Scope, jobs: readonly NewJob[], atomic: boolean): Promise<Planned> {
  for (let attempt = 1; ; attempt++) {
    try {
      const planned = await readAndPlan(ctx, handle, scope, jobs, atomic, true);
      if (needsWrite(planned)) await writePlan(ctx, handle, scope, planned.plan, planned.now);
      return planned;
    } catch (error) {
      if (!isHolderConflict(error)) throw error;
      await handle.query(ROLLBACK_TO);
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
