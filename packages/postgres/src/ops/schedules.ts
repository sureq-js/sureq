import { QueueObliteratingError, StoreError } from '@sureq/core';
import type {
  DeleteScheduleRequest, DeleteScheduleResult, ListDueSchedulesResult, ListSchedulesRequest, ListSchedulesResult, NewSchedule,
  PutScheduleRequest, PutScheduleResult, ScheduleRecord, Scope,
} from '@sureq/core';
import type pg from 'pg';
import { mapPgError } from '../errors.js';
import { T, clockCte, epochMs } from '../sql/clock.js';
import { query, retryConflict } from '../sql/query.js';
import { insertScheduled, isHolderConflict } from './add.js';
import { fromMs, json, ts } from './add-sql.js';
import { paramsOf, type AdminContext } from './admin.js';
import { bad } from './validate.js';
import { SCHEDULE_COLUMNS, encodePayload, toScheduleRecord } from './rows.js';
import { checkDeleteSchedule, checkListDue, checkListSchedules, checkPutSchedule, checkScheduleKey } from './validate-registry.js';

// Schedules. The reads and `deleteSchedule` are single statements in autocommit. `putSchedule` and `fireSchedule`
// (schedule-fire.ts) are short transactions that, like `add`, first take the queue's `queues` row FOR SHARE and check
// its obliterate marker, so an obliterate (which takes the row FOR UPDATE) either waits for them or is seen by them.
// Lock order is always the `queues` row, then the schedule row, then job rows.
//
// Keys are compared and ordered by code point (`COLLATE "C"`), whatever the database's collation. The memory store
// orders by UTF-16 code unit, so the two orders differ only for keys with characters above U+FFFF, such as emoji.

/** What the schedule operations need from the store. */
export interface ScheduleContext extends AdminContext {
  maxIdBytes: number;
}

/** Tries of a schedule transaction that met a job a concurrent add committed. */
const MAX_TRIES = 5;

/**
 * Runs `work` in one `READ COMMITTED` transaction on a pool client that is released on every path. A serialization
 * failure or deadlock is tried again (`retryConflict`); a unique-index conflict with a concurrent add, a few times.
 */
export async function inTransaction<T>(ctx: ScheduleContext, op: string, work: (client: pg.PoolClient) => Promise<T>): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await retryConflict(async () => {
        const client = await ctx.pool.connect();
        let broken = false;
        try {
          await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
          const result = await work(client);
          await client.query('COMMIT');
          return result;
        } catch (error) {
          try {
            await client.query('ROLLBACK');
          } catch {
            broken = true;
          }
          throw error;
        } finally {
          client.release(broken);
        }
      });
    } catch (error) {
      if (isHolderConflict(error) && attempt < MAX_TRIES) continue;
      if (isHolderConflict(error)) {
        throw new StoreError(`${op} kept meeting concurrent adds of the same job ids; it can be retried`, {
          operation: op,
          retryable: true,
          outcomeUnknown: false,
        });
      }
      throw mapPgError(error, op, true);
    }
  }
}

/**
 * Takes the queue's `queues` row FOR SHARE, inserting it first when there is none, as `add` does, and refuses the
 * write while an obliterate's marker is set.
 */
export async function lockQueue(ctx: ScheduleContext, client: pg.PoolClient, scope: Scope): Promise<void> {
  const queues = ts(ctx.schema, 'queues');
  const read = async (): Promise<unknown> =>
    (await client.query(`SELECT obliterating FROM ${queues} WHERE namespace = $1 AND queue = $2 FOR SHARE`, [scope.namespace, scope.queue]))
      .rows[0]?.obliterating;
  let marker = await read();
  if (marker === undefined) {
    const params: unknown[] = [scope.namespace, scope.queue];
    await client.query(
      `WITH ${clockCte(params, ctx.clock)} INSERT INTO ${queues} (namespace, queue, updated_at) SELECT $1, $2, t FROM c ON CONFLICT DO NOTHING`,
      params,
    );
    marker = await read();
  }
  if (marker === true) throw new QueueObliteratingError({ queue: scope.queue });
}

/** The columns a put writes and their values, every one from the request (reserved fields left out are null). */
function scheduleValues(s: NewSchedule, arg: (v: unknown, type?: string) => string): [string, string][] {
  const ms = (v: number | null | undefined): string => fromMs(arg(v ?? null, 'bigint'));
  return [
    ['format_version', arg(s.formatVersion, 'int')],
    ['kind', arg(s.kind, 'text')],
    ['cron', arg(s.cron ?? null, 'text')],
    ['tz', arg(s.tz ?? null, 'text')],
    ['every_ms', arg(s.everyMs ?? null, 'bigint')],
    ['anchor_at', ms(s.anchorAt)],
    ['template_name', arg(s.template.name, 'text')],
    ['template_data', arg(encodePayload(s.template.data), 'bytea')],
    ['template_opts', arg(JSON.stringify(s.template.opts), 'jsonb')],
    ['overlap', arg(s.overlap, 'text')],
    ['max_queued', arg(s.maxQueued, 'int')],
    ['paused', arg(s.paused, 'boolean')],
    ['next_run_at', ms(s.nextRunAt)],
    ['last_fired_for', ms(s.lastFiredFor)],
    ['last_job_id', arg(s.lastJobId, 'text')],
    ['queued_ticks', arg(s.queuedTicks, 'bigint[]')],
    ['run_count', arg(s.runCount, 'bigint')],
    ['definition_hash', arg(s.definitionHash, 'text')],
    ['definition_version', arg(s.definitionVersion, 'bigint')],
    ['missed', arg(s.missed ?? null, 'text')],
    ['tolerance_ms', arg(s.toleranceMs ?? null, 'bigint')],
    ['catch_up', arg(json(s.catchUp), 'jsonb')],
    ['start_at', ms(s.startAt)],
    ['end_at', ms(s.endAt)],
    ['"limit"', arg(s.limit ?? null, 'int')],
    ['ended_reason', arg(s.endedReason ?? null, 'text')],
    ['ext', arg(json(s.ext), 'jsonb')],
  ];
}

/**
 * Creates (`expectedRev: null`: `exists` when the key is taken) or replaces (`rev` must match: else `conflict`) a
 * schedule; the store stamps scope, `rev` and the times. `firstJob` is inserted in the same transaction, after the
 * schedule row, so a put that finds the key taken inserts nothing.
 */
export async function putSchedule(ctx: ScheduleContext, scope: Scope, req: PutScheduleRequest): Promise<PutScheduleResult> {
  checkPutSchedule(scope, req, ctx.maxIdBytes);
  const schedules = ts(ctx.schema, 'schedules');
  return inTransaction(ctx, 'putSchedule', async (client) => {
    await lockQueue(ctx, client, scope);
    const { params, arg } = paramsOf(scope.namespace, scope.queue, req.schedule.key);
    const clock = clockCte(params, ctx.clock);
    const values = scheduleValues(req.schedule, arg);
    const sql =
      req.expectedRev === null
        ? `WITH ${clock} INSERT INTO ${schedules} (namespace, queue, key, rev, created_at, updated_at, ${values.map(([c]) => c).join(', ')})
           SELECT $1, $2, $3, 1, t, t, ${values.map(([, v]) => v).join(', ')} FROM c
           ON CONFLICT (namespace, queue, key) DO NOTHING RETURNING ${SCHEDULE_COLUMNS}`
        : `WITH ${clock} UPDATE ${schedules} SET ${values.map(([c, v]) => `${c} = ${v}`).join(', ')}, rev = rev + 1, updated_at = ${T}
           WHERE namespace = $1 AND queue = $2 AND key = $3 AND rev = ${arg(req.expectedRev, 'bigint')} RETURNING ${SCHEDULE_COLUMNS}`;
    const row = (await client.query(sql, params)).rows[0] as Record<string, unknown> | undefined;
    if (!row) return { ok: false, reason: req.expectedRev === null ? 'exists' : 'conflict' };
    const schedule = toScheduleRecord(row);
    if (req.firstJob) {
      const at = schedule.updatedAt;
      if (at + (req.firstJob.delayMs ?? 0) > Number.MAX_SAFE_INTEGER) bad('putSchedule', 'delayMs puts job runAt beyond the safe integer range');
      await insertScheduled({ ...ctx, clock: () => at }, client, scope, [req.firstJob], {
        scheduleKey: schedule.key,
        scheduledFor: schedule.nextRunAt,
      });
    }
    return { ok: true, schedule };
  });
}

async function read(ctx: ScheduleContext, op: string, sql: string, params: unknown[], write = false): Promise<Record<string, unknown>[]> {
  try {
    return (await query(ctx.pool, sql, params)).rows as Record<string, unknown>[];
  } catch (error) {
    throw mapPgError(error, op, write);
  }
}

export async function getSchedule(ctx: ScheduleContext, scope: Scope, req: { key: string }): Promise<ScheduleRecord | null> {
  checkScheduleKey('getSchedule', scope, req);
  const sql = `SELECT ${SCHEDULE_COLUMNS} FROM ${ts(ctx.schema, 'schedules')} WHERE namespace = $1 AND queue = $2 AND key = $3`;
  const [row] = await read(ctx, 'getSchedule', sql, [scope.namespace, scope.queue, req.key]);
  return row ? toScheduleRecord(row) : null;
}

/** One page in key order after `cursor`; the cursor handed back is the page's last key, null on the last page. */
export async function listSchedules(ctx: ScheduleContext, scope: Scope, req: ListSchedulesRequest): Promise<ListSchedulesResult> {
  checkListSchedules(scope, req);
  const sql = `SELECT ${SCHEDULE_COLUMNS} FROM ${ts(ctx.schema, 'schedules')}
    WHERE namespace = $1 AND queue = $2 AND ($3::text IS NULL OR key COLLATE "C" > $3::text COLLATE "C")
    ORDER BY key COLLATE "C" LIMIT $4`;
  const rows = await read(ctx, 'listSchedules', sql, [scope.namespace, scope.queue, req.cursor ?? null, req.limit + 1]);
  const page = rows.slice(0, req.limit).map((r) => toScheduleRecord(r));
  return { schedules: page, nextCursor: rows.length > req.limit ? page.at(-1)!.key : null };
}

/** Deletes a schedule (only at `expectedRev` when given); when nothing was deleted a second read tells `conflict` from `not-found`. */
export async function deleteSchedule(ctx: ScheduleContext, scope: Scope, req: DeleteScheduleRequest): Promise<DeleteScheduleResult> {
  checkDeleteSchedule(scope, req);
  const schedules = ts(ctx.schema, 'schedules');
  const params = [scope.namespace, scope.queue, req.key, req.expectedRev ?? null];
  const deleted = await read(
    ctx,
    'deleteSchedule',
    `DELETE FROM ${schedules} WHERE namespace = $1 AND queue = $2 AND key = $3 AND ($4::bigint IS NULL OR rev = $4::bigint) RETURNING key`,
    params,
    true,
  );
  if (deleted.length > 0) return { deleted: true };
  const left = await read(ctx, 'deleteSchedule', `SELECT 1 FROM ${schedules} WHERE namespace = $1 AND queue = $2 AND key = $3`, params.slice(0, 3));
  return { deleted: false, reason: left.length > 0 ? 'conflict' : 'not-found' };
}

/**
 * Due schedules at store time, by `nextRunAt` then key: not paused, and either running and due or holding a queued
 * tick, or ended with a queued tick still to fire. Also the earliest `nextRunAt` of any schedule that is not paused or
 * ended. The running part reads the `schedules_due` partial index; ended schedules with queued ticks are rare.
 */
export async function listDueSchedules(ctx: ScheduleContext, scope: Scope, req: { limit: number }): Promise<ListDueSchedulesResult> {
  checkListDue(scope, req);
  const params: unknown[] = [scope.namespace, scope.queue, req.limit];
  const schedules = ts(ctx.schema, 'schedules');
  const live = 'namespace = $1 AND queue = $2 AND NOT paused AND ended_reason IS NULL';
  const sql = `WITH ${clockCte(params, ctx.clock)},
    u AS ((SELECT ${SCHEDULE_COLUMNS}, next_run_at AS due_at FROM ${schedules}
        WHERE ${live} AND (next_run_at <= ${T} OR cardinality(queued_ticks) > 0)
        ORDER BY next_run_at, key COLLATE "C" LIMIT $3)
      UNION ALL
      (SELECT ${SCHEDULE_COLUMNS}, next_run_at AS due_at FROM ${schedules}
        WHERE namespace = $1 AND queue = $2 AND NOT paused AND ended_reason IS NOT NULL AND cardinality(queued_ticks) > 0
        ORDER BY next_run_at, key COLLATE "C" LIMIT $3)),
    d AS (SELECT * FROM u ORDER BY due_at, key COLLATE "C" LIMIT $3)
    SELECT ${epochMs(T)} AS store_now, (SELECT ${epochMs('min(next_run_at)')} FROM ${schedules} WHERE ${live}) AS next_due_at, d.*
    FROM c LEFT JOIN d ON true
    ORDER BY d.due_at, d.key COLLATE "C"`;
  const rows = await read(ctx, 'listDueSchedules', sql, params);
  const head = rows[0]!;
  return {
    now: Number(head['store_now']),
    due: rows.filter((r) => r['key'] !== null).map((r) => toScheduleRecord(r)),
    nextDueAt: head['next_due_at'] === null ? null : Number(head['next_due_at']),
  };
}
