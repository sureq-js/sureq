import type { FireScheduleBatchRequest, FireScheduleRequest, FireScheduleResult, ScheduleRecord, Scope } from '@sureq/core';
import type pg from 'pg';
import { clockCte, epochMs } from '../sql/clock.js';
import { insertScheduled } from './add.js';
import { fromMs, ts } from './add-sql.js';
import { paramsOf } from './admin.js';
import { SCHEDULE_COLUMNS, toScheduleRecord } from './rows.js';
import { inTransaction, lockQueue, type ScheduleContext } from './schedules.js';
import { bad } from './validate.js';
import { checkFire, isBatchFire } from './validate-registry.js';

// `fireSchedule`: one short transaction. It takes the queue row FOR SHARE (the obliterate marker), then the schedule
// row FOR UPDATE and reads store time once it holds it, so concurrent fires of one tick run one after the other and
// every one after the first sees the new `rev` and answers `conflict`. The overlap and backlog rules are the memory
// store's; the fired jobs are inserted as `add` inserts them, `ignore` on a duplicate id.

const OP = 'fireSchedule';
const UNFINISHED = new Set(['waiting', 'delayed', 'active']);

/** The schedule row locked, store time read after the lock, and the state of the schedule's last job. */
async function lockSchedule(
  ctx: ScheduleContext,
  client: pg.PoolClient,
  scope: Scope,
  key: string,
): Promise<{ rec: ScheduleRecord | null; now: number; lastState: string | null }> {
  const params: unknown[] = [scope.namespace, scope.queue, key];
  const sql = `WITH s AS (SELECT ${SCHEDULE_COLUMNS} FROM ${ts(ctx.schema, 'schedules')}
        WHERE namespace = $1 AND queue = $2 AND key = $3 FOR UPDATE),
      ${clockCte(params, ctx.clock, 's')}
    SELECT ${epochMs('(SELECT t FROM c)')} AS store_now,
      (SELECT j.state FROM ${ts(ctx.schema, 'jobs')} j
        WHERE j.namespace = $1 AND j.queue = $2 AND j.id = s.last_job_id AND NOT j.superseded ORDER BY j.seq DESC LIMIT 1) AS last_state,
      s.*
    FROM c LEFT JOIN s ON true`;
  const row = (await client.query(sql, params)).rows[0] as Record<string, unknown>;
  return {
    rec: row['key'] === null ? null : toScheduleRecord(row, OP),
    now: Number(row['store_now']),
    lastState: (row['last_state'] as string | null) ?? null,
  };
}

/** Writes the schedule's new fields with `rev + 1` and `updatedAt = now`, and returns the stored record. */
async function writeSchedule(ctx: ScheduleContext, client: pg.PoolClient, scope: Scope, next: ScheduleRecord, now: number): Promise<ScheduleRecord> {
  const { params, arg } = paramsOf(scope.namespace, scope.queue, next.key);
  const sql = `UPDATE ${ts(ctx.schema, 'schedules')} SET next_run_at = ${fromMs(arg(next.nextRunAt, 'bigint'))},
      queued_ticks = ${arg(next.queuedTicks, 'bigint[]')}, last_fired_for = ${fromMs(arg(next.lastFiredFor, 'bigint'))},
      last_job_id = ${arg(next.lastJobId, 'text')}, run_count = ${arg(next.runCount, 'bigint')},
      ended_reason = ${arg(next.endedReason ?? null, 'text')}, rev = rev + 1, updated_at = ${fromMs(arg(now, 'bigint'))}
    WHERE namespace = $1 AND queue = $2 AND key = $3 RETURNING ${SCHEDULE_COLUMNS}`;
  return toScheduleRecord((await client.query(sql, params)).rows[0] as Record<string, unknown>, OP);
}

/**
 * One schedule tick, all or nothing: `gone` (also once ended), `conflict`, `paused`, `early`, then the overlap policy,
 * then the inserts. An empty `jobs` list moves the schedule on without a job (`advanced`); `nextRunAt: null` ends it
 * whatever the overlap policy does with the tick. An ended schedule is `gone`, except to a backlog fire while it still
 * holds queued ticks.
 */
export async function fireSchedule(ctx: ScheduleContext, scope: Scope, req: FireScheduleRequest | FireScheduleBatchRequest): Promise<FireScheduleResult> {
  checkFire(scope, req, ctx.maxIdBytes);
  return inTransaction(ctx, OP, async (client) => {
    await lockQueue(ctx, client, scope);
    const { rec, now, lastState } = await lockSchedule(ctx, client, scope, req.key);
    if (!rec || (rec.endedReason !== null && (req.mode === 'tick' || rec.queuedTicks.length === 0))) return { outcome: 'gone' };
    if (rec.rev !== req.expectedRev) return { outcome: 'conflict' };
    if (rec.paused) return { outcome: 'paused' };
    const tick = req.mode === 'tick';
    if (tick && now < rec.nextRunAt) return { outcome: 'early' };
    const scheduledFor = tick ? rec.nextRunAt : rec.queuedTicks[0];
    if (scheduledFor === undefined) bad(OP, 'backlog mode needs a queued tick');
    const batch = isBatchFire(req);
    const jobs = batch ? req.jobs : [req.job];
    const bypass = batch && req.bypassOverlap === true;
    if (!batch && req.job.id !== `sched:${req.key}:${scheduledFor}`) bad(OP, `job.id must be sched:${req.key}:${scheduledFor}`);
    for (const job of jobs) {
      if (now + (job.delayMs ?? 0) > Number.MAX_SAFE_INTEGER) bad(OP, 'delayMs puts job runAt beyond the safe integer range');
    }
    const unfinished = rec.lastJobId !== null && lastState !== null && UNFINISHED.has(lastState);
    const write = async (patch: Partial<ScheduleRecord>): Promise<ScheduleRecord> => writeSchedule(ctx, client, scope, { ...rec, ...patch }, now);
    // the tick's own move: the next tick, or the end of the schedule (its `nextRunAt` stays as it was)
    const ends = req.nextRunAt === null;
    const moved: Partial<ScheduleRecord> = ends ? {} : { nextRunAt: req.nextRunAt! };
    const ended: Partial<ScheduleRecord> = ends ? { endedReason: (req as FireScheduleBatchRequest).endedReason! } : {};
    const checked = jobs.length > 0 && !bypass;
    if (!tick && checked && unfinished) return { outcome: 'busy' };
    // an ending tick ends the schedule even when skipped or queued; ticks already queued still fire in backlog mode
    if (tick && checked && rec.overlap === 'skip' && unfinished) return { outcome: 'skipped', reason: 'overlap', schedule: await write({ ...moved, ...ended }) };
    if (tick && checked && rec.overlap === 'queue' && (unfinished || rec.queuedTicks.length > 0)) {
      if (rec.queuedTicks.length >= rec.maxQueued) return { outcome: 'skipped', reason: 'backlog-full', schedule: await write({ ...moved, ...ended }) };
      return { outcome: 'queued', schedule: await write({ ...moved, ...ended, queuedTicks: [...rec.queuedTicks, scheduledFor] }) };
    }
    const advance = tick ? { ...moved, ...ended } : { queuedTicks: rec.queuedTicks.slice(1) };
    if (jobs.length === 0) return { outcome: 'advanced', schedule: await write(advance) };
    // the jobs take the instant the schedule row was locked at, so the whole fire has one store time
    const jobIds = await insertScheduled({ ...ctx, clock: () => now }, client, scope, jobs, { scheduleKey: rec.key, scheduledFor }, 'fireSchedule');
    const schedule = await write({ lastFiredFor: scheduledFor, lastJobId: jobIds[0]!, runCount: rec.runCount + jobIds.length, ...advance });
    return { outcome: 'fired', jobId: jobIds[0]!, jobIds, schedule };
  });
}
