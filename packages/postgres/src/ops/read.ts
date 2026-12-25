import type { Pool } from 'pg';
import type { EventConfig } from '../events.js';
import type { JobCounts, JobRecord, ListByIdsRequest, ListRequest, Scope, StatsResult } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { query } from '../sql/query.js';
import { T, clockCte, epochMs } from '../sql/clock.js';
import { quoteIdent } from '../sql/ident.js';
import { jobColumnsAt, toJobRecord } from './rows.js';
import { checkId, checkList, checkListByIds, checkScope, checkStats } from './validate.js';

/** What the reads need from the store. */
export interface ReadContext {
  pool: Pool;
  schema: string;
  clock?: (() => number) | undefined;
  /** Set when the store publishes event records (opened with `publish: true`). */
  events?: EventConfig | undefined;
}

/**
 * One job by id, or null: the latest row under that id that is not superseded, one statement over `jobs_id_lookup`.
 * A superseded record (moved to `id#<seq>`) is never returned.
 */
export async function get(ctx: ReadContext, scope: Scope, id: string): Promise<JobRecord | null> {
  checkScope('get', scope);
  checkId('get', id);
  const params: unknown[] = [scope.namespace, scope.queue, id];
  const sql = `WITH ${clockCte(params, ctx.clock)}
    SELECT ${jobColumnsAt(T)} FROM ${quoteIdent(ctx.schema)}.jobs
    WHERE namespace = $1 AND queue = $2 AND id = $3 AND NOT superseded ORDER BY seq DESC LIMIT 1`;
  let row: Record<string, unknown> | undefined;
  try {
    row = (await query(ctx.pool, sql, params)).rows[0];
  } catch (error) {
    throw mapPgError(error, 'get', false);
  }
  return row ? toJobRecord(row) : null;
}

/** The rows of one effective state: a due `delayed` row is `waiting`, and only a not-yet-due one is `delayed`. */
function effectiveState(state: string): string {
  if (state === 'waiting') return `(state = 'waiting' OR (state = 'delayed' AND run_at <= ${T}))`;
  if (state === 'delayed') return `state = 'delayed' AND run_at > ${T}`;
  return `state = '${state}'`;
}

// Times compare as the epoch milliseconds a record reports, so rows in the same millisecond tie and go by `seq`.
const ORDER_COLUMNS: Record<NonNullable<ListRequest['orderBy']>, string> = {
  seq: 'seq',
  runAt: epochMs('run_at'),
  startedAt: epochMs('started_at'),
  finishedAt: epochMs('finished_at'),
  deadLetterAt: epochMs('dead_letter_at'),
};

/**
 * One state's records, paged, by `orderBy` (default `seq`) with ties by `seq` in the same direction; an unset time sorts
 * lowest. Superseded records are left out, except that the dead-letter filter lists superseded dead letters under their
 * history key.
 */
export async function list(ctx: ReadContext, scope: Scope, req: ListRequest | ListByIdsRequest): Promise<JobRecord[]> {
  if (typeof req === 'object' && req !== null && 'ids' in req) return listByIds(ctx, scope, req);
  checkList(scope, req);
  const params: unknown[] = [scope.namespace, scope.queue];
  const arg = (v: unknown): string => {
    params.push(v);
    return `$${params.length}`;
  };
  const clock = clockCte(params, ctx.clock);
  const where = ['namespace = $1', 'queue = $2', effectiveState(req.state)];
  const dead = req.deadLetter;
  if (dead) {
    where.push('dead_letter_at IS NOT NULL');
    if (dead.reason !== undefined) where.push(`dead_letter_reason = ${arg(dead.reason)}`);
    if (dead.olderThanMs !== undefined) where.push(`${epochMs('dead_letter_at')} <= ${epochMs(T)} - ${arg(dead.olderThanMs)}::bigint`);
  } else where.push('NOT superseded');
  if (req.name !== undefined) where.push(`name IS NOT DISTINCT FROM ${arg(req.name)}::text`);
  const dir = req.order === 'asc' ? 'ASC NULLS FIRST' : 'DESC NULLS LAST';
  const key = ORDER_COLUMNS[req.orderBy ?? 'seq'];
  const order = key === 'seq' ? `seq ${dir}` : `${key} ${dir}, seq ${dir}`;
  const sql = `WITH ${clock}
    SELECT ${jobColumnsAt(T)} FROM ${quoteIdent(ctx.schema)}.jobs
    WHERE ${where.join(' AND ')}
    ORDER BY ${order} OFFSET ${arg(req.offset)} LIMIT ${arg(req.limit)}`;
  let rows: Record<string, unknown>[];
  try {
    rows = (await query(ctx.pool, sql, params)).rows;
  } catch (error) {
    throw mapPgError(error, 'list', false);
  }
  return rows.map((row) => toJobRecord(row));
}

/** The current records of the ids that exist, in any state, in one statement; no order is promised. */
async function listByIds(ctx: ReadContext, scope: Scope, req: ListByIdsRequest): Promise<JobRecord[]> {
  checkListByIds(scope, req);
  const params: unknown[] = [scope.namespace, scope.queue, req.ids];
  const sql = `WITH ${clockCte(params, ctx.clock)}
    SELECT ${jobColumnsAt(T)} FROM ${quoteIdent(ctx.schema)}.jobs
    WHERE namespace = $1 AND queue = $2 AND id = ANY($3::text[]) AND NOT superseded`;
  let rows: Record<string, unknown>[];
  try {
    rows = (await query(ctx.pool, sql, params)).rows;
  } catch (error) {
    throw mapPgError(error, 'list', false);
  }
  return rows.map((row) => toJobRecord(row));
}

/**
 * The select list shared by `counts` and `stats`: rows per state over `jobs_state` (index-only), the due delayed rows
 * from `jobs_delayed`, and the pause flag. Superseded rows are not counted. Needs the clock CTE `c`.
 */
function countsSelect(schema: string): string {
  const jobs = `${quoteIdent(schema)}.jobs`;
  return `(SELECT COALESCE(jsonb_object_agg(state, n), '{}') FROM (
        SELECT state, count(*) AS n FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND NOT superseded GROUP BY state) s) AS by_state,
      (SELECT count(*) FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND state = 'delayed' AND run_at <= ${T}) AS due,
      COALESCE((SELECT paused FROM ${quoteIdent(schema)}.queues WHERE namespace = $1 AND queue = $2), false) AS paused`;
}

function toCounts(row: Record<string, unknown> | undefined): JobCounts {
  const by = (row?.['by_state'] ?? {}) as Record<string, number | string>;
  const n = (state: string): number => Number(by[state] ?? 0);
  const due = Number(row?.['due'] ?? 0);
  const waiting = n('waiting') + due;
  return {
    waiting,
    delayed: n('delayed') - due,
    active: n('active'),
    completed: n('completed'),
    failed: n('failed'),
    cancelled: n('cancelled'),
    blocked: row?.['paused'] === true ? waiting : 0,
  };
}

/** Jobs per state in one statement; due delayed jobs count as waiting, and `blocked` is every waiting job while paused. */
export async function counts(ctx: ReadContext, scope: Scope): Promise<JobCounts> {
  checkScope('counts', scope);
  const params: unknown[] = [scope.namespace, scope.queue];
  const sql = `WITH ${clockCte(params, ctx.clock)} SELECT ${countsSelect(ctx.schema)} FROM c`;
  try {
    return toCounts((await query(ctx.pool, sql, params)).rows[0]);
  } catch (error) {
    throw mapPgError(error, 'counts', false);
  }
}

/**
 * Counts, the `runAt` of the oldest claimable waiting job (a due delayed job included; null while the queue is paused),
 * the dead letters per reason (superseded ones included) and store time, all from one statement.
 */
export async function stats(ctx: ReadContext, scope: Scope, req: Record<string, never>): Promise<StatsResult> {
  checkStats(scope, req);
  const jobs = `${quoteIdent(ctx.schema)}.jobs`;
  const params: unknown[] = [scope.namespace, scope.queue];
  const oldest = `LEAST(
        (SELECT min(run_at) FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND state = 'waiting'),
        (SELECT min(run_at) FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND state = 'delayed' AND run_at <= ${T}))`;
  const sql = `WITH ${clockCte(params, ctx.clock)}, k AS MATERIALIZED (SELECT ${countsSelect(ctx.schema)} FROM c)
    SELECT k.*, ${epochMs('c.t')} AS now, CASE WHEN k.paused THEN NULL ELSE ${epochMs(oldest)} END AS oldest,
      (SELECT COALESCE(jsonb_object_agg(reason, n), '{}') FROM (
        SELECT dead_letter_reason AS reason, count(*) AS n FROM ${jobs}
        WHERE namespace = $1 AND queue = $2 AND state = 'failed' AND dead_letter_at IS NOT NULL GROUP BY dead_letter_reason) d) AS dead
    FROM k, c`;
  let row: Record<string, unknown> | undefined;
  try {
    row = (await query(ctx.pool, sql, params)).rows[0];
  } catch (error) {
    throw mapPgError(error, 'stats', false);
  }
  const at = row?.['oldest'];
  const deadLettersByReason = (row?.['dead'] ?? {}) as NonNullable<StatsResult['deadLettersByReason']>;
  return {
    counts: toCounts(row),
    oldestWaitingRunAt: at === null || at === undefined ? null : Number(at),
    deadLetters: Object.values(deadLettersByReason).reduce((sum, n) => sum + n, 0),
    deadLettersByReason,
    now: Number(row?.['now']),
  };
}
