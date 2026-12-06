import { QueueObliteratingError, StoreRequestError } from '@sureq/core';
import type { RenewRequest, RenewResult, Scope, SetProgressRequest, SetProgressResult } from '@sureq/core';
import { conflictError, mapPgError } from '../errors.js';
import { EVENTED, eventCte, progressText } from '../events.js';
import { channelName } from '../sql/ident.js';
import { query } from '../sql/query.js';
import { NOW_MS, T, clockCte, epochMs } from '../sql/clock.js';
import { ts } from './add-sql.js';
import { paramsOf } from './admin.js';
import type { ReadContext } from './read.js';
import { encodePayload } from './rows.js';
import { checkRenew, checkSetProgress } from './validate.js';
import { CONSTRAINT, SQLSTATE } from '../sql/codes.js';

// The fenced writes share one statement shape, in autocommit:
//   cur  locks the job's live row (the latest under its id that is not superseded);
//   c    reads the statement clock once that lock is held, so a wait on the lock counts;
//   v    judges the fence (the single check of the contract): a repeat of the last finishing write, then superseded,
//        not-active and expired, plus the range checks of the durations the write adds to store time;
//   go   is the row when the write may proceed; every write CTE reads it, so a rejection changes nothing.

/** What the fenced writes need from the store. */
export interface FencedContext extends ReadContext {
  finalsTtlMs: number;
}

export const MAX_MS = Number.MAX_SAFE_INTEGER;

/** An instant `ms` milliseconds after store time. */
export const later = (ms: string): string => `${T} + ${ms} * interval '1 millisecond'`;

/** The finishing writes, whose repeat with the same token answers the first outcome. */
export type FinalKind = 'complete' | 'fail' | 'release';

/** A duration whose instant must stay a safe integer; `when` (SQL on `cur`) limits the check to some rows. */
export interface RangeCheck {
  ms: string;
  what: string;
  when?: string;
}

export interface FenceOptions {
  /** `$1` namespace, `$2` queue, `$3` id, `$4` token. */
  params: unknown[];
  arg: (v: unknown, type?: string) => string;
  kind: FinalKind | null;
  ranges?: readonly RangeCheck[];
  /** Read the queue's obliterate marker; the write is refused while it is set. */
  marked?: boolean;
}

/** The leading CTEs of a fenced write: `cur, c, [q,] v, go`. */
export function fenceCtes(ctx: FencedContext, o: FenceOptions): string {
  const jobs = ts(ctx.schema, 'jobs');
  const ranges = (o.ranges ?? []).map((r) => `(${r.when ? `NOT (${r.when}) OR ` : ''}${NOW_MS} + ${r.ms} <= ${MAX_MS})`);
  const rangeArray = ranges.length === 0 ? 'ARRAY[]::boolean[]' : `ARRAY[${ranges.join(', ')}]`;
  // The live row's last finishing write first, then the tombstone of an earlier job under this id: tokens are never
  // reissued, so a matching token can only be that write's.
  const repeat =
    o.kind === null
      ? 'SELECT NULL::text AS state, NULL::bigint AS run_at WHERE false'
      : `SELECT cur.final_state AS state, ${epochMs('cur.final_run_at')} AS run_at WHERE cur.final_token = $4 AND cur.final_kind = '${o.kind}'
        UNION ALL
        SELECT f.outcome->>'state', (f.outcome->>'runAt')::bigint FROM ${ts(ctx.schema, 'finals')} f
        WHERE f.namespace = $1 AND f.queue = $2 AND f.id = $3 AND f.token = $4 AND f.kind = '${o.kind}' AND f.expires_at > ${T}
        LIMIT 1`;
  const marker = o.marked
    ? `q AS MATERIALIZED (
      SELECT COALESCE(bool_or(obliterating), false) AS obliterating FROM ${ts(ctx.schema, 'queues')}
      WHERE namespace = $1 AND queue = $2),`
    : `q AS MATERIALIZED (SELECT false AS obliterating),`;
  return `cur AS MATERIALIZED (
      SELECT seq, id, state, token, lease_owner, lease_expires_at, final_token, final_kind, final_state, final_run_at, attempt,
        max_attempts, redrive_count, format_version, worker_id, started_at, run_at, first_run_at
      FROM ${jobs} lk WHERE namespace = $1 AND queue = $2 AND id = $3 AND NOT superseded
      ORDER BY seq DESC LIMIT 1 FOR UPDATE OF lk),
    ${clockCte(o.params, ctx.clock, 'cur')},
    ${marker}
    v AS MATERIALIZED (
      SELECT CASE
          WHEN rep.state IS NOT NULL THEN 'repeat'
          WHEN cur.seq IS NULL THEN 'not-active'
          WHEN cur.token > $4 THEN 'superseded'
          WHEN cur.state <> 'active' OR cur.lease_owner IS NULL OR cur.token < $4 THEN 'not-active'
          WHEN cur.lease_expires_at <= ${T} THEN 'expired'
          ELSE 'pass' END AS verdict,
        rep.state AS rep_state, rep.run_at AS rep_run_at, ${rangeArray} AS ranges, q.obliterating
      FROM q LEFT JOIN cur ON true LEFT JOIN LATERAL (${repeat}) rep ON true),
    go AS MATERIALIZED (SELECT cur.* FROM cur, v WHERE v.verdict = 'pass' AND true = ALL(v.ranges) AND NOT v.obliterating)`;
}

/** The statement's answer about the fence, read from `v`, for the final select. */
export const VERDICT_COLUMNS = `v.verdict, v.rep_state, v.rep_run_at, v.ranges, v.obliterating, ${NOW_MS} AS now`;

export type Row = Record<string, unknown>;
type Judged =
  | { verdict: 'reject'; reason: 'superseded' | 'expired' | 'not-active' }
  | { verdict: 'repeat'; state: string; runAt: number | undefined; now: number }
  | { verdict: 'pass'; now: number };

/**
 * The verdict of a fenced statement's row. Throws for an obliterating queue (checked before the fence) and for the
 * first range check that failed (checked after it), as the memory store does; the statement wrote nothing then.
 */
export function judge(op: string, scope: Scope, row: Row, ranges: readonly RangeCheck[] = []): Judged {
  if (row['obliterating'] === true) throw new QueueObliteratingError({ queue: scope.queue });
  const verdict = row['verdict'] as string;
  const now = Number(row['now']);
  if (verdict === 'repeat') {
    const runAt = row['rep_run_at'];
    return { verdict, state: String(row['rep_state']), runAt: runAt === null || runAt === undefined ? undefined : Number(runAt), now };
  }
  if (verdict !== 'pass') return { verdict: 'reject', reason: verdict as 'superseded' | 'expired' | 'not-active' };
  const failed = (row['ranges'] as boolean[]).indexOf(false);
  if (failed >= 0) throw new StoreRequestError(`${ranges[failed]!.what} beyond the safe integer range`, { operation: op });
  return { verdict, now };
}

/** True for a unique violation of the singleton key index: a concurrent write took the key this statement re-took. */
function lostKeyRace(error: unknown): boolean {
  const e = error as { code?: unknown; constraint?: unknown } | null;
  return e?.code === SQLSTATE.UNIQUE_VIOLATION && e.constraint === CONSTRAINT.SINGLETON;
}

/**
 * Runs a write built by `build` (rebuilt for each try) and returns its rows. A statement that re-takes a singleton key
 * can lose it to a write that committed after its snapshot; that statement wrote nothing, so it is tried again, and
 * after the last try it is reported as a retryable conflict.
 */
export async function runKeyed(ctx: ReadContext, op: string, build: () => { sql: string; params: unknown[] }): Promise<Row[]> {
  for (let attempt = 1; ; attempt++) {
    const { sql, params } = build();
    try {
      return (await query(ctx.pool, sql, params)).rows;
    } catch (error) {
      if (lostKeyRace(error)) {
        if (attempt < 3) continue;
        throw conflictError(error, op);
      }
      throw mapPgError(error, op, true);
    }
  }
}

/** Runs a fenced statement (see `runKeyed`); its one row holds the verdict. */
export async function runFenced(ctx: ReadContext, op: string, build: () => { sql: string; params: unknown[] }): Promise<Row> {
  return (await runKeyed(ctx, op, build))[0] ?? {};
}

/**
 * `cur.singleton_key`'s hold for a job going back to waiting or delayed: taken when no other job holds the key,
 * otherwise the job goes back without it. `letGo` (SQL on the other row `o`) names rows whose hold the same statement
 * drops: they read the snapshot, so they still look held, but count as free.
 */
export function takeHold(schema: string, j: string, letGo?: string): string {
  return `(${j}.singleton_key IS NOT NULL AND NOT EXISTS (
      SELECT 1 FROM ${ts(schema, 'jobs')} o WHERE o.namespace = $1 AND o.queue = $2 AND o.singleton_key = ${j}.singleton_key
        AND o.singleton_held AND o.seq <> ${j}.seq${letGo ? ` AND NOT (${letGo})` : ''}))`;
}

/** The lease columns a closer clears. */
export const CLEAR_LEASE = 'lease_owner = NULL, lease_expires_at = NULL, lease_claim_id = NULL, lease_held = false';

/**
 * Extends the lease to `leaseMs` from store time. `started: true` says the handler of a held lease has started: the
 * hold is cleared and the job's first run is noted; with `batchId` its attempt row records the batch and how long the
 * lease was held first. Bumps `rev` but not `updated_at` (no state change).
 */
export async function renew(ctx: FencedContext, scope: Scope, req: RenewRequest): Promise<RenewResult> {
  checkRenew(scope, req);
  const ranges: RangeCheck[] = [{ ms: '$5::bigint', what: 'leaseMs puts expiresAt' }];
  const row = await runFenced(ctx, 'renew', () => {
    const { params, arg } = paramsOf(scope.namespace, scope.queue, req.id, req.token, req.leaseMs);
    const started = req.started === true;
    const head = fenceCtes(ctx, { params, arg, kind: null, ranges, marked: started });
    const set = [`lease_expires_at = ${later('$5::bigint')}`, 'rev = j.rev + 1'];
    if (started) set.push('lease_held = false', `first_run_at = COALESCE(j.first_run_at, ${T})`);
    const note = [`last_renew_at = ${T}`];
    if (started && req.batchId !== undefined) note.push(`batch_id = ${arg(req.batchId, 'text')}`, `held_ms = ${NOW_MS} - ${epochMs('a.started_at')}`);
    const sql = `WITH ${head},
    upd AS (
      UPDATE ${ts(ctx.schema, 'jobs')} j SET ${set.join(', ')} FROM go WHERE j.seq = go.seq
      RETURNING j.seq, ${epochMs('j.lease_expires_at')} AS expires_ms),
    att AS (
      UPDATE ${ts(ctx.schema, 'attempts')} a SET ${note.join(', ')} FROM upd WHERE a.job_seq = upd.seq AND a.token = $4::bigint)
    SELECT ${VERDICT_COLUMNS}, (SELECT expires_ms FROM upd) AS expires_ms FROM v`;
    return { sql, params };
  });
  const v = judge('renew', scope, row, ranges);
  if (v.verdict === 'reject') return { ok: false, reason: v.reason };
  return { ok: true, expiresAt: Number(row['expires_ms']), now: v.now };
}

/**
 * Writes the job's `progress` (or its `batchProgress`) with store time. Touches no indexed column and not
 * `updated_at`, so the row update can stay on its page (a HOT update).
 */
export async function setProgress(ctx: FencedContext, scope: Scope, req: SetProgressRequest): Promise<SetProgressResult> {
  checkSetProgress(scope, req);
  const column = req.field === 'batchProgress' ? 'batch_progress' : 'progress';
  const row = await runFenced(ctx, 'setProgress', () => {
    const { params, arg } = paramsOf(scope.namespace, scope.queue, req.id, req.token);
    const head = fenceCtes(ctx, { params, arg, kind: null, marked: true });
    const value = arg(encodePayload(req.progress), 'bytea');
    // a record carrying the progress, unless the caller asked for none
    const events = ctx.events && req.publish !== false
      ? `,
    ${eventCte(arg(channelName(ctx.schema, scope.namespace, scope.queue), 'text'), 'upd', {
      queue: '$2::text', jobId: 'upd.id', op: `'setProgress'`, from: `'active'`, to: 'upd.state', rev: 'upd.rev', attempt: 'upd.attempt',
      at: NOW_MS, podId: arg(ctx.events.podId, 'text'), workerId: 'upd.lease_owner', progress: arg(progressText(req.progress), 'text'),
    })}`
      : '';
    const sql = `WITH ${head},
    upd AS (
      UPDATE ${ts(ctx.schema, 'jobs')} j SET ${column} = ${value}, ${column}_at = ${T}, rev = j.rev + 1 FROM go WHERE j.seq = go.seq
      RETURNING j.id, j.state, j.rev, j.attempt, j.lease_owner)${events}
    SELECT ${VERDICT_COLUMNS}${events ? `, ${EVENTED}` : ''} FROM v`;
    return { sql, params };
  });
  const v = judge('setProgress', scope, row);
  if (v.verdict === 'reject') return { ok: false, reason: v.reason };
  return { ok: true, now: v.now };
}
