import type { CompleteRequest, CompleteResult, FailRequest, FailResult, ReleaseRequest, ReleaseResult, Scope } from '@sureq/core';
import { EVENTED, eventCte } from '../events.js';
import { WOKE, wakeCte } from '../notify.js';
import { NOW_MS, T, epochMs } from '../sql/clock.js';
import { channelName } from '../sql/ident.js';
import { finalsInsert, fromMs, ts } from './add-sql.js';
import { paramsOf } from './admin.js';
import { capCte, closeAttemptCte, droppedCount, historyMax, trimCte } from './attempts.js';
import type { AttemptEndSql, HistoryOption } from './attempts.js';
import {
  CLEAR_LEASE, VERDICT_COLUMNS, fenceCtes, judge, later, runFenced, takeHold,
} from './fenced.js';
import type { FencedContext, FinalKind, RangeCheck, Row } from './fenced.js';
import { encodePayload, encodePayloadOrNull } from './rows.js';
import { checkComplete, checkFail, checkRelease } from './validate.js';

// The finishing writes: complete, fail and release. Each is one fenced statement that moves the job, records the
// write as the job's last finishing write (so a repeat with the same token answers the same), closes the attempt's
// row and, for a finished job, applies its retention: a discarded job is deleted in the same statement and leaves a
// finals tombstone that answers the repeat instead.

/** The parts of a finishing write that differ by method. */
interface Closer {
  kind: FinalKind;
  history: (HistoryOption & { pausedMs?: number | undefined }) | undefined;
  end: AttemptEndSql;
  /** The job columns the write sets, besides the lease, the last finishing write, `updated_at`, `rev` and the cap. */
  set: string[];
  /** The final state the last finishing write records (SQL on the job row `j`). */
  finalState: string;
  /** When the job is deleted instead (SQL on the locked row under `alias`). */
  gone: (alias: string) => string;
  /** The final state a deleted job's tombstone records. */
  goneState?: string;
  /** A wake-up on `channel` (SQL) when `rows` (a query over `upd`) returns a row. */
  wake?: { channel: string; rows: string } | undefined;
  /** The event record's reason, SQL over the moved row `m` (`ev_state`, `ev_dead`); none when absent. Built only when publishing. */
  reason?: () => string;
}

/** The statement of a finishing write: the fence, the cap, the job update or delete, the tombstone and the attempt row. */
function closerStatement(
  ctx: FencedContext,
  o: { params: unknown[]; arg: (v: unknown, type?: string) => string; ranges: readonly RangeCheck[]; scope: Scope },
  c: Closer,
): string {
  const { arg } = o;
  const head = fenceCtes(ctx, { params: o.params, arg, kind: c.kind, ranges: o.ranges });
  const jobs = ts(ctx.schema, 'jobs');
  const recording = c.history !== false;
  const scopeArgs: [string, string] = ['$1', '$2'];
  const attemptCtes = recording
    ? `,
    shutting AS (SELECT go.* FROM go JOIN upd ON upd.seq = go.seq),
    ${closeAttemptCte('closed', {
      schema: ctx.schema,
      source: 'shutting',
      scope: scopeArgs,
      t: T,
      end: c.end,
      pausedMs: arg((c.history ? c.history.pausedMs : undefined) ?? null, 'bigint'),
      dropped: 'dropped',
    })},
    ${trimCte('trimmed', ctx.schema, 'dropped')}`
    : '';
  const cap = recording
    ? `${capCte('dropped', { schema: ctx.schema, jobs: 'go', max: arg(historyMax(c.history), 'bigint'), mode: 'close', when: `NOT (${c.gone('j')})` })},`
    : '';
  const truncated = recording ? `j.attempts_truncated + ${droppedCount('dropped', 'j.seq')}` : 'j.attempts_truncated';
  const ttl = arg(ctx.finalsTtlMs);
  // a record per moved row, a deleted one included: its rev is the one the write would have given it
  const moved = `(SELECT ev_id, ev_state, ev_rev, ev_attempt, ev_owner, ev_dead FROM upd
      UNION ALL SELECT old_id, final_state, ev_rev, ev_attempt, ev_owner, false FROM del) m`;
  const events = ctx.events
    ? `,
    ${eventCte(arg(channelName(ctx.schema, o.scope.namespace, o.scope.queue), 'text'), moved, {
      queue: '$2::text', jobId: 'm.ev_id', op: `'${c.kind}'`, from: `'active'`, to: 'm.ev_state', rev: 'm.ev_rev', attempt: 'm.ev_attempt',
      at: NOW_MS, podId: arg(ctx.events.podId, 'text'), workerId: 'm.ev_owner', ...(c.reason !== undefined && { reason: c.reason() }),
    })}`
    : '';
  return `WITH ${head},
    ${cap}
    upd AS (
      UPDATE ${jobs} j SET ${c.set.join(', ')}, ${CLEAR_LEASE}, final_token = $4::bigint, final_kind = '${c.kind}',
        final_state = ${c.finalState}, updated_at = ${T}, rev = j.rev + 1, attempts_truncated = ${truncated}
      FROM go WHERE j.seq = go.seq AND NOT (${c.gone('go')})
      RETURNING j.seq, j.final_state AS out_state, ${epochMs('j.final_run_at')} AS out_run_at, j.id AS ev_id, j.state AS ev_state,
        j.rev AS ev_rev, j.attempt AS ev_attempt, go.lease_owner AS ev_owner, j.dead_letter_at IS NOT NULL AS ev_dead),
    del AS (
      DELETE FROM ${jobs} j USING go WHERE j.seq = go.seq AND ${c.gone('go')}
      RETURNING j.namespace, j.queue, go.id AS old_id, j.seq, $4::bigint AS final_token, '${c.kind}'::text AS final_kind,
        ${c.goneState ?? 'NULL'}::text AS final_state, NULL::timestamptz AS final_run_at, ${T} AS finished_at,
        j.rev + 1 AS ev_rev, j.attempt AS ev_attempt, go.lease_owner AS ev_owner),
    fin AS (${finalsInsert(ctx.schema, 'del', T, ttl)})${attemptCtes}${c.wake ? `,
    ${wakeCte(c.wake.channel, c.wake.rows)}` : ''}${events}
    SELECT ${VERDICT_COLUMNS}${c.wake ? `, ${WOKE}` : ''}${events ? `, ${EVENTED}` : ''}, COALESCE((SELECT out_state FROM upd), (SELECT final_state FROM del)) AS out_state,
      (SELECT out_run_at FROM upd) AS out_run_at
    FROM v`;
}

/** `retainUntil` from `retention.retainMs`, or null. */
function retainUntil(arg: (v: unknown, type?: string) => string, retainMs: number | undefined): { sql: string; check: RangeCheck[] } {
  if (retainMs === undefined) return { sql: 'NULL', check: [] };
  const ms = arg(retainMs, 'bigint');
  return { sql: fromMs(`(${NOW_MS} + ${ms})`), check: [{ ms, what: 'retention.retainMs puts retainUntil' }] };
}

async function finish(ctx: FencedContext, scope: Scope, op: FinalKind, id: string, token: number,
  make: (arg: (v: unknown, type?: string) => string) => { closer: Closer; ranges: RangeCheck[] }): Promise<{ row: Row; ranges: RangeCheck[] }> {
  let ranges: RangeCheck[] = [];
  const row = await runFenced(ctx, op, () => {
    const { params, arg } = paramsOf(scope.namespace, scope.queue, id, token);
    const built = make(arg);
    ranges = built.ranges;
    return { sql: closerStatement(ctx, { params, arg, ranges, scope }, built.closer), params };
  });
  return { row, ranges };
}

const WORKER_END = (outcome: string, error: string): AttemptEndSql => ({
  outcome: `'${outcome}'`,
  endedBy: `'worker'`,
  error,
  reason: 'NULL::text',
});

/** Finishes an active job as `completed` with its result; `retention` deletes it or sets `retainUntil`. */
export async function complete(ctx: FencedContext, scope: Scope, req: CompleteRequest): Promise<CompleteResult> {
  checkComplete(scope, req);
  const { row, ranges } = await finish(ctx, scope, 'complete', req.id, req.token, (arg) => {
    const retain = retainUntil(arg, req.retention?.retainMs);
    const discard = req.retention?.discard === true;
    const closer: Closer = {
      kind: 'complete',
      history: req.history,
      end: WORKER_END('completed', 'NULL::bytea'),
      set: [`state = 'completed'`, `result = ${arg(encodePayloadOrNull(req.result), 'bytea')}`, `finished_at = ${T}`,
        'final_run_at = NULL', `retain_until = ${retain.sql}`],
      finalState: `'completed'`,
      gone: () => String(discard),
      goneState: `'completed'`,
    };
    return { closer, ranges: retain.check };
  });
  const v = judge('complete', scope, row, ranges);
  if (v.verdict === 'reject') return { ok: false, reason: v.reason };
  if (v.verdict === 'repeat') return { ok: true, now: v.now, repeated: true };
  return { ok: true, now: v.now };
}

/**
 * Records a failed attempt. With `retryInMs` and attempts left the job goes back `delayed` (stored as `waiting` when it
 * is due at once); otherwise it fails for good: a dead letter unless `deadLetter: false` (`legacy` when the field is
 * absent), with `retainUntil` from `deadLetter.keepMs`, or for a plain failure from `retention`.
 */
export async function fail(ctx: FencedContext, scope: Scope, req: FailRequest): Promise<FailResult> {
  checkFail(scope, req);
  const { row, ranges } = await finish(ctx, scope, 'fail', req.id, req.token, (arg) => {
    const retryMs = req.retryInMs === undefined ? undefined : arg(req.retryInMs, 'bigint');
    const retry = (alias: string): string => (retryMs === undefined ? 'false' : `${alias}.attempt < ${alias}.max_attempts`);
    const R = retry('go');
    const checks: RangeCheck[] = retryMs === undefined ? [] : [{ ms: retryMs, what: 'retryInMs puts runAt', when: retry('cur') }];
    const dead = req.deadLetter;
    const error = arg(encodePayload(req.error), 'bytea');
    const set = [
      `error = ${error}`,
      // A job due at once is stored waiting; it reads the same, and its claim takes the claim index.
      `state = CASE WHEN ${R} THEN '${req.retryInMs === 0 ? 'waiting' : 'delayed'}' ELSE 'failed' END`,
      `run_at = CASE WHEN ${R} THEN ${later(retryMs ?? '0')} ELSE j.run_at END`,
      `final_run_at = CASE WHEN ${R} THEN ${later(retryMs ?? '0')} END`,
      `finished_at = CASE WHEN ${R} THEN j.finished_at ELSE ${T} END`,
      `singleton_held = CASE WHEN ${R} THEN ${takeHold(ctx.schema, 'j')} ELSE false END`,
    ];
    let retain: string;
    if (dead === false) {
      const r = retainUntil(arg, req.retention?.retainMs);
      retain = r.sql;
      checks.push(...r.check);
    } else {
      const reason = dead === undefined ? 'legacy' : (dead.reason ?? 'exhausted');
      set.push(`dead_letter_at = CASE WHEN ${R} THEN j.dead_letter_at ELSE ${T} END`,
        `dead_letter_reason = CASE WHEN ${R} THEN j.dead_letter_reason ELSE ${arg(reason, 'text')} END`);
      const keepMs = dead?.keepMs;
      if (keepMs !== undefined) {
        const ms = arg(keepMs, 'bigint');
        checks.push({ ms, what: 'deadLetter.keepMs puts retainUntil' });
        retain = fromMs(`(${NOW_MS} + ${ms})`);
      } else {
        retain = 'NULL';
      }
      // a dead letter keeps its own life: `retention` does not apply, but its range is still checked
      checks.push(...retainUntil(arg, req.retention?.retainMs).check);
    }
    set.push(`retain_until = CASE WHEN ${R} THEN j.retain_until ELSE ${retain} END`);
    const discard = dead === false && req.retention?.discard === true;
    const closer: Closer = {
      kind: 'fail',
      history: req.history,
      end: WORKER_END('failed', error),
      set,
      finalState: `CASE WHEN ${R} THEN 'delayed' ELSE 'failed' END`,
      gone: (alias) => (discard ? `NOT (${retry(alias)})` : 'false'),
      goneState: `'failed'`,
      reason: () => `CASE WHEN m.ev_state = 'failed' AND m.ev_dead THEN 'dead-letter' END`,
      // a retry due at once is claimable now
      wake: req.retryInMs === 0
        ? { channel: arg(channelName(ctx.schema, scope.namespace, scope.queue), 'text'), rows: `SELECT 1 FROM upd WHERE upd.out_state = 'delayed'` }
        : undefined,
    };
    return { closer, ranges: checks };
  });
  const v = judge('fail', scope, row, ranges);
  if (v.verdict === 'reject') return { ok: false, reason: v.reason };
  if (v.verdict === 'repeat') {
    return { ok: true, state: v.state as 'delayed' | 'failed', ...(v.runAt !== undefined && { runAt: v.runAt }), now: v.now, repeated: true };
  }
  if (row['out_state'] === 'delayed') return { ok: true, state: 'delayed', runAt: Number(row['out_run_at']), now: v.now };
  return { ok: true, state: 'failed', now: v.now };
}

/**
 * Gives an active job back: `waiting` now, or `delayed` for `delayMs`. `refundAttempt` takes the attempt back; a job
 * whose handler never ran that is back at attempt 0 has not run at all, so its first run is cleared. Only a `snooze`
 * counts in `snoozeCount`. The attempt row closes `released` with the reason.
 */
export async function release(ctx: FencedContext, scope: Scope, req: ReleaseRequest): Promise<ReleaseResult> {
  checkRelease(scope, req);
  const state = (req.delayMs ?? 0) > 0 ? 'delayed' : 'waiting';
  const { row, ranges } = await finish(ctx, scope, 'release', req.id, req.token, (arg) => {
    const delayMs = arg(req.delayMs ?? 0, 'bigint');
    const set = [`state = '${state}'`, `run_at = ${later(delayMs)}`, `final_run_at = ${later(delayMs)}`,
      `singleton_held = ${takeHold(ctx.schema, 'j')}`];
    if (req.refundAttempt) set.push('attempt = j.attempt - 1');
    if (req.refundAttempt && !req.handlerStarted) set.push('first_run_at = CASE WHEN j.attempt = 1 THEN NULL ELSE j.first_run_at END');
    if (req.reason === 'snooze') set.push('snooze_count = j.snooze_count + 1');
    const closer: Closer = {
      kind: 'release',
      history: req.history,
      // bound only when an attempt row takes it: a parameter no statement uses has no type
      end: { outcome: `'released'`, endedBy: `'shutdown'`, error: 'NULL::bytea', reason: req.history === false ? 'NULL::text' : arg(req.reason ?? null, 'text') },
      set,
      finalState: `'${state}'`,
      gone: () => 'false',
      reason: () => arg(req.reason ?? null, 'text'),
      // a job given back to waiting is claimable now
      wake: state === 'waiting' ? { channel: arg(channelName(ctx.schema, scope.namespace, scope.queue), 'text'), rows: 'SELECT 1 FROM upd' } : undefined,
    };
    return { closer, ranges: [{ ms: delayMs, what: 'delayMs puts runAt' }] };
  });
  const v = judge('release', scope, row, ranges);
  if (v.verdict === 'reject') return { ok: false, reason: v.reason };
  if (v.verdict === 'repeat') return { ok: true, state: v.state as 'waiting' | 'delayed', runAt: v.runAt!, now: v.now, repeated: true };
  return { ok: true, state, runAt: Number(row['out_run_at']), now: v.now };
}
