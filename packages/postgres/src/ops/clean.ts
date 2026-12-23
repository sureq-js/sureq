import type { CleanRequest, CleanResult, Scope } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { clockCte, epochMs } from '../sql/clock.js';
import { query } from '../sql/query.js';
import { finalsInsert, ts } from './add-sql.js';
import { paramsOf, type AdminContext } from './admin.js';
import { NOW_MS, T } from '../sql/clock.js';
import { checkClean } from './validate.js';

// `clean`: one page per call, one statement in autocommit. The statement picks the page by the request's mode, locks
// the picked rows with FOR UPDATE SKIP LOCKED and checks each again under its lock, its state and its mode's rule (its
// age, its expiry, or for keepLast the finished_at the pick ranked it by; a job a claim or another write holds or has
// just moved is left out), then deletes them; attempt rows go by cascade.
//
// Superseded records (`id#<seq>`) are treated as the memory store treats its history records: deleting a live job also
// deletes the superseded records of its id that are not dead letters; `retainExpired` expires those records by their
// own `retain_until`; `keepLast` keeps the newest N of them apart from the live jobs; only the age mode of `failed` deletes superseded dead letters. A deleted live job leaves a finals
// tombstone of its last finishing write, as `remove` does; a superseded record left one when it was superseded.

const FINISHED = new Set(['completed', 'failed', 'cancelled']);
/** The id a superseded row had before it moved to `id#<seq>`; the expression `jobs_superseded` indexes. */
const OLD_ID = (x: string): string => `left(${x}.id, -(length(${x}.seq::text) + 1))`;

/**
 * The page's candidates as `(seq, superseded, ex)` in the order they go, at most `lim` of them, and the mode's own
 * condition on a candidate row `j` beyond its state, which the row must still meet once it is locked.
 */
function candidates(
  req: CleanRequest,
  x: { jobs: string; arg: (v: unknown, type?: string) => string; lim: string },
): { sql: string; recheck: string } {
  const { jobs, arg, lim } = x;
  const state = req.state;
  // bound only where a mode reads it: a parameter no statement uses has no type
  let olderArg: string | undefined;
  const older = (): string => (olderArg ??= arg(req.olderThanMs ?? 0, 'bigint'));
  const nameArg = req.name === undefined ? undefined : arg(req.name, 'text');
  const excluded = req.excludeNames === undefined ? undefined : arg(req.excludeNames, 'text[]');
  const named = (a: string): string =>
    [
      nameArg === undefined ? 'true' : `${a}.name IS NOT DISTINCT FROM ${nameArg}`,
      excluded === undefined ? 'true' : `(${a}.name IS NULL OR ${a}.name <> ALL(${excluded}))`,
    ].join(' AND ');
  const scoped = (a: string): string => `${a}.namespace = $1 AND ${a}.queue = $2`;
  const finishedAt = (a: string): string => epochMs(`COALESCE(${a}.finished_at, ${a}.created_at)`);
  const stateArg = FINISHED.has(state) ? arg(state, 'text') : '';
  const part = (select: string, where: string[], order: string): string =>
    `(SELECT ${select} FROM ${jobs} x WHERE ${where.join(' AND ')} ORDER BY ${order} LIMIT ${lim})`;

  if (req.retainExpired === true) {
    // expired first: by retain_until, or, with olderThanMs, a record a previous release finished (no retain_until, no
    // keep, no dead letter, not retained, named) by finished_at + olderThanMs
    const legacy = (a: string): string =>
      `${a}.retain_until IS NULL AND ${a}.keep IS NULL AND ${a}.dead_letter_at IS NULL AND ${a}.unique_while <> 'retained' AND ${named(a)}`;
    const ex = (a: string): string =>
      `CASE WHEN ${a}.retain_until IS NOT NULL THEN ${epochMs(`${a}.retain_until`)}
        ${req.olderThanMs === undefined ? '' : `WHEN ${legacy(a)} THEN ${finishedAt(a)} + ${older()}`} END`;
    const parts = [
      part(`x.seq, false AS superseded, ${epochMs('x.retain_until')} AS ex`, [
        scoped('x'), 'NOT x.superseded', `x.state = ${stateArg}`, 'x.retain_until IS NOT NULL',
        `x.retain_until < ${T} + interval '1 millisecond'`, `${epochMs('x.retain_until')} <= ${NOW_MS}`,
      ], 'ex, x.seq'),
      part(`x.seq, true AS superseded, ${ex('x')} AS ex`, [
        scoped('x'), 'x.superseded', 'x.dead_letter_at IS NULL', `x.state = ${stateArg}`, `${ex('x')} <= ${NOW_MS}`,
      ], 'ex, x.seq'),
    ];
    if (req.olderThanMs !== undefined) {
      parts.push(part(`x.seq, false AS superseded, ${finishedAt('x')} + ${older()} AS ex`, [
        scoped('x'), 'NOT x.superseded', `x.state = ${stateArg}`, legacy('x'), `${finishedAt('x')} + ${older()} <= ${NOW_MS}`,
      ], 'ex, x.seq'));
    }
    // a live row matches by its retain_until or the legacy rule, a superseded one by either: both are `ex` passing now
    return {
      sql: `SELECT u.seq, u.superseded, u.ex FROM (${parts.join(' UNION ALL ')}) u ORDER BY u.ex, u.seq LIMIT ${lim}`,
      recheck: `${ex('j')} <= ${NOW_MS}`,
    };
  }

  if (req.keepLast !== undefined) {
    // past the newest keepLast by finished_at then seq (never a dead letter or a retained job), oldest first; superseded
    // records are ranked on their own, so reused ids never push out a live job
    const keep = arg(req.keepLast, 'bigint');
    const kept = (a: string): string =>
      `${scoped(a)} AND ${a}.state = ${stateArg} AND ${named(a)} AND ${a}.dead_letter_at IS NULL
          AND ${a}.unique_while <> 'retained'`;
    const past = (superseded: boolean): string => `(SELECT x.seq, ${superseded} AS superseded, ${epochMs('x.finished_at')} AS fin FROM ${jobs} x
        WHERE ${superseded ? '' : 'NOT '}x.superseded AND ${kept('x')}
        ORDER BY x.finished_at DESC, x.seq DESC OFFSET ${keep})`;
    const sql = `SELECT k.seq, k.superseded, k.fin AS ex FROM (${past(false)} UNION ALL ${past(true)}) k
      WHERE ${NOW_MS} - k.fin >= ${older()}
      ORDER BY k.fin, k.seq LIMIT ${lim}`;
    // under its lock the row must still have the finished_at the pick ranked it by: one finished again since is skipped
    const recheck = `${kept('j')} AND ${epochMs('j.finished_at')} IS NOT DISTINCT FROM p.ex`;
    return { sql, recheck };
  }

  // the age mode, by seq: finished jobs by finished_at, waiting and delayed jobs by created_at
  const live =
    state === 'waiting'
      ? `(x.state = 'waiting' OR (x.state = 'delayed' AND x.run_at <= ${T}))`
      : state === 'delayed'
        ? `x.state = 'delayed' AND x.run_at > ${T}`
        : `x.state = ${stateArg}`;
  const ref = FINISHED.has(state) ? finishedAt('x') : epochMs('x.created_at');
  const parts = [part('x.seq, false AS superseded, x.seq AS ex', [scoped('x'), 'NOT x.superseded', live, named('x'), `${NOW_MS} - ${ref} >= ${older()}`], 'x.seq')];
  if (state === 'failed') {
    parts.push(part('x.seq, true AS superseded, x.seq AS ex', [
      scoped('x'), 'x.superseded', `x.state = 'failed'`, 'x.dead_letter_at IS NOT NULL', named('x'), `${NOW_MS} - ${ref} >= ${older()}`,
    ], 'x.seq'));
  }
  const recheckRef = FINISHED.has(state) ? finishedAt('j') : epochMs('j.created_at');
  return {
    sql: `SELECT u.seq, u.superseded, u.ex FROM (${parts.join(' UNION ALL ')}) u ORDER BY u.seq LIMIT ${lim}`,
    recheck: `${NOW_MS} - ${recheckRef} >= ${older()}`,
  };
}

/** The state a picked row must still be in once it is locked. */
function stillMatches(state: CleanRequest['state'], j: string): string {
  if (state === 'waiting') return `(${j}.state = 'waiting' OR (${j}.state = 'delayed' AND ${j}.run_at <= ${T}))`;
  if (state === 'delayed') return `${j}.state = 'delayed' AND ${j}.run_at > ${T}`;
  return `${j}.state = '${state}'`;
}

/**
 * Deletes up to `limit` jobs of one state by the request's mode: age (`olderThanMs`, by `seq`), `retainExpired`
 * (expired first) or `keepLast` (past the newest N, oldest first). `remaining` says more matched than the page held.
 */
export async function clean(ctx: AdminContext, scope: Scope, req: CleanRequest): Promise<CleanResult> {
  checkClean(scope, req);
  const { params, arg } = paramsOf(scope.namespace, scope.queue);
  const clock = clockCte(params, ctx.clock);
  const jobs = ts(ctx.schema, 'jobs');
  const limit = arg(req.limit, 'int');
  const lim = arg(req.limit + 1, 'int');
  const ttl = arg(ctx.finalsTtlMs);
  const picked = candidates(req, { jobs, arg, lim });
  const sql = `WITH ${clock},
    m AS MATERIALIZED (${picked.sql}),
    pick AS MATERIALIZED (SELECT seq, superseded, ex FROM m ORDER BY ex, seq LIMIT ${limit}),
    lk AS MATERIALIZED (
      SELECT j.seq, j.id, j.superseded, j.final_token, j.final_kind, j.final_state, j.final_run_at, j.finished_at
      FROM ${jobs} j JOIN pick p ON p.seq = j.seq
      -- the mode's rule again: FOR UPDATE re-evaluates this WHERE on the row's latest version, the pick saw the snapshot's
      WHERE j.superseded = p.superseded AND ${stillMatches(req.state, 'j')} AND ${picked.recheck}
      FOR UPDATE OF j SKIP LOCKED),
    sib AS MATERIALIZED (
      SELECT h.seq FROM ${jobs} h JOIN lk ON NOT lk.superseded AND ${OLD_ID('h')} = lk.id
      WHERE h.namespace = $1 AND h.queue = $2 AND h.superseded AND h.dead_letter_at IS NULL
        AND h.seq NOT IN (SELECT seq FROM pick)
      FOR UPDATE OF h SKIP LOCKED),
    del AS (
      DELETE FROM ${jobs} j USING lk WHERE j.seq = lk.seq
      RETURNING j.namespace, j.queue, lk.id AS old_id, j.seq, lk.final_token, lk.final_kind, lk.final_state, lk.final_run_at,
        lk.finished_at, lk.superseded),
    gone AS (DELETE FROM ${jobs} j USING sib WHERE j.seq = sib.seq),
    fin AS (${finalsInsert(ctx.schema, 'del', T, ttl, 'NOT superseded')})
    SELECT (SELECT count(*) FROM del)::int AS removed, (SELECT count(*) FROM m) > ${limit} AS remaining`;
  let row: Record<string, unknown> | undefined;
  try {
    row = (await query(ctx.pool, sql, params)).rows[0];
  } catch (error) {
    throw mapPgError(error, 'clean', true);
  }
  return { removed: Number(row?.['removed'] ?? 0), remaining: row?.['remaining'] === true };
}
