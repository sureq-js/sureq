import { QueueNotIdleError, QueueObliteratingError, StoreRequestError } from '@sureq/core';
import type {
  GetAttemptsRequest, GetAttemptsResult, ObliterateRequest, ObliterateResult, RedriveOutcome, RedriveRequest, Scope, StoredAttempt,
} from '@sureq/core';
import type pg from 'pg';
import { mapPgError } from '../errors.js';
import { EVENTED, eventCte } from '../events.js';
import { WOKE, wakeCte } from '../notify.js';
import { channelName } from '../sql/ident.js';
import { clockCte, epochMs } from '../sql/clock.js';
import { query, retryConflict } from '../sql/query.js';
import { finalsInsert, ts } from './add-sql.js';
import { historySeq, paramsOf, type AdminContext } from './admin.js';
import { NOW_MS, T } from '../sql/clock.js';
import { MAX_MS, later, runKeyed, takeHold } from './fenced.js';
import type { ReadContext } from './read.js';
import { decodePayload } from './rows.js';
import { checkGetAttempts, checkObliterate, checkRedrive } from './validate.js';

// The queue-level operations: a job's attempt history, redrive of failed jobs and obliterate of a whole queue (clean is
// in clean.ts).
//
// Obliterate and the writers that check its marker serialise on the queue's `queues` row. Obliterate takes it FOR
// UPDATE in its own statement before it reads or deletes any job; add takes it FOR SHARE (add.ts) and claim and redrive
// FOR KEY SHARE, all three in the statement or transaction that writes. So a writer either commits before obliterate
// reads the queue's jobs (and its rows are deleted or counted as active), or waits and then reads the marker obliterate
// committed. Once a page has set the marker, every later page runs under it until the last one deletes the row.

/** Attempt records a page holds when the request names no limit. */
const DEFAULT_ATTEMPTS_LIMIT = 100;

const ATTEMPT_COLUMNS = `a.format_version, a.job_id, a.attempt, a.cycle, a.token, a.worker_id, a.host,
  ${epochMs('a.started_at')} AS started_at, ${epochMs('a.finished_at')} AS finished_at, a.duration_ms, a.wait_ms, a.batch_id,
  a.held_ms, a.outcome, a.error, a.ended_by, a.reason, a.paused_ms, ${epochMs('a.last_renew_at')} AS last_renew_at`;

const numOrNull = (v: unknown): number | null => (v === null || v === undefined ? null : Number(v));
const strOrNull = (v: unknown): string | null => (v === null || v === undefined ? null : String(v));

function toAttempt(r: Record<string, unknown>): StoredAttempt {
  return {
    formatVersion: Number(r['format_version']),
    jobId: String(r['job_id']),
    attempt: Number(r['attempt']),
    cycle: Number(r['cycle']),
    token: Number(r['token']),
    workerId: String(r['worker_id']),
    host: strOrNull(r['host']),
    startedAt: Number(r['started_at']),
    finishedAt: numOrNull(r['finished_at']),
    durationMs: numOrNull(r['duration_ms']),
    waitMs: Number(r['wait_ms']),
    batchId: strOrNull(r['batch_id']),
    heldMs: numOrNull(r['held_ms']),
    outcome: r['outcome'] as StoredAttempt['outcome'],
    error: r['error'] === null || r['error'] === undefined ? null : decodePayload(r['error'] as Uint8Array),
    endedBy: strOrNull(r['ended_by']) as StoredAttempt['endedBy'],
    reason: strOrNull(r['reason']) as NonNullable<StoredAttempt['reason']> | null,
    pausedMs: numOrNull(r['paused_ms']),
    lastRenewAt: Number(r['last_renew_at']),
  };
}

/**
 * One page of a job's attempt records by token, after `cursor`. A plain id reads the live job; a history key
 * `id#<seq>` reads that superseded record. `truncated` is the job's count of records the cap dropped.
 */
export async function getAttempts(ctx: ReadContext, scope: Scope, req: GetAttemptsRequest): Promise<GetAttemptsResult> {
  checkGetAttempts(scope, req);
  const { params, arg } = paramsOf(scope.namespace, scope.queue, req.id);
  const seq = historySeq(req.id);
  const target =
    seq === undefined
      ? `id = $3 AND NOT superseded ORDER BY seq DESC LIMIT 1`
      : `seq = ${arg(seq, 'bigint')} AND id = $3 AND superseded`;
  const limit = req.limit ?? DEFAULT_ATTEMPTS_LIMIT;
  const sql = `WITH j AS MATERIALIZED (
      SELECT seq, attempts_truncated FROM ${ts(ctx.schema, 'jobs')} WHERE namespace = $1 AND queue = $2 AND ${target})
    SELECT j.attempts_truncated AS truncated, x.*
    FROM j LEFT JOIN LATERAL (
      SELECT ${ATTEMPT_COLUMNS} FROM ${ts(ctx.schema, 'attempts')} a
      WHERE a.job_seq = j.seq AND a.token > ${arg(req.cursor ?? '0', 'bigint')}
      ORDER BY a.token LIMIT ${arg(limit + 1, 'int')}) x ON true
    ORDER BY x.token`;
  let rows: Record<string, unknown>[];
  try {
    rows = (await query(ctx.pool, sql, params)).rows;
  } catch (error) {
    throw mapPgError(error, 'getAttempts', false);
  }
  const all = rows.filter((r) => r['token'] !== null && r['token'] !== undefined).map(toAttempt);
  const page = all.slice(0, limit);
  return {
    attempts: page,
    truncated: Number(rows[0]?.['truncated'] ?? 0),
    nextCursor: all.length > page.length ? String(page.at(-1)!.token) : null,
  };
}

/** The redrive statement: `cur` is one row per outcome (`ord`, `want_id`, `hseq`, and the job's `seq`/`state`). */
function redriveStatement(ctx: AdminContext, scope: Scope, req: RedriveRequest): { sql: string; params: unknown[] } {
  const { params, arg } = paramsOf(scope.namespace, scope.queue);
  const clock = clockCte(params, ctx.clock);
  const jobs = ts(ctx.schema, 'jobs');
  const delayMs = arg(req.delayMs ?? 0, 'bigint');
  const go = '(SELECT go FROM g)';
  const columns = 'lk.seq, lk.state, lk.dead_letter_at, lk.singleton_key';
  let cur: string;
  if (req.ids !== undefined) {
    const ids = arg(req.ids, 'text[]');
    const hseq = arg(req.ids.map((id) => historySeq(id) ?? null), 'bigint[]');
    cur = `SELECT w.ord, w.want_id, w.hseq, l.*
      FROM unnest(${ids}, ${hseq}) WITH ORDINALITY AS w(want_id, hseq, ord)
      LEFT JOIN LATERAL (
        SELECT ${columns} FROM ${jobs} lk
        WHERE lk.namespace = $1 AND lk.queue = $2 AND lk.id = w.want_id AND NOT lk.superseded AND ${go}
        ORDER BY lk.seq DESC LIMIT 1 FOR UPDATE OF lk) l ON true`;
  } else {
    const f = req.filter!;
    const where = [`lk.namespace = $1`, `lk.queue = $2`, `lk.state = 'failed'`, `lk.dead_letter_at IS NOT NULL`, `NOT lk.superseded`, go];
    if (f.reason !== undefined) where.push(`lk.dead_letter_reason = ${arg(f.reason, 'text')}`);
    if (f.olderThanMs !== undefined) where.push(`${epochMs('lk.dead_letter_at')} <= ${NOW_MS} - ${arg(f.olderThanMs, 'bigint')}`);
    // a superseded dead letter can never move, so the filter passes it by and it never fills a page
    cur = `SELECT row_number() OVER (ORDER BY x.dead_letter_at, x.seq) AS ord, x.id AS want_id, NULL::bigint AS hseq,
        x.seq, x.state, x.dead_letter_at, x.singleton_key
      FROM (SELECT lk.id, ${columns} FROM ${jobs} lk WHERE ${where.join(' AND ')}
        ORDER BY lk.dead_letter_at, lk.seq LIMIT ${arg(req.limit, 'int')} FOR UPDATE OF lk SKIP LOCKED) x`;
  }
  const set = [
    `state = '${(req.delayMs ?? 0) > 0 ? 'delayed' : 'waiting'}'`,
    `run_at = ${later(delayMs)}`,
    'dead_letter_at = NULL, dead_letter_reason = NULL, retain_until = NULL, finished_at = NULL, first_run_at = NULL',
    'progress = NULL, progress_at = NULL, batch_progress = NULL, batch_progress_at = NULL',
    'last_error = j.error, redrive_count = j.redrive_count + 1',
    // two redriven jobs of one key: the first in request order takes it, as one after the other would
    `singleton_held = ${takeHold(ctx.schema, 'j')} AND NOT EXISTS (
        SELECT 1 FROM mv e WHERE e.singleton_key = j.singleton_key AND e.ord < mv.ord)`,
    `updated_at = ${T}, rev = j.rev + 1`,
  ];
  if (req.priority !== undefined) set.push(`priority = ${arg(req.priority, 'int')}`);
  if (req.resetAttempts !== false) set.push('attempt = 0, crash_count = 0');
  const channel = arg(channelName(ctx.schema, scope.namespace, scope.queue), 'text');
  // a record per redriven row
  const events = ctx.events
    ? `,
    ${eventCte(channel, 'upd', {
      queue: '$2::text', jobId: 'upd.id', op: `'redrive'`, from: `'failed'`, to: 'upd.state', rev: 'upd.rev', attempt: 'upd.attempt',
      at: NOW_MS, podId: arg(ctx.events.podId, 'text'),
    })}`
    : '';
  const sql = `WITH ${clock},
    q AS MATERIALIZED (SELECT obliterating FROM ${ts(ctx.schema, 'queues')} WHERE namespace = $1 AND queue = $2 FOR KEY SHARE),
    g AS MATERIALIZED (
      SELECT o.obliterating, o.in_range, NOT o.obliterating AND o.in_range AS go FROM (
        SELECT COALESCE((SELECT bool_or(obliterating) FROM q), false) AS obliterating,
          ${NOW_MS} + ${delayMs} <= ${MAX_MS} AS in_range) o),
    cur AS MATERIALIZED (${cur}),
    mv AS MATERIALIZED (
      SELECT DISTINCT ON (cur.seq) cur.seq, cur.ord, cur.singleton_key FROM cur WHERE cur.state = 'failed' ORDER BY cur.seq, cur.ord),
    upd AS (
      UPDATE ${jobs} j SET ${set.join(',\n        ')}
      FROM mv WHERE j.seq = mv.seq AND j.state = 'failed'
      RETURNING j.seq, j.id, j.state, j.rev, j.attempt),
    ${wakeCte(channel, `SELECT 1 FROM upd WHERE ${(req.delayMs ?? 0) === 0}`)}${events}
    SELECT g.obliterating, g.in_range, ${WOKE},${events ? ` ${EVENTED},` : ''} cur.ord, cur.want_id, cur.seq, cur.state, cur.dead_letter_at IS NOT NULL AS via_dead_letter,
      EXISTS (SELECT 1 FROM mv JOIN upd ON upd.seq = mv.seq WHERE mv.seq = cur.seq AND mv.ord = cur.ord) AS moved,
      cur.hseq IS NOT NULL AND EXISTS (
        SELECT 1 FROM ${jobs} h WHERE h.seq = cur.hseq AND h.namespace = $1 AND h.queue = $2 AND h.id = cur.want_id AND h.superseded) AS history
    FROM g LEFT JOIN cur ON true
    ORDER BY cur.ord`;
  return { sql, params };
}

/**
 * Moves failed jobs back to waiting (or delayed by `delayMs`), by ids in request order or by a dead-letter filter, oldest
 * dead letter first. Each job moves only while it is failed: the dead letter, `retain_until`, `finished_at`, the first
 * run and the progress are cleared, `last_error` takes its error and `redrive_count` goes up; `seq`, `token` and the
 * attempt rows stay. A history key `id#<seq>` is skipped `duplicate-id`: a newer job holds its id.
 */
export async function redrive(ctx: AdminContext, scope: Scope, req: RedriveRequest): Promise<RedriveOutcome[]> {
  checkRedrive(scope, req);
  const rows = await runKeyed(ctx, 'redrive', () => redriveStatement(ctx, scope, req));
  const head = rows[0] ?? {};
  if (head['obliterating'] === true) throw new QueueObliteratingError({ queue: scope.queue });
  if (head['in_range'] !== true) throw new StoreRequestError('delayMs puts runAt beyond the safe integer range', { operation: 'redrive' });
  const state = (req.delayMs ?? 0) > 0 ? 'delayed' : 'waiting';
  return rows
    .filter((r) => r['ord'] !== null && r['ord'] !== undefined)
    .map((r): RedriveOutcome => {
      const id = String(r['want_id']);
      if (r['moved'] === true) return { id, status: 'redriven', state, viaDeadLetter: r['via_dead_letter'] === true };
      if (r['seq'] !== null && r['seq'] !== undefined) return { id, status: 'skipped', reason: 'not-failed' };
      return { id, status: 'skipped', reason: r['history'] === true ? 'duplicate-id' : 'not-found' };
    });
}

/** One page of an obliterate, in one transaction on `client`; `notIdle` is set when it refused and wrote nothing. */
async function obliteratePage(
  ctx: AdminContext,
  client: pg.PoolClient,
  scope: Scope,
  req: ObliterateRequest,
): Promise<ObliterateResult & { notIdle?: number }> {
  const jobs = ts(ctx.schema, 'jobs');
  const queues = ts(ctx.schema, 'queues');
  const key = [scope.namespace, scope.queue];
  // `$1` namespace, `$2` queue, then `extra`; the test clock, when there is one, comes last
  const timed = async (sql: (t: string) => string, extra: unknown[] = []): Promise<pg.QueryResult> => {
    const params = [...key, ...extra];
    const clock = clockCte(params, ctx.clock);
    return client.query(`WITH ${clock} ${sql(T)}`, params);
  };
  await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
  // The queue row first, in a statement of its own: once it is locked, every later statement sees the jobs of each add,
  // claim or redrive that held it, and none can start.
  await timed((t) => `INSERT INTO ${queues} (namespace, queue, updated_at) SELECT $1, $2, ${t} ON CONFLICT DO NOTHING`);
  const locked = await client.query(`SELECT obliterating FROM ${queues} WHERE namespace = $1 AND queue = $2 FOR UPDATE`, key);
  if (locked.rows[0]?.['obliterating'] !== true) {
    if (req.force !== true) {
      const active = await client.query(
        `SELECT count(*)::int AS n FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND state = 'active' AND NOT superseded`,
        key,
      );
      const n = Number(active.rows[0]?.['n'] ?? 0);
      if (n > 0) {
        await client.query('ROLLBACK');
        return { removed: 0, done: false, notIdle: n };
      }
    }
    await timed((t) => `UPDATE ${queues} SET obliterating = true, rev = rev + 1, updated_at = ${t} WHERE namespace = $1 AND queue = $2`);
  }
  // A deleted job leaves a tombstone of its last finishing write, as remove does; FOR UPDATE waits for a write in flight.
  const page = await timed(
    (t) => `, pick AS MATERIALIZED (
        SELECT seq FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND NOT superseded LIMIT $4::int FOR UPDATE),
      del AS (
        DELETE FROM ${jobs} j USING pick WHERE j.seq = pick.seq
        RETURNING j.namespace, j.queue, j.id AS old_id, j.seq, j.final_token, j.final_kind, j.final_state, j.final_run_at, j.finished_at),
      fin AS (${finalsInsert(ctx.schema, 'del', t, '$3')})
      SELECT count(*)::int AS n FROM del`,
    [ctx.finalsTtlMs, req.limit],
  );
  let removed = Number(page.rows[0]?.['n'] ?? 0);
  const more = async (superseded: boolean): Promise<boolean> =>
    (await client.query(
      `SELECT EXISTS (SELECT 1 FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND ${superseded ? '' : 'NOT '}superseded) AS more`,
      key,
    )).rows[0]?.['more'] === true;
  let done = false;
  if (!(await more(false))) {
    // the superseded records go once no live job is left; their tombstones were written when they were superseded
    const old = await client.query(
      `DELETE FROM ${jobs} WHERE seq IN (
        SELECT seq FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND superseded LIMIT $3::int FOR UPDATE)`,
      [...key, req.limit],
    );
    removed += old.rowCount ?? 0;
    if (!(await more(true))) {
      await client.query(`DELETE FROM ${ts(ctx.schema, 'schedules')} WHERE namespace = $1 AND queue = $2`, key);
      await client.query(`DELETE FROM ${queues} WHERE namespace = $1 AND queue = $2`, key);
      done = true;
    }
  }
  await client.query('COMMIT');
  return { removed, done };
}

/**
 * Deletes the queue, `limit` jobs per call, each call one transaction. The first call refuses while jobs are active
 * (unless `force`) and sets the marker; the call that deletes the last job also deletes the superseded records, the
 * schedules and the `queues` row (pause flag, settings, marker). The sequences are never touched, so a re-added id
 * gets a larger `seq` and token than any stale worker holds.
 */
export async function obliterate(ctx: AdminContext, scope: Scope, req: ObliterateRequest): Promise<ObliterateResult> {
  checkObliterate(scope, req);
  let result: ObliterateResult & { notIdle?: number };
  try {
    result = await retryConflict(async () => {
      const client = await ctx.pool.connect();
      let broken = false;
      try {
        return await obliteratePage(ctx, client, scope, req);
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
    throw mapPgError(error, 'obliterate', true);
  }
  if (result.notIdle !== undefined) throw new QueueNotIdleError({ queue: scope.queue, active: result.notIdle });
  return { removed: result.removed, done: result.done };
}
