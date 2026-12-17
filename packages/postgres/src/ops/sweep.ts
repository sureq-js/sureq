import { setTimeout as sleep } from 'node:timers/promises';
import { QueueObliteratingError, StoreRequestError } from '@sureq/core';
import type { Scope, SweepRequest, SweepResult, SweptJob } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { EVENTED, eventCte } from '../events.js';
import { WOKE, wakeCte } from '../notify.js';
import { channelName } from '../sql/ident.js';
import { NOW_MS, T, clockCte } from '../sql/clock.js';
import { query } from '../sql/query.js';
import { fromMs, ts } from './add-sql.js';
import { paramsOf } from './admin.js';
import { capCte, closeAttemptCte, droppedCount, historyMax, trimCte } from './attempts.js';
import { CLEAR_LEASE, MAX_MS, runKeyed, takeHold } from './fenced.js';
import type { FencedContext, Row } from './fenced.js';
import { encodePayload } from './rows.js';
import { checkSweep } from './validate.js';

// The sweeper's write: the active jobs of the scope whose lease has run out, oldest expiry first, in one statement per
// pass. The rows are taken with FOR UPDATE SKIP LOCKED over jobs_sweep: a row another write holds (a renew in flight, a
// finishing write, another sweeper) is skipped, and a skipped row whose lease a renew extended is never undone. Skipped
// rows are tried again, the last time after waiting for their locks (see SKIPPED_RETRY_MS). Each row is re-checked
// once locked, so a renew that committed first leaves its job out.
//   held lease (the handler never started): given back as a refunded release, no crash counted;
//   otherwise crash_count + 1, then failed with poisonError at maxCrashes (it wins when both apply), failed with
//   failError when the attempts are used up, else back to waiting.
// A failed job is a dead letter unless `deadLetter: false`, then `retention` applies; a requeued job re-takes its
// singleton key when no one holds it. The sweep is not the job's own finishing write, so it clears the last one and a
// discarded job leaves no tombstone.

/** Expired finals rows deleted by one statement. */
const FINALS_BATCH = 1000;
/** The most finals batches one sweep call deletes; the next call deletes more. */
const FINALS_MAX_BATCHES = 10;

/**
 * Pauses before another pass over expired rows that were skipped because a write held them. Every write of the store
 * holds a job's row only for one statement or one short transaction, so a fenced write that judged the lease expired
 * (and changed nothing) usually lets go of it within these few milliseconds. Rows still held after them get one last
 * pass that waits for their locks, up to `HELD_ROW_WAIT_MS` in all: on a loaded server a write can hold a row longer,
 * and skipping it then would leave the job to neither the write nor this sweep. When a row is held past that wait, as
 * by an open transaction of the application's, the rows that came free are still swept and that one is left for the
 * next sweep.
 */
export const SKIPPED_RETRY_MS = [2, 5, 10, 20, 40];

/** The most the last pass waits for held rows, in all. */
export const HELD_ROW_WAIT_MS = 1000;

/** Expires leases that ran out, then reports each job it acted on in expiry order. */
export async function sweep(ctx: FencedContext & { maxClaimLimit: number }, scope: Scope, req: SweepRequest): Promise<SweepResult> {
  checkSweep(scope, req, ctx.maxClaimLimit);
  await dropExpiredFinals(ctx, scope.namespace);
  const swept: SweptJob[] = [];
  let now = 0;
  let wait = false;
  for (let pass = 0; ; pass++) {
    const limit = req.limit - swept.length;
    let rows: Row[];
    try {
      const build = (): { sql: string; params: unknown[] } => sweepStatement(ctx, scope, { ...req, limit });
      // a waiting pass that fails (a row held past the wait, a lost key race) rolls back whole; the rows that came
      // free meanwhile are still swept by one more plain pass, which keeps the key-race retries
      rows = wait
        ? ((await waitingPass(ctx, scope, { ...req, limit })) ?? (await runKeyed(ctx, 'sweep', build)))
        : await runKeyed(ctx, 'sweep', build);
    } catch (error) {
      // a later pass is only a retry: the jobs earlier passes swept are committed, so they are reported, not lost
      if (pass === 0) throw error;
      break;
    }
    const head = rows[0] ?? {};
    if (head['obliterating'] === true) throw new QueueObliteratingError({ queue: scope.queue });
    if (head['keep_ok'] !== true) bad('deadLetter.keepMs puts retainUntil');
    if (head['retain_ok'] !== true) bad('retention.retainMs puts retainUntil');
    now = Number(head['now']);
    const taken = rows.filter((r) => r['id'] !== null && r['id'] !== undefined).map(toSwept);
    swept.push(...taken);
    if (head['skipped'] !== true || swept.length >= req.limit || wait) break;
    const delay = SKIPPED_RETRY_MS[pass];
    if (delay === undefined) wait = true;
    else await sleep(delay);
  }
  return { swept, now };
}

/**
 * Locks the expired rows, waiting for held ones up to `HELD_ROW_WAIT_MS` in all (or a shorter statement_timeout the
 * pool set), then runs the sweep statement in the same transaction. It reads its clock and snapshot once the rows are
 * held, so a wait on a lock counts, as for every write. Returns null when the pass failed and was rolled back (a row
 * held past the wait, say); throws when it failed at its commit, which may have landed.
 */
async function waitingPass(ctx: FencedContext, scope: Scope, req: SweepRequest): Promise<Row[] | null> {
  const client = await ctx.pool.connect();
  let broken = false;
  let committing = false;
  try {
    // read committed whatever the session's default: the sweep statement must see the rows as they are once locked
    await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
    const limitWait = `SELECT current_setting('statement_timeout') AS before, set_config('statement_timeout',
        CASE WHEN current_setting('statement_timeout')::interval > interval '0'
          AND current_setting('statement_timeout')::interval < interval '${HELD_ROW_WAIT_MS} ms'
        THEN current_setting('statement_timeout') ELSE '${HELD_ROW_WAIT_MS}ms' END, true)`;
    const before = (await client.query<{ before: string }>(limitWait)).rows[0]!.before;
    const lock = lockStatement(ctx, scope, req);
    await client.query(lock.sql, lock.params);
    await client.query(`SELECT set_config('statement_timeout', $1, true)`, [before]);
    // the rows this transaction holds are not skipped by its own SKIP LOCKED
    const { sql, params } = sweepStatement(ctx, scope, req);
    const { rows } = await client.query<Row>(sql, params);
    committing = true;
    await client.query('COMMIT');
    return rows;
  } catch (error) {
    // a rollback that fails means the connection is gone: it is not given back to the pool
    await client.query('ROLLBACK').catch(() => {
      broken = true;
    });
    // a commit whose reply was lost may have swept rows: no other pass may run as if it had not
    if (committing) throw mapPgError(error, 'sweep', true);
    return null;
  } finally {
    client.release(broken);
  }
}

function bad(what: string): never {
  throw new StoreRequestError(`${what} beyond the safe integer range`, { operation: 'sweep' });
}

function toSwept(r: Row): SweptJob {
  return {
    id: String(r['id']),
    token: Number(r['token']),
    previousOwner: String(r['lease_owner']),
    action: r['failed'] === true ? 'failed' : 'requeued',
    attempt: Number(r['new_attempt']),
    crashCount: Number(r['new_crash_count']),
  };
}

/** The jobs of the scope whose lease ran out by the statement clock, as row `j`. */
function expiredSql(req: SweepRequest, arg: (v: unknown, type?: string) => string): string {
  const format = req.maxFormat === undefined ? '' : `AND j.format_version <= ${arg(req.maxFormat, 'bigint')}`;
  return `j.namespace = $1 AND j.queue = $2 AND j.state = 'active' AND j.lease_expires_at <= ${T} AND NOT j.superseded ${format}`;
}

/** Locks the expired rows the sweep statement would take, in its order, waiting for each one another write holds. */
function lockStatement(ctx: FencedContext, scope: Scope, req: SweepRequest): { sql: string; params: unknown[] } {
  const { params, arg } = paramsOf(scope.namespace, scope.queue);
  const sql = `WITH ${clockCte(params, ctx.clock)}
    SELECT j.seq FROM ${ts(ctx.schema, 'jobs')} j WHERE ${expiredSql(req, arg)}
    ORDER BY j.lease_expires_at, j.token LIMIT ${arg(req.limit, 'int')} FOR UPDATE OF j`;
  return { sql, params };
}

function sweepStatement(ctx: FencedContext, scope: Scope, req: SweepRequest): { sql: string; params: unknown[] } {
  const { params, arg } = paramsOf(scope.namespace, scope.queue);
  const { schema } = ctx;
  const jobs = ts(schema, 'jobs');
  const dead = req.deadLetter;
  const keepMs = dead ? dead.keepMs : undefined;
  const retainMs = req.retention?.retainMs;
  const range = (ms: number | undefined): string => (ms === undefined ? 'true' : `${NOW_MS} + ${arg(ms, 'bigint')} <= ${MAX_MS}`);
  const keepOk = range(keepMs);
  const retainOk = range(retainMs);
  const maxCrashes = arg(req.maxCrashes, 'int');
  // only a plain failure takes `retention`; a dead letter keeps its own life
  const discard = dead === false && req.retention?.discard === true;
  const at = (ms: number | undefined): string => (ms === undefined ? 'NULL' : fromMs(`(${NOW_MS} + ${arg(ms, 'bigint')})`));
  const retain = dead === false ? at(retainMs) : at(keepMs);
  const reason = dead === undefined ? `'legacy'` : `CASE WHEN d.poison THEN 'crashLimit' ELSE 'exhausted' END`;
  const recording = req.history !== false;
  const truncated = recording ? `j.attempts_truncated + ${droppedCount('dropped', 'j.seq')}` : 'j.attempts_truncated';
  // two requeued jobs of one key: the first in expiry order takes it, as one after the other would
  const firstOfKey = `NOT EXISTS (SELECT 1 FROM d e WHERE e.singleton_key = d.singleton_key AND NOT e.failed
        AND (e.lease_expires_at, e.token) < (d.lease_expires_at, d.token))`;
  const attemptCtes = recording
    ? `,
    shutting AS (SELECT d.* FROM d JOIN upd ON upd.seq = d.seq),
    ${closeAttemptCte('closed', {
      schema,
      source: 'shutting',
      scope: ['$1', '$2'],
      t: T,
      end: { outcome: `CASE WHEN s.lease_held THEN 'released' ELSE 'crashed' END`, endedBy: `'sweeper'`, error: 'NULL::bytea', reason: 'NULL::text' },
      pausedMs: arg((req.history ? req.history.pausedMs : undefined) ?? null, 'bigint'),
      dropped: 'dropped',
    })},
    ${trimCte('trimmed', schema, 'dropped')}`
    : '';
  const cap = recording
    ? `${capCte('dropped', { schema, jobs: 'd', max: arg(historyMax(req.history), 'bigint'), mode: 'close', when: `NOT (j.failed AND ${discard})` })},`
    : '';
  const both = [
    CLEAR_LEASE,
    'final_token = NULL, final_kind = NULL, final_state = NULL, final_run_at = NULL',
    `updated_at = ${T}, rev = j.rev + 1, attempts_truncated = ${truncated}`,
  ];
  // a failed job's lease was not held (a held lease is always given back), so its attempt and first run stay
  const failSet = [
    `state = 'failed'`,
    'crash_count = j.crash_count + 1',
    `finished_at = ${T}`,
    `error = CASE WHEN d.poison THEN ${arg(encodePayload(req.poisonError), 'bytea')} ELSE ${arg(encodePayload(req.failError), 'bytea')} END`,
    `retain_until = ${retain}`,
    'singleton_held = false',
    ...both,
  ];
  if (dead !== false) failSet.push(`dead_letter_at = ${T}`, `dead_letter_reason = ${reason}`);
  const requeueSet = [
    `state = 'waiting'`,
    'attempt = CASE WHEN d.lease_held THEN j.attempt - 1 ELSE j.attempt END',
    'crash_count = CASE WHEN d.lease_held THEN j.crash_count ELSE j.crash_count + 1 END',
    // a held job never ran: back at attempt 0 it has not run at all, as a refunded release says
    'first_run_at = CASE WHEN d.lease_held AND j.attempt = 1 THEN NULL ELSE j.first_run_at END',
    `run_at = ${T}`,
    // a job this sweep fails gives its key up, so a requeued job of that key may take it; `failing` and `del` run
    // to their end before `requeued` writes a row, so the key's index entry is free by then
    `singleton_held = ${takeHold(schema, 'j', 'o.seq IN (SELECT f.seq FROM d f WHERE f.failed)')} AND ${firstOfKey}`,
    ...both,
  ];
  const channel = arg(channelName(ctx.schema, scope.namespace, scope.queue), 'text');
  // a record per swept row, a deleted one included, naming the lease owner it was taken from
  const events = ctx.events
    ? `,
    ${eventCte(channel, '(SELECT * FROM failing UNION ALL SELECT * FROM del UNION ALL SELECT * FROM requeued) m', {
      queue: '$2::text', jobId: 'm.ev_id', op: `'sweep'`, from: `'active'`, to: 'm.ev_state', rev: 'm.ev_rev', attempt: 'm.ev_attempt',
      at: NOW_MS, podId: arg(ctx.events.podId, 'text'), workerId: 'm.ev_owner',
      reason: `CASE WHEN m.ev_state = 'failed' AND m.ev_dead THEN 'dead-letter' END`,
    })}`
    : '';
  const expired = expiredSql(req, arg);
  const sql = `WITH ${clockCte(params, ctx.clock)},
    q AS MATERIALIZED (
      SELECT COALESCE(bool_or(obliterating), false) AS obliterating FROM ${ts(schema, 'queues')} WHERE namespace = $1 AND queue = $2),
    g AS MATERIALIZED (SELECT q.obliterating, ${keepOk} AS keep_ok, ${retainOk} AS retain_ok FROM q),
    due AS MATERIALIZED (
      SELECT j.seq, j.id, j.token, j.lease_owner, j.lease_expires_at, j.lease_held, j.attempt, j.max_attempts, j.crash_count,
        j.redrive_count, j.format_version, j.worker_id, j.started_at, j.run_at, j.singleton_key
      FROM ${jobs} j
      WHERE ${expired} AND (SELECT NOT obliterating AND keep_ok AND retain_ok FROM g)
      ORDER BY j.lease_expires_at, j.token
      LIMIT ${arg(req.limit, 'int')}
      FOR UPDATE OF j SKIP LOCKED),
    d AS MATERIALIZED (
      SELECT due.*, NOT due.lease_held AND due.crash_count + 1 >= ${maxCrashes} AS poison,
        NOT due.lease_held AND (due.crash_count + 1 >= ${maxCrashes} OR due.attempt >= due.max_attempts) AS failed
      FROM due),
    ${cap}
    failing AS (
      UPDATE ${jobs} j SET ${failSet.join(',\n        ')}
      FROM d WHERE j.seq = d.seq AND j.token = d.token AND d.failed AND NOT ${discard}
      RETURNING j.seq, j.id AS ev_id, j.state AS ev_state, j.rev AS ev_rev, j.attempt AS ev_attempt, d.lease_owner AS ev_owner, j.dead_letter_at IS NOT NULL AS ev_dead),
    del AS (
      DELETE FROM ${jobs} j USING d WHERE j.seq = d.seq AND d.failed AND ${discard}
      RETURNING j.seq, j.id AS ev_id, 'failed'::text AS ev_state, j.rev + 1 AS ev_rev, j.attempt AS ev_attempt, d.lease_owner AS ev_owner,
        false AS ev_dead),
    requeued AS (
      UPDATE ${jobs} j SET ${requeueSet.join(',\n        ')}
      FROM d WHERE j.seq = d.seq AND j.token = d.token AND NOT d.failed
        -- always true, but it makes failing and del run to their end first, freeing the keys they give up: do not remove
        AND (SELECT count(*) FROM failing) + (SELECT count(*) FROM del) >= 0
      RETURNING j.seq, j.id AS ev_id, j.state AS ev_state, j.rev AS ev_rev, j.attempt AS ev_attempt, d.lease_owner AS ev_owner, j.dead_letter_at IS NOT NULL AS ev_dead),
    upd AS (SELECT seq FROM failing UNION ALL SELECT seq FROM requeued)${attemptCtes},
    ${wakeCte(channel, 'SELECT 1 FROM requeued')}${events}
    SELECT g.obliterating, g.keep_ok, g.retain_ok, ${NOW_MS} AS now, ${WOKE},${events ? ` ${EVENTED},` : ''}
      EXISTS (SELECT 1 FROM ${jobs} j WHERE ${expired} AND j.seq NOT IN (SELECT seq FROM due)) AS skipped, x.id, x.token, x.lease_owner, x.failed,
      CASE WHEN x.lease_held THEN x.attempt - 1 ELSE x.attempt END AS new_attempt,
      CASE WHEN x.lease_held THEN x.crash_count ELSE x.crash_count + 1 END AS new_crash_count
    FROM g LEFT JOIN (
      SELECT d.* FROM d WHERE d.seq IN (SELECT seq FROM upd UNION ALL SELECT seq FROM del)
    ) x ON true
    ORDER BY x.lease_expires_at, x.token`;
  return { sql, params };
}

/**
 * Deletes the namespace's finals tombstones that have expired, by store time, a bounded batch per statement. The rows
 * are taken with SKIP LOCKED, so two sweepers of the namespace split them instead of waiting on each other.
 */
async function dropExpiredFinals(ctx: FencedContext, namespace: string): Promise<void> {
  const finals = ts(ctx.schema, 'finals');
  for (let batch = 0; batch < FINALS_MAX_BATCHES; batch++) {
    const params: unknown[] = [namespace];
    const sql = `WITH ${clockCte(params, ctx.clock)}
      DELETE FROM ${finals} WHERE ctid IN (
        SELECT ctid FROM ${finals} WHERE namespace = $1 AND expires_at <= ${T} LIMIT ${FINALS_BATCH} FOR UPDATE SKIP LOCKED)`;
    let deleted: number;
    try {
      deleted = (await query(ctx.pool, sql, params)).rowCount ?? 0;
    } catch (error) {
      throw mapPgError(error, 'sweep', true);
    }
    if (deleted < FINALS_BATCH) return;
  }
}
