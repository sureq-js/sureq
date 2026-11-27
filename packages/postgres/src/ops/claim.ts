import { setTimeout as sleep } from 'node:timers/promises';
import { QueueObliteratingError, StoreRequestError } from '@sureq/core';
import type { ClaimRequest, ClaimResult, Scope } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { EVENTED, eventCte } from '../events.js';
import { WOKE, wakeCte } from '../notify.js';
import { channelName } from '../sql/ident.js';
import { query } from '../sql/query.js';
import { clockCte, epochMs } from '../sql/clock.js';
import { regclass, ts } from './add-sql.js';
import { capCte, droppedCount, historyMax, openAttemptCte, trimCte } from './attempts.js';
import type { ReadContext } from './read.js';
import { JOB_COLUMNS, toJobRecord } from './rows.js';
import { checkClaim, checkPaused, checkScope } from './validate.js';

// Claim, and the pause flag it reads. A claim is one statement in autocommit: it reads the pause flag and the
// obliterate marker with the `queues` row locked FOR KEY SHARE (so it waits for an obliterate that holds the row and
// then reads the marker that obliterate committed; see queue.ts), looks for an earlier claim with the same
// `(workerId, claimId)`, locks the best claimable rows with
// `FOR UPDATE SKIP LOCKED`, and moves them to active with their tokens, leases and attempt rows, all at one statement
// clock. Due `delayed` rows are claimable as they are: nothing promotes them first.

/** What claim needs from the store. */
export interface ClaimContext extends ReadContext {
  maxClaimLimit: number;
}

const T = '(SELECT t FROM c)';
/** Pauses before another look when every claimable row was locked (see `claim`). */
const SKIPPED_RETRY_MS = [2, 5, 10, 20, 40];
const NOW_MS = epochMs(T);

/** The one claim statement and its parameters. */
function claimStatement(ctx: ClaimContext, scope: Scope, req: ClaimRequest): { sql: string; params: unknown[] } {
  const params: unknown[] = [scope.namespace, scope.queue];
  const arg = (v: unknown, type: string): string => {
    params.push(v);
    return `$${params.length}::${type}`;
  };
  const clock = clockCte(params, ctx.clock);
  const jobs = ts(ctx.schema, 'jobs');
  const worker = arg(req.workerId, 'text');
  const claimId = arg(req.claimId, 'text');
  const byName = Object.entries(req.leaseMsByName ?? {});
  const longest = Math.max(req.leaseMs, ...byName.map(([, ms]) => ms));
  const leaseMs = arg(req.leaseMs, 'bigint');
  const lease =
    byName.length === 0
      ? leaseMs
      : `COALESCE((SELECT x.ms FROM unnest(${arg(byName.map(([n]) => n), 'text[]')}, ${arg(byName.map(([, ms]) => ms), 'bigint[]')})
          AS x(n, ms) WHERE x.n = j.name), ${leaseMs})`;

  // What makes a row claimable besides its state: the scope, the names and the format.
  const where = ['namespace = $1', 'queue = $2', 'NOT superseded'];
  if (req.names !== undefined) {
    const named = [`name = ANY(${arg(req.names.filter((n) => n !== null), 'text[]')})`];
    if (req.names.includes(null)) named.push('name IS NULL');
    where.push(`(${named.join(' OR ')})`);
  }
  if (req.maxFormat !== undefined) where.push(`format_version <= ${arg(req.maxFormat, 'bigint')}`);
  const claimable = where.join(' AND ');
  const go = '(SELECT NOT paused AND NOT obliterating AND NOT too_far AND NOT recovered FROM g)';
  const dir = req.order === 'lifo' ? 'DESC' : 'ASC';
  const rank = `priority DESC, seq ${dir}`;
  // Each source is read in its own order and locked as it is read; the merge keeps that order. Waiting rows come
  // straight from jobs_claim_fifo or jobs_claim_lifo; due delayed rows from jobs_delayed, sorted by rank.
  const limit = arg(req.limit, 'bigint');
  const source = (state: string): string =>
    `SELECT seq, priority FROM ${jobs} WHERE ${claimable} AND ${state} AND ${go} ORDER BY ${rank} LIMIT ${limit} FOR UPDATE SKIP LOCKED`;

  const history = req.history;
  const recording = history !== false;
  const attemptCtes = recording
    ? `${capCte('dropped', { schema: ctx.schema, jobs: 'cj', max: arg(historyMax(history), 'bigint'), mode: 'open' })},`
    : '';
  const truncated = recording ? `j.attempts_truncated + ${droppedCount('dropped', 'j.seq')}` : 'j.attempts_truncated';
  const writes = recording
    ? `,
    ${openAttemptCte('att', {
      schema: ctx.schema,
      source: 'upd',
      scope: ['$1', '$2'],
      t: T,
      workerId: worker,
      host: arg(history?.host ?? null, 'text'),
    })},
    ${trimCte('trimmed', ctx.schema, 'dropped')}`
    : '';
  const hold = req.hold === true;
  // a record per claimed row; a due delayed job is reported from waiting, as a reader sees it
  const events = ctx.events
    ? `,
    ${eventCte(arg(channelName(ctx.schema, scope.namespace, scope.queue), 'text'), 'upd', {
      queue: '$2::text', jobId: 'upd.id', op: `'claim'`, from: `'waiting'`, to: 'upd.state', rev: 'upd.rev', attempt: 'upd.attempt',
      at: NOW_MS, podId: arg(ctx.events.podId, 'text'), workerId: worker,
    })}`
    : '';

  const sql = `WITH ${clock},
    qr AS MATERIALIZED (
      SELECT paused, obliterating FROM ${ts(ctx.schema, 'queues')} WHERE namespace = $1 AND queue = $2 FOR KEY SHARE),
    q AS MATERIALIZED (
      SELECT COALESCE(bool_or(paused), false) AS paused, COALESCE(bool_or(obliterating), false) AS obliterating FROM qr),
    rec AS MATERIALIZED (
      SELECT ${JOB_COLUMNS}, row_number() OVER (ORDER BY token) AS claim_ord
      FROM ${jobs}
      WHERE namespace = $1 AND queue = $2 AND state = 'active' AND NOT superseded AND lease_owner = ${worker}
        AND lease_claim_id = ${claimId} AND lease_expires_at > ${T}),
    g AS MATERIALIZED (
      SELECT q.paused, q.obliterating, ${NOW_MS} + ${arg(longest, 'bigint')} > ${Number.MAX_SAFE_INTEGER} AS too_far,
        EXISTS (SELECT 1 FROM rec) AS recovered
      FROM q),
    pick AS MATERIALIZED (
      SELECT p.seq AS pick_seq, row_number() OVER (ORDER BY p.priority DESC, p.seq ${dir}) AS pick_ord
      FROM (
        SELECT u.seq, u.priority FROM (
          SELECT w.seq, w.priority FROM (${source(`state = 'waiting'`)}) w
          UNION ALL
          SELECT d.seq, d.priority FROM (${source(`state = 'delayed' AND run_at <= ${T}`)}) d
        ) u
        ORDER BY u.priority DESC, u.seq ${dir} LIMIT ${limit}) p),
    tok AS MATERIALIZED (
      SELECT array_agg(v ORDER BY v) AS toks FROM (SELECT nextval(${regclass(ctx.schema, 'token_seq')}) AS v FROM pick) z),
    pj AS MATERIALIZED (SELECT pick_seq AS pj_seq, pick_ord AS pj_ord, (SELECT toks FROM tok)[pick_ord] AS pj_token FROM pick),
    cj AS MATERIALIZED (SELECT pj_seq AS seq, pj_token AS token FROM pj),
    ${attemptCtes}
    upd AS (
      UPDATE ${jobs} j SET state = 'active', attempt = j.attempt + 1, token = pj.pj_token, lease_owner = ${worker},
        lease_expires_at = ${T} + (${lease}) * interval '1 millisecond', lease_claim_id = ${claimId}, lease_held = ${hold},
        worker_id = ${worker}, started_at = ${T}, first_run_at = ${hold ? 'j.first_run_at' : `COALESCE(j.first_run_at, ${T})`},
        final_token = NULL, final_kind = NULL, final_state = NULL, final_run_at = NULL, progress = NULL, progress_at = NULL,
        batch_progress = NULL, batch_progress_at = NULL, singleton_held = false, updated_at = ${T}, rev = j.rev + 1,
        attempts_truncated = ${truncated}
      FROM pj WHERE j.seq = pj.pj_seq AND j.state IN ('waiting', 'delayed') AND j.lease_owner IS NULL
      RETURNING ${JOB_COLUMNS}, pj.pj_ord AS claim_ord)${writes}${events},
    held AS MATERIALIZED (
      SELECT (SELECT paused AND NOT obliterating AND NOT too_far AND NOT recovered FROM g)
        AND (EXISTS (SELECT 1 FROM ${jobs} WHERE ${claimable} AND state = 'waiting')
          OR EXISTS (SELECT 1 FROM ${jobs} WHERE ${claimable} AND state = 'delayed' AND run_at <= ${T})) AS blocked)
    SELECT ${epochMs('c.t')} AS claim_now, g.paused AS claim_paused, g.obliterating AS claim_obliterating,
      g.too_far AS claim_too_far, g.recovered AS claim_recovered, (SELECT blocked FROM held) AS claim_blocked,
      NOT EXISTS (SELECT 1 FROM pick) AND ${go} AND (
        EXISTS (SELECT 1 FROM ${jobs} WHERE ${claimable} AND state = 'waiting')
        OR EXISTS (SELECT 1 FROM ${jobs} WHERE ${claimable} AND state = 'delayed' AND run_at <= ${T})) AS claim_skipped,
      (SELECT ${epochMs('min(run_at)')} FROM ${jobs} WHERE namespace = $1 AND queue = $2 AND state = 'delayed'
        AND run_at > ${T}) AS claim_next_run_at,${events ? ` ${EVENTED},` : ''}
      r.*
    FROM c CROSS JOIN g LEFT JOIN (SELECT * FROM upd UNION ALL SELECT * FROM rec) r ON true
    ORDER BY r.claim_ord`;
  return { sql, params };
}

/**
 * Claims up to `limit` jobs: effective `waiting` (a due `delayed` job included), in `names`, not newer than
 * `maxFormat`, by priority then `seq` (`order`). Each gets a new token from `token_seq`, a lease of `leaseMs` (or its
 * name's `leaseMsByName`), `attempt + 1` and a running attempt row (unless `history: false`). A repeat of a claim
 * (same `workerId` and `claimId`) returns that claim's live jobs with `recovered: true` and claims nothing. A paused
 * queue claims nothing; `blocked` says so when it holds back a job this claim could take.
 */
export async function claim(ctx: ClaimContext, scope: Scope, req: ClaimRequest): Promise<ClaimResult> {
  checkClaim(scope, req, ctx.maxClaimLimit);
  const { sql, params } = claimStatement(ctx, scope, req);
  let rows: Record<string, unknown>[];
  for (let pass = 0; ; pass++) {
    try {
      rows = (await query(ctx.pool, sql, params)).rows;
    } catch (error) {
      throw mapPgError(error, 'claim', true);
    }
    // Every claimable row was locked by another write (a replace, say, or another claim). Each holds a row for one
    // statement or one short transaction, so a look a moment later finds the row again, or finds it taken. Only a claim
    // that took nothing looks again: it has no jobs under its claimId, so the repeat is not a recovery.
    const delay = SKIPPED_RETRY_MS[pass];
    if (rows[0]?.['claim_skipped'] !== true || delay === undefined) break;
    await sleep(delay);
  }
  const head = rows[0] ?? {};
  if (head['claim_obliterating'] === true) throw new QueueObliteratingError({ queue: scope.queue });
  if (head['claim_too_far'] === true) {
    throw new StoreRequestError('leaseMs puts expiresAt beyond the safe integer range', { operation: 'claim' });
  }
  const now = Number(head['claim_now']);
  const next = head['claim_next_run_at'];
  const nextRunAt = next === null || next === undefined ? null : Number(next);
  const jobs = rows.filter((r) => r['seq'] !== null && r['seq'] !== undefined).map((r) => toJobRecord(r, 'claim'));
  if (head['claim_recovered'] === true) return { jobs, now, nextRunAt, paused: false, recovered: true };
  if (head['claim_blocked'] === true) return { jobs: [], now, nextRunAt, paused: true, blocked: { reason: 'paused' } };
  return { jobs, now, nextRunAt, paused: false };
}

/** Sets the queue's pause flag, adding its `queues` row when missing; `changed` is false when it already had that value. */
export async function setPaused(ctx: ReadContext, scope: Scope, paused: boolean): Promise<{ changed: boolean }> {
  checkPaused(scope, paused);
  const params: unknown[] = [scope.namespace, scope.queue, paused, channelName(ctx.schema, scope.namespace, scope.queue)];
  const clock = clockCte(params, ctx.clock);
  // a record only when the flag really changed (a new row not paused changes nothing), with the queue row's rev
  const events = ctx.events
    ? `,
    ${eventCte('$4::text', '(SELECT * FROM up WHERE NOT up.inserted OR $3::boolean) up', {
      queue: '$2::text', op: `'setPaused'`, reason: `CASE WHEN $3::boolean THEN 'paused' ELSE 'resumed' END`, rev: 'up.rev',
      at: NOW_MS, podId: `$${params.push(ctx.events.podId)}::text`,
    })}`
    : '';
  const sql = `WITH ${clock},
    up AS (
      INSERT INTO ${ts(ctx.schema, 'queues')} AS k (namespace, queue, paused, updated_at)
      VALUES ($1, $2, $3::boolean, ${T})
      ON CONFLICT (namespace, queue) DO UPDATE SET paused = EXCLUDED.paused, rev = k.rev + 1, updated_at = EXCLUDED.updated_at
      WHERE k.paused IS DISTINCT FROM EXCLUDED.paused
      RETURNING k.xmax = 0 AS inserted, k.rev),
    -- a resume makes the queue's waiting jobs claimable again
    ${wakeCte('$4::text', 'SELECT 1 FROM up WHERE NOT up.inserted AND NOT $3::boolean')}${events}
    SELECT COALESCE((SELECT NOT inserted OR $3::boolean FROM up), false) AS changed, ${WOKE}${events ? `, ${EVENTED}` : ''}`;
  try {
    return { changed: (await query(ctx.pool, sql, params)).rows[0]?.['changed'] === true };
  } catch (error) {
    throw mapPgError(error, 'setPaused', true);
  }
}

/** The queue's pause flag; a queue without a `queues` row is not paused. */
export async function isPaused(ctx: ReadContext, scope: Scope): Promise<boolean> {
  checkScope('isPaused', scope);
  const sql = `SELECT COALESCE((SELECT paused FROM ${ts(ctx.schema, 'queues')} WHERE namespace = $1 AND queue = $2), false) AS paused`;
  try {
    return (await query(ctx.pool, sql, [scope.namespace, scope.queue])).rows[0]?.['paused'] === true;
  } catch (error) {
    throw mapPgError(error, 'isPaused', false);
  }
}
