import { StoreRequestError } from '@sureq/core';
import type { CancelRequest, CancelResult, JobState, RemoveResult, Scope, UpdateRequest, UpdateResult } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { EVENTED, eventCte } from '../events.js';
import { channelName } from '../sql/ident.js';
import { query } from '../sql/query.js';
import { clockCte, epochMs } from '../sql/clock.js';
import { finalsInsert, fromMs, ts } from './add-sql.js';
import { capCte, closeAttemptCte, closeOpenAttemptCte, droppedCount, historyMax, trimCte } from './attempts.js';
import type { ReadContext } from './read.js';
import { encodePayload, jobColumnsAt, toJobRecord } from './rows.js';
import { checkCancel, checkIdRequest, checkUpdate } from './validate.js';

// The job writes of an operator: cancel, remove and update. Each is one statement in autocommit: it locks the job's
// row, judges it at the statement clock and writes, so a concurrent claim or finishing write either comes first or
// sees the result.

/** What the job writes need from the store. */
export interface AdminContext extends ReadContext {
  finalsTtlMs: number;
}

const T = '(SELECT t FROM c)';
const NOW_MS = epochMs(T);
/** `id#<seq>`: the key a superseded record is reached by. */
const HISTORY_KEY = /^(.*)#(-?\d{1,19})$/;
const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

/** The state a reader sees: a due `delayed` row is `waiting`. */
const effective = (col: string): string => `CASE WHEN ${col} = 'delayed' AND run_at <= ${T} THEN 'waiting' ELSE ${col} END`;

function bad(op: string, message: string): never {
  throw new StoreRequestError(message, { operation: op });
}

/** Builds a statement's parameter list; `arg` appends a value and returns its placeholder. */
export function paramsOf(...first: unknown[]): { params: unknown[]; arg: (v: unknown, type?: string) => string } {
  const params = [...first];
  return {
    params,
    arg: (v, type) => {
      params.push(v);
      return type ? `$${params.length}::${type}` : `$${params.length}`;
    },
  };
}

/**
 * The `ev` CTE (with its leading comma) of an operator write: a record per row of `source` (columns `ev_id`,
 * `ev_from`, `ev_rev`, `ev_attempt`), with `to` the SQL of the state after (null: the job is gone). Empty unless
 * the store publishes.
 */
function jobEvent(
  ctx: ReadContext, scope: Scope, arg: (v: unknown, type?: string) => string, op: string, source: string, to: string | null,
): string {
  if (!ctx.events) return '';
  return `,
    ${eventCte(arg(channelName(scope.namespace, scope.queue), 'text'), source, {
      queue: '$2::text', jobId: 'm.ev_id', op: `'${op}'`, from: 'm.ev_from', ...(to !== null && { to }), rev: 'm.ev_rev',
      attempt: 'm.ev_attempt', at: NOW_MS, podId: arg(ctx.events.podId, 'text'),
    })}`;
}

/** The final-select column that runs `jobEvent`'s CTE, with its leading comma. */
const evented = (ctx: ReadContext): string => (ctx.events ? `, ${EVENTED}` : '');

async function one(ctx: ReadContext, op: string, sql: string, params: unknown[]): Promise<Record<string, unknown>> {
  try {
    return (await query(ctx.pool, sql, params)).rows[0] ?? {};
  } catch (error) {
    throw mapPgError(error, op, true);
  }
}

/**
 * Moves a waiting, delayed or active job to `cancelled` (`cancel_reason 'user'`), clears its lease and frees its id and
 * singleton key. An active job's attempt row is closed `cancelled`/`cancel`: with `history`, as every closer does
 * (upserted when missing, then capped); without it, only an open row is closed. `retention` deletes the job (a
 * tombstone keeps its last finishing write) or sets `retainUntil`; a dead letter keeps its own.
 */
export async function cancel(ctx: AdminContext, scope: Scope, req: CancelRequest): Promise<CancelResult> {
  checkCancel(scope, req);
  const { params, arg } = paramsOf(scope.namespace, scope.queue, req.id);
  const clock = clockCte(params, ctx.clock);
  const history = req.history;
  const mode = history === false ? 'none' : history === undefined ? 'open' : 'cap';
  const max = arg(historyMax(history), 'bigint');
  const retainMs = arg(req.retention?.retainMs ?? null, 'bigint');
  const discard = arg(req.retention?.discard === true, 'boolean');
  const ttl = arg(ctx.finalsTtlMs);
  const jobs = ts(ctx.schema, 'jobs');
  const live = `cur.state IN ('waiting', 'delayed', 'active')`;
  const inRange = `(${retainMs} IS NULL OR ${NOW_MS} + ${retainMs} <= ${Number.MAX_SAFE_INTEGER})`;
  // Deleted by `discard`, unless it is a dead letter (which keeps its own life).
  const deletes = (alias: string): string => `${discard} AND ${alias}.dead_letter_at IS NULL`;
  const scopeArgs: [string, string] = ['$1', '$2'];
  const end = { outcome: `'cancelled'`, endedBy: `'cancel'`, error: 'NULL::bytea', reason: 'NULL::text' };
  // The attempt rows of an active job that stays: `history: {…}` closes (or adds) its row and caps; absent closes only
  // an open row; `false` touches none.
  const attemptCtes =
    history
      ? `${closeAttemptCte('closed', { schema: ctx.schema, source: 'shutting', scope: scopeArgs, t: T, end, pausedMs: arg(history.pausedMs ?? null, 'bigint'), dropped: 'dropped' })},
    ${trimCte('trimmed', ctx.schema, 'dropped')}`
      : mode === 'open'
        ? closeOpenAttemptCte('closed', { schema: ctx.schema, source: 'shutting', t: T, end })
        : '';
  const sql = `WITH ${clock},
    cur AS MATERIALIZED (
      SELECT seq, id, state AS raw_state, ${effective('state')} AS state, token, attempt, redrive_count, format_version,
        lease_owner, worker_id, started_at, run_at, dead_letter_at, final_token, final_kind, final_state, final_run_at
      FROM ${jobs} lk WHERE namespace = $1 AND queue = $2 AND id = $3 AND NOT superseded
      ORDER BY seq DESC LIMIT 1 FOR UPDATE OF lk),
    go AS MATERIALIZED (SELECT cur.* FROM cur WHERE ${live} AND ${inRange}),
    ${capCte('dropped', {
      schema: ctx.schema,
      jobs: 'go',
      max,
      mode: 'close',
      when: `${mode === 'cap'} AND j.raw_state = 'active' AND NOT (${deletes('j')})`,
    })},
    upd AS (
      UPDATE ${jobs} j SET state = 'cancelled', cancel_reason = 'user', lease_owner = NULL, lease_expires_at = NULL,
        lease_claim_id = NULL, lease_held = false, singleton_held = false, finished_at = ${T}, updated_at = ${T},
        rev = j.rev + 1, attempts_truncated = j.attempts_truncated + ${droppedCount('dropped', 'j.seq')},
        retain_until = CASE WHEN j.dead_letter_at IS NOT NULL THEN j.retain_until
          WHEN ${retainMs} IS NULL THEN NULL ELSE ${fromMs(`(${NOW_MS} + ${retainMs})`)} END
      FROM go cur WHERE j.seq = cur.seq AND NOT (${deletes('cur')})
      RETURNING j.seq, cur.id AS ev_id, cur.state AS ev_from, j.rev AS ev_rev, j.attempt AS ev_attempt),
    del AS (
      DELETE FROM ${jobs} j USING go cur WHERE j.seq = cur.seq AND ${deletes('cur')}
      RETURNING j.namespace, j.queue, cur.id AS old_id, j.seq, cur.final_token, cur.final_kind, cur.final_state,
        cur.final_run_at, ${T} AS finished_at, cur.id AS ev_id, cur.state AS ev_from, j.rev + 1 AS ev_rev, j.attempt AS ev_attempt),
    fin AS (${finalsInsert(ctx.schema, 'del', T, ttl)})${jobEvent(ctx, scope, arg, 'cancel',
      '(SELECT ev_id, ev_from, ev_rev, ev_attempt FROM upd UNION ALL SELECT ev_id, ev_from, ev_rev, ev_attempt FROM del) m', `'cancelled'`)},
    shutting AS (SELECT cur.* FROM go cur JOIN upd ON upd.seq = cur.seq WHERE cur.raw_state = 'active')${attemptCtes ? `,
    ${attemptCtes}` : ''}
    SELECT (SELECT state FROM cur) AS state, EXISTS (SELECT 1 FROM go) AS done${evented(ctx)}`;
  const row = await one(ctx, 'cancel', sql, params);
  const state = row['state'] as JobState | null | undefined;
  if (state === null || state === undefined) return { ok: false, reason: 'not-found' };
  if (state !== 'waiting' && state !== 'delayed' && state !== 'active') return { ok: false, reason: 'already-terminal', state };
  if (row['done'] !== true) bad('cancel', 'retention.retainMs puts retainUntil beyond the safe integer range');
  return { ok: true, previousState: state };
}

/** The seq a history key `id#<seq>` names, or undefined when `id` is not one. */
export function historySeq(id: string): string | undefined {
  const m = HISTORY_KEY.exec(id);
  if (!m) return undefined;
  const seq = BigInt(m[2]!);
  return seq >= INT64_MIN && seq <= INT64_MAX ? seq.toString() : undefined;
}

/**
 * Deletes a job that is not active, its attempt rows by cascade; a job with a last finishing write leaves a finals
 * tombstone. A superseded dead letter is removed by its history key `id#<seq>` (no tombstone: its id belongs to the
 * newer job).
 */
export async function remove(ctx: AdminContext, scope: Scope, req: { id: string }): Promise<RemoveResult> {
  checkIdRequest('remove', scope, req);
  const { params, arg } = paramsOf(scope.namespace, scope.queue, req.id);
  const clock = clockCte(params, ctx.clock);
  const jobs = ts(ctx.schema, 'jobs');
  // Add refuses ids ending in `#<digits>`, so such an id can only name a superseded record.
  const seq = historySeq(req.id);
  const target =
    seq === undefined
      ? `id = $3 AND NOT superseded ORDER BY seq DESC LIMIT 1`
      : `seq = ${arg(seq, 'bigint')} AND id = $3 AND superseded AND dead_letter_at IS NOT NULL`;
  const ttl = arg(ctx.finalsTtlMs);
  const sql = `WITH ${clock},
    cur AS MATERIALIZED (
      SELECT seq, id, state AS raw_state, ${effective('state')} AS state, final_token, final_kind, final_state, final_run_at,
        finished_at
      FROM ${jobs} lk WHERE namespace = $1 AND queue = $2 AND ${target} FOR UPDATE OF lk),
    del AS (
      DELETE FROM ${jobs} j USING cur WHERE j.seq = cur.seq AND cur.raw_state <> 'active'
      RETURNING j.namespace, j.queue, cur.id AS old_id, j.seq, cur.final_token, cur.final_kind, cur.final_state,
        cur.final_run_at, cur.finished_at, cur.state AS ev_from, j.rev AS ev_rev),
    fin AS (${finalsInsert(ctx.schema, 'del', T, ttl, String(seq === undefined))})${jobEvent(ctx, scope, arg, 'remove',
      '(SELECT old_id AS ev_id, ev_from, ev_rev, NULL::int AS ev_attempt FROM del) m', null)}
    SELECT (SELECT state FROM cur) AS state, EXISTS (SELECT 1 FROM del) AS removed${evented(ctx)}`;
  const row = await one(ctx, 'remove', sql, params);
  const state = row['state'] as JobState | null | undefined;
  if (state === null || state === undefined) return { removed: false, reason: 'not-found' };
  if (row['removed'] !== true) return { removed: false, reason: 'active' };
  return { removed: true, previousState: state };
}

/**
 * Edits a waiting or delayed job whose `rev` matches: `data`, `priority`, `dataVersion`, and `runAt` (or `delayMs` from
 * store time), which also sets the state. `seq` is kept and `rev` goes up by one.
 */
export async function update(ctx: AdminContext, scope: Scope, req: UpdateRequest): Promise<UpdateResult> {
  checkUpdate(scope, req);
  const { patch } = req;
  const { params, arg } = paramsOf(scope.namespace, scope.queue, req.id);
  const clock = clockCte(params, ctx.clock);
  const jobs = ts(ctx.schema, 'jobs');
  const runAt =
    patch.runAt !== undefined
      ? arg(patch.runAt, 'bigint')
      : patch.delayMs !== undefined
        ? `${NOW_MS} + ${arg(patch.delayMs, 'bigint')}`
        : 'NULL::bigint';
  const set = [`rev = j.rev + 1`];
  if (patch.data !== undefined) set.push(`data = ${arg(encodePayload(patch.data), 'bytea')}`);
  if (patch.priority !== undefined) set.push(`priority = ${arg(patch.priority, 'int')}`);
  if (patch.dataVersion !== undefined) set.push(`data_version = ${arg(patch.dataVersion, 'int')}`);
  if (patch.runAt !== undefined || patch.delayMs !== undefined) {
    const to = `CASE WHEN g.run_at_ms > ${NOW_MS} THEN 'delayed' ELSE 'waiting' END`;
    set.push(`run_at = ${fromMs('g.run_at_ms')}`, `state = ${to}`, `updated_at = CASE WHEN j.state = ${to} THEN j.updated_at ELSE ${T} END`);
  }
  const expected = arg(req.expectedRev, 'bigint');
  const sql = `WITH ${clock},
    cur AS MATERIALIZED (
      SELECT seq AS cur_seq, ${effective('state')} AS cur_state, rev AS cur_rev
      FROM ${jobs} lk WHERE namespace = $1 AND queue = $2 AND id = $3 AND NOT superseded
      ORDER BY seq DESC LIMIT 1 FOR UPDATE OF lk),
    g AS MATERIALIZED (SELECT ${runAt} AS run_at_ms),
    upd AS (
      UPDATE ${jobs} j SET ${set.join(', ')}
      FROM cur, g
      WHERE j.seq = cur.cur_seq AND cur.cur_state IN ('waiting', 'delayed') AND cur.cur_rev = ${expected}
        AND (g.run_at_ms IS NULL OR g.run_at_ms <= ${Number.MAX_SAFE_INTEGER})
      RETURNING ${jobColumnsAt(T)}, cur.cur_state AS ev_from)${jobEvent(ctx, scope, arg, 'update',
      '(SELECT id AS ev_id, ev_from, rev AS ev_rev, attempt AS ev_attempt, state AS ev_to FROM upd) m', 'm.ev_to')}
    SELECT (SELECT cur_state FROM cur) AS cur_state, (SELECT cur_rev FROM cur) AS cur_rev${evented(ctx)}, upd.*
    FROM (SELECT 1) one LEFT JOIN upd ON true`;
  const row = await one(ctx, 'update', sql, params);
  const state = row['cur_state'] as JobState | null | undefined;
  if (state === null || state === undefined) return { ok: false, reason: 'not-found' };
  if (state !== 'waiting' && state !== 'delayed') return { ok: false, reason: 'not-editable' };
  if (Number(row['cur_rev']) !== req.expectedRev) return { ok: false, reason: 'conflict' };
  if (row['seq'] === null || row['seq'] === undefined) bad('update', 'delayMs puts runAt beyond the safe integer range');
  return { ok: true, job: toJobRecord(row, 'update') };
}
