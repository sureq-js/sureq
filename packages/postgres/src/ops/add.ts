import type pg from 'pg';
import type { Pool } from 'pg';
import { QueueObliteratingError, StoreError, StoreRequestError } from '@sureq/core';
import type { AddOutcome, JobRecord, NewJob, Scope, SqlExecutor } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { EVENTED, eventCte, valuesEvents, type EventConfig, type EventRow } from '../events.js';
import { WOKE, commitWaking, wakeCte, wakeIn, type WakeCoalescer } from '../notify.js';
import { channelName } from '../sql/ident.js';
import { query, retryConflict } from '../sql/query.js';
import { clockCte, epochMs } from '../sql/clock.js';
import { planAdd, type AddPlan, type Sim } from './add-plan.js';
import { addInTransaction } from './add-tx.js';
import { fromMs, inputCte, inputRow, insertCte, json, jsonList, supersedeCtes, ts } from './add-sql.js';
import { encodePayload, encodePayloadOrNull, jobColumnsAt, toJobRecord } from './rows.js';
import { checkAdd, checkRunAt } from './validate.js';
import { CONSTRAINT, SQLSTATE } from '../sql/codes.js';

/** What `add` needs from the store. */
export interface AddContext {
  pool: Pool;
  schema: string;
  clock?: (() => number) | undefined;
  finalsTtlMs: number;
  maxIdBytes: number;
  /** Queues whose `queues` row this store object has already made sure of. */
  ensured: Set<string>;
  /** Coalesces the wake-ups of this store's adds. */
  wake: WakeCoalescer;
  /** Set when the store publishes event records. */
  events?: EventConfig | undefined;
  /** The store's database name, read by `open`. */
  database: string;
  /** Caller transaction handles already found to be on the store's database and schema. */
  checked: WeakSet<object>;
}

const OP = 'add';
const MAX_SAFE = '9007199254740991';
/** Tries before a conflict with concurrent adds of the same ids or keys is reported. */
export const MAX_TRIES = 5;

/** Thrown inside the slow path when a concurrent add won a race; the whole add is tried again. */
class Retry extends Error {}

/** Thrown by `readAndPlan` told not to insert a missing queue row: the read found none. */
export class MissingQueueRow extends Error {}

/**
 * Inserts jobs under the duplicate rules (`onDuplicate`, `uniqueWhile`, `singletonKey`), one outcome per input in
 * input order.
 *
 * The common case, no input meeting an existing row or another input, is one statement in autocommit: it checks the
 * obliterate marker (`FOR SHARE`), moves finished pending rows that give up their id to `id#<seq>`, and inserts every
 * row with a plain `INSERT`. Any unique-index conflict aborts that statement, so nothing is written, and the add runs
 * again on the slow path: one transaction that locks the rows the inputs meet, works the rules out in order in memory
 * and writes the result in at most four statements whatever the number of inputs.
 *
 * With `transaction`, the add runs on the caller's transaction instead (`addInTransaction`).
 */
export async function add(
  ctx: AddContext,
  scope: Scope,
  jobs: NewJob[],
  opts?: { atomic?: boolean; transaction?: SqlExecutor | undefined },
): Promise<AddOutcome[]> {
  checkAdd(scope, jobs, opts, ctx.maxIdBytes);
  const atomic = opts?.atomic === true;
  if (opts?.transaction !== undefined) return addInTransaction(ctx, opts.transaction, scope, jobs, atomic);
  const key = `${scope.namespace}\u0000${scope.queue}`;
  const channel = channelName(ctx.schema, scope.namespace, scope.queue);
  const ticket = ctx.wake.begin(channel);
  // a coalesced add leaves its wake to the trailing one, which waits for this add to resolve
  const wake = ticket.inline ? channel : undefined;
  try {
    return await addTries(ctx, scope, jobs, atomic, key, wake);
  } finally {
    ticket.done();
  }
}

async function addTries(
  ctx: AddContext,
  scope: Scope,
  jobs: NewJob[],
  atomic: boolean,
  key: string,
  wake: string | undefined,
): Promise<AddOutcome[]> {
  for (let attempt = 1; ; attempt++) {
    // each try that failed wrote nothing, so only the last one decides whether the outcome is unknown
    const progress: Progress = { sent: false };
    try {
      if (!overlaps(jobs)) {
        const fast = await addFast(ctx, scope, jobs, !ctx.ensured.has(key), progress, wake);
        if (fast.status === 'done') {
          ctx.ensured.add(key);
          return fast.outcomes;
        }
        if (fast.status === 'no-queue-row') ctx.ensured.delete(key);
      }
      // a whole try of the slow path is one read and one transaction; a conflict rolls it all back
      const outcomes = await retryConflict(() => addSlow(ctx, scope, jobs, atomic, progress, wake));
      ctx.ensured.add(key);
      return outcomes;
    } catch (error) {
      if (error instanceof Retry && attempt < MAX_TRIES) continue;
      if (error instanceof Retry) {
        throw new StoreError('add kept meeting concurrent adds of the same ids or keys; it can be retried', {
          operation: OP,
          retryable: true,
          outcomeUnknown: false,
        });
      }
      throw mapPgError(error, OP, progress.sent);
    }
  }
}

/** Two inputs with the same id or key: the plain insert would conflict, so go straight to the slow path. */
function overlaps(jobs: readonly NewJob[]): boolean {
  const ids = new Set<string>();
  const keys = new Set<string>();
  for (const job of jobs) {
    if (ids.has(job.id)) return true;
    ids.add(job.id);
    const k = job.singletonKey;
    if (k === undefined || k === null) continue;
    if (keys.has(k)) return true;
    keys.add(k);
  }
  return false;
}


/** Whether a write of the current try has been sent, for `outcomeUnknown`. */
interface Progress {
  sent: boolean;
}

type FastResult = { status: 'done'; outcomes: AddOutcome[] } | { status: 'conflict' } | { status: 'no-queue-row' };

/** A unique-index conflict with a holder a concurrent add committed: the whole add (or fire) can be tried again. */
export const isHolderConflict = (error: unknown): boolean => {
  const e = error as { code?: unknown; constraint?: unknown };
  return e.code === SQLSTATE.UNIQUE_VIOLATION && (e.constraint === CONSTRAINT.ID_HOLDING || e.constraint === CONSTRAINT.SINGLETON);
};

/**
 * The one-statement add for inputs that meet no existing row. The statement first looks for a row holding one of the
 * inputs' ids or keys; when there is one it writes nothing (no sequence value is taken) and answers `conflict`. A
 * unique-index error is left only for a concurrent add that commits a holder this statement could not see.
 */
async function addFast(
  ctx: AddContext,
  scope: Scope,
  jobs: readonly NewJob[],
  ensureQueue: boolean,
  progress: Progress,
  wake: string | undefined,
): Promise<FastResult> {
  const { schema } = ctx;
  const params: unknown[] = [scope.namespace, scope.queue, ctx.finalsTtlMs];
  const clock = clockCte(params, ctx.clock);
  const t = '(SELECT t FROM c)';
  const input = inputCte(params, jobs.map((job) => inputRow(job)));
  const jobsTable = ts(schema, 'jobs');
  // The marker of a queue row this statement inserts is false; a row it cannot see at all is the slow path's to handle.
  const queueRow = ensureQueue
    ? `qi AS (INSERT INTO ${ts(schema, 'queues')} (namespace, queue, updated_at) SELECT $1, $2, ${t} WHERE NOT (SELECT hit FROM x)
         ON CONFLICT DO NOTHING RETURNING obliterating),`
    : '';
  const marker = ensureQueue ? 'COALESCE((SELECT obliterating FROM q), (SELECT obliterating FROM qi))' : '(SELECT obliterating FROM q)';
  const go = '(SELECT obliterating = false AND NOT too_far AND NOT hit FROM g)';
  if (wake !== undefined) params.push(wake);
  const wakes = wake === undefined ? '' : `,\n    ${wakeCte(`$${params.length}::text`, 'SELECT 1 FROM ins')}`;
  const events = ctx.events === undefined ? '' : `,\n    ${insertEvents(params, schema, scope, ctx.events, t)}`;
  // One lock order with the slow path: the queue row (`q`, read by `go`), then the finished rows to move by `seq`
  // (`lk`), and only then the insert, which reads `lk` so it never holds a new id while waiting on a row lock.
  const sql = `WITH ${clock},
    ${input},
    x AS (SELECT EXISTS (
        SELECT 1 FROM ${jobsTable} h WHERE h.namespace = $1 AND h.queue = $2 AND h.id IN (SELECT id FROM u) AND NOT h.superseded
          AND (h.state IN ('waiting', 'delayed', 'active') OR h.unique_while = 'retained')
      ) OR EXISTS (
        SELECT 1 FROM ${jobsTable} h WHERE h.namespace = $1 AND h.queue = $2 AND h.singleton_held
          AND h.singleton_key IN (SELECT singleton_key FROM u WHERE singleton_key IS NOT NULL)
      ) AS hit),
    ${queueRow}
    q AS (SELECT obliterating FROM ${ts(schema, 'queues')} WHERE namespace = $1 AND queue = $2 FOR SHARE),
    g AS (SELECT ${marker} AS obliterating, (SELECT hit FROM x) AS hit,
      COALESCE((SELECT bool_or(${epochMs(t)} + u.delay_ms > ${MAX_SAFE}) FROM u), false) AS too_far),
    lk AS MATERIALIZED (SELECT j.seq FROM ${jobsTable} j
      WHERE j.namespace = $1 AND j.queue = $2 AND j.id IN (SELECT id FROM u) AND NOT j.superseded
        AND j.state IN ('completed', 'failed', 'cancelled') AND j.unique_while = 'pending' AND ${go}
      ORDER BY j.seq FOR UPDATE),
    ${supersedeCtes(schema, 'j.seq IN (SELECT seq FROM lk)', t, '$3')},
    ${insertCte(schema, ['$1', '$2'], t, `${go} AND (SELECT count(*) FROM lk) >= 0`)}${wakes}${events}
    SELECT g.obliterating AS queue_obliterating, g.too_far AS queue_too_far, g.hit AS queue_hit${wake === undefined ? '' : `, ${WOKE}`}${
      events === '' ? '' : `, ${EVENTED}`}, ins.*
    FROM g LEFT JOIN ins ON true`;
  let rows: Record<string, unknown>[];
  progress.sent = true;
  try {
    rows = (await query(ctx.pool, sql, params)).rows;
  } catch (error) {
    // a holder committed by a concurrent add after this statement's snapshot: nothing was written
    if (isHolderConflict(error)) return { status: 'conflict' };
    throw error;
  }
  const head = rows[0];
  if (head?.['queue_hit'] === true) return { status: 'conflict' };
  if (head?.['queue_too_far'] === true) throw new StoreRequestError('delayMs puts runAt beyond the safe integer range', { operation: OP });
  if (head?.['queue_obliterating'] === true) throw new QueueObliteratingError({ queue: scope.queue });
  if (head?.['queue_obliterating'] !== false) return { status: 'no-queue-row' };
  const byId = new Map<string, JobRecord>();
  for (const row of rows) if (row['id'] !== null) byId.set(String(row['id']), toJobRecord(row));
  return { status: 'done', outcomes: jobs.map((job) => ({ status: 'added', job: byId.get(job.id)! })) };
}

/**
 * The add when an input meets a row. A read without locks comes first: when the rules need no write (every input a
 * duplicate) its answer stands, as of that statement. Otherwise one transaction locks the rows, plans again over what
 * it locked and writes the plan.
 */
async function addSlow(
  ctx: AddContext,
  scope: Scope,
  jobs: readonly NewJob[],
  atomic: boolean,
  progress: Progress,
  wake: string | undefined,
): Promise<AddOutcome[]> {
  progress.sent = false;
  const peek = await readAndPlan(ctx, ctx.pool, scope, jobs, atomic, false);
  if (!needsWrite(peek)) {
    const outcomes = answer(peek, jobs);
    // nothing to write: each duplicate still publishes its record, as of the read; a lost record is never an error
    if (ctx.events && peek.plan.rejectedAt === undefined) {
      const { sql, params } = planEvents(ctx.schema, scope, ctx.events, 'add', peek, false);
      await query(ctx.pool, sql, params).catch(() => {});
    }
    return outcomes;
  }
  const client = await ctx.pool.connect();
  let broken = false;
  try {
    progress.sent = true;
    await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
    const { plan, now } = await readAndPlan(ctx, client, scope, jobs, atomic, true);
    if (needsWrite({ plan, now })) await writePlan(ctx, client, scope, plan, now);
    const outcomes = answer({ plan, now }, jobs);
    if (plan.rejectedAt !== undefined) {
      await client.query('ROLLBACK');
      return outcomes;
    }
    // the records are sent inside the transaction, so they are delivered at its commit and dropped by a rollback
    if (ctx.events) {
      const { sql, params } = planEvents(ctx.schema, scope, ctx.events, 'add', { plan, now }, false);
      await client.query(sql, params);
    }
    // the wake goes with the commit, so the rows stay locked no longer than without it
    await commitWaking(client, wake !== undefined && makesClaimable(plan) ? wake : undefined);
    return outcomes;
  } catch (error) {
    try {
      await client.query('ROLLBACK');
    } catch {
      broken = true;
    }
    if (isHolderConflict(error)) throw new Retry();
    throw error;
  } finally {
    client.release(broken);
  }
}

/** A plan that commits a new or replaced job. */
export function makesClaimable(plan: AddPlan): boolean {
  return plan.rejectedAt === undefined && plan.inserts.length + plan.replaced.length > 0;
}

export interface Planned {
  plan: AddPlan;
  now: number;
}

/**
 * Whether the plan writes. An atomic add with a rejection keeps nothing; it writes (and then rolls back) only when the
 * rejection names a row this add would insert, whose `seq` the answer needs.
 */
export function needsWrite({ plan }: Planned): boolean {
  if (plan.rejectedAt !== undefined) return plan.outcomes[plan.rejectedAt]!.sim !== undefined;
  return plan.inserts.length > 0 || plan.replaced.length > 0 || plan.supersede.length > 0;
}

/** The outcomes of a planned (and, when it writes, written) add, with every new row's `seq` filled in. */
export function answer({ plan }: Planned, jobs: readonly NewJob[]): AddOutcome[] {
  for (const { outcome, sim } of plan.outcomes) {
    if (sim && outcome.status !== 'not-applied') outcome.job.seq = sim.rec.seq;
  }
  const rejectedAt = plan.rejectedAt;
  if (rejectedAt === undefined) return plan.outcomes.map((o) => o.outcome);
  return jobs.map((_, k) => (k === rejectedAt ? plan.outcomes[k]!.outcome : { status: 'not-applied' }));
}

/** Anything that runs one statement: a pool, a client, or a caller's transaction handle. */
type Queryable = Pick<SqlExecutor, 'query'>;

/** What planning and writing an add inside a transaction needs. */
export type TxContext = Pick<AddContext, 'schema' | 'clock' | 'finalsTtlMs' | 'events'>;

/**
 * Inserts jobs with \`onDuplicate: 'ignore'\` inside the caller's transaction on \`client\`, all or nothing, as \`add\`
 * does: the queue row \`FOR SHARE\` with its obliterate marker, the rows the inputs meet \`FOR UPDATE\`, then the planned
 * writes. A row it inserts is stamped with \`scheduleKey\` and \`scheduledFor\`. Returns, per input, the id that now holds
 * it. A unique-index conflict with a concurrent add is thrown as it is (\`isHolderConflict\`); the caller rolls back and
 * tries again.
 */
export async function insertScheduled(
  ctx: TxContext,
  client: pg.PoolClient,
  scope: Scope,
  jobs: readonly NewJob[],
  stamp: { scheduleKey: string; scheduledFor: number },
  op: 'add' | 'fireSchedule' = 'add',
): Promise<string[]> {
  const ignoring = jobs.map((job) => ({ ...job, onDuplicate: 'ignore' as const }));
  const { plan, now } = await readAndPlan(ctx, client, scope, ignoring, true, true);
  for (const sim of plan.inserts) Object.assign(sim.rec, stamp);
  if (needsWrite({ plan, now })) await writePlan(ctx, client, scope, plan, now);
  // a record per inserted job (as `op`), delivered when the caller's transaction commits
  if (ctx.events && plan.inserts.length > 0) {
    const { sql, params } = planEvents(ctx.schema, scope, ctx.events, op, { plan, now }, true);
    await client.query(sql, params);
  }
  // never coalesced: delivered when the caller's transaction commits
  if (makesClaimable(plan)) await wakeIn(client, channelName(ctx.schema, scope.namespace, scope.queue));
  return answer({ plan, now }, ignoring).map((o) => (o.status === 'not-applied' ? '' : o.job.id));
}

/**
 * Reads every row of the scope with one of the inputs' ids or holding one of their keys, with store time and the
 * obliterate marker, and plans the add over them. `lock`: inside the transaction, the rows `FOR UPDATE` and the queue
 * row `FOR SHARE` (an obliterate waits for this add, a later add sees its marker); a missing queue row is inserted,
 * or with `insertQueue: false` reported by throwing `MissingQueueRow`. `queueLock: 'FOR KEY SHARE'`, for an add whose
 * locks last as long as the caller's transaction: an obliterate (`FOR UPDATE`) still waits for it, a pause or resume
 * does not.
 */
export async function readAndPlan(
  ctx: TxContext,
  db: Queryable,
  scope: Scope,
  jobs: readonly NewJob[],
  atomic: boolean,
  lock: boolean,
  insertQueue = true,
  queueLock: 'FOR SHARE' | 'FOR KEY SHARE' = 'FOR SHARE',
): Promise<Planned> {
  const { schema } = ctx;
  const ids = jobs.map((j) => j.id);
  const keys = jobs.flatMap((j) => (j.singletonKey === undefined || j.singletonKey === null ? [] : [j.singletonKey]));
  const read = async (): Promise<Record<string, unknown>[]> => {
    const params: unknown[] = [scope.namespace, scope.queue, ids, keys];
    const clock = clockCte(params, ctx.clock);
    const result = await db.query(
      `WITH ${clock},
         q AS (SELECT obliterating FROM ${ts(schema, 'queues')} WHERE namespace = $1 AND queue = $2${lock ? ` ${queueLock}` : ''}),
         j AS (SELECT ${jobColumnsAt('(SELECT t FROM c)')} FROM ${ts(schema, 'jobs')}
               WHERE namespace = $1 AND queue = $2 AND NOT superseded
                 AND (id = ANY($3::text[]) OR (singleton_held AND singleton_key = ANY($4::text[])))
               ${lock ? 'ORDER BY seq FOR UPDATE' : ''})
       SELECT (SELECT obliterating FROM q) AS queue_obliterating, (SELECT ${epochMs('t')} FROM c) AS queue_now, j.*
       FROM (SELECT 1) one LEFT JOIN j ON true`,
      params,
    );
    return result.rows as Record<string, unknown>[];
  };
  let rows = await read();
  if (lock && rows[0]!['queue_obliterating'] === null) {
    if (!insertQueue) throw new MissingQueueRow();
    const ensure: unknown[] = [scope.namespace, scope.queue];
    await db.query(
      `WITH ${clockCte(ensure, ctx.clock)} INSERT INTO ${ts(schema, 'queues')} (namespace, queue, updated_at)
       SELECT $1, $2, t FROM c ON CONFLICT DO NOTHING`,
      ensure,
    );
    rows = await read();
  }
  const head = rows[0]!;
  if (head['queue_obliterating'] === true) throw new QueueObliteratingError({ queue: scope.queue });
  const now = Number(head['queue_now']);
  checkRunAt(jobs, now);
  const records = rows.filter((r) => r['seq'] !== null).map((r) => toJobRecord(r));
  return { plan: planAdd(scope, records, jobs, now, atomic), now };
}

/** Writes a plan in dependency order: give up keys, give up ids, replace, insert. Each step is one statement. */
export async function writePlan(ctx: TxContext, client: Queryable, scope: Scope, plan: AddPlan, now: number): Promise<void> {
  const { schema } = ctx;
  if (plan.release.length > 0) {
    await client.query(`UPDATE ${ts(schema, 'jobs')} SET singleton_held = false WHERE seq = ANY($1::bigint[])`, [plan.release]);
  }
  if (plan.supersede.length > 0) {
    await client.query(
      `WITH c AS (SELECT ${fromMs('$1::bigint')} AS t), ${supersedeCtes(schema, 'j.seq = ANY($2::bigint[])', '(SELECT t FROM c)', '$3')}
       SELECT count(*) FROM sup`,
      [now, plan.supersede, ctx.finalsTtlMs],
    );
  }
  if (plan.replaced.length > 0) await writeReplaced(schema, client, plan.replaced, now);
  if (plan.inserts.length > 0) {
    const params: unknown[] = [scope.namespace, scope.queue, now];
    const input = inputCte(params, plan.inserts.map((sim) => inputRow(sim.job!, sim.rec)));
    const { rows } = await client.query(
      `WITH ${input}, ${insertCte(schema, ['$1', '$2'], fromMs('$3::bigint'), 'true')} SELECT id, seq FROM ins`,
      params,
    );
    const seqs = new Map((rows as Record<string, unknown>[]).map((r) => [String(r['id']), Number(r['seq'])]));
    for (const sim of plan.inserts) sim.rec.seq = seqs.get(sim.rec.id)!;
  }
}

/** One statement that sets every field a replace may change on each replaced row, to its planned value. */
async function writeReplaced(schema: string, client: Queryable, sims: readonly Sim[], now: number): Promise<void> {
  const columns = [
    ['seq', 'bigint', (r: JobRecord) => r.seq],
    ['name', 'text', (r: JobRecord) => r.name],
    ['data', 'bytea', (r: JobRecord) => encodePayload(r.data)],
    ['data_version', 'int', (r: JobRecord) => r.dataVersion],
    ['priority', 'int', (r: JobRecord) => r.priority],
    ['run_at_ms', 'bigint', (r: JobRecord) => r.runAt],
    ['max_attempts', 'int', (r: JobRecord) => r.maxAttempts],
    ['backoff', 'bytea', (r: JobRecord) => encodePayloadOrNull(r.backoff)],
    ['timeout', 'bytea', (r: JobRecord) => encodePayloadOrNull(r.timeout)],
    ['idempotency_key', 'text', (r: JobRecord) => r.idempotencyKey],
    ['keep', 'bytea', (r: JobRecord) => encodePayloadOrNull(r.keep)],
    ['tags', 'jsonb', (r: JobRecord) => json(r.tags)],
    ['context', 'bytea', (r: JobRecord) => encodePayloadOrNull(r.context)],
    ['codec', 'jsonb', (r: JobRecord) => json(r.codec)],
    ['meta', 'bytea', (r: JobRecord) => encodePayloadOrNull(r.meta)],
    ['ext', 'jsonb', (r: JobRecord) => json(r.ext)],
    ['missed_ticks', 'int', (r: JobRecord) => r.missedTicks],
    ['state', 'text', (r: JobRecord) => r.state],
    ['singleton_key', 'text', (r: JobRecord) => r.singletonKey],
    ['singleton_held', 'boolean', (r: JobRecord) => r.singletonHeld],
    ['rev', 'bigint', (r: JobRecord) => r.rev],
  ] as const;
  const params: unknown[] = [now];
  const args = columns.map(([, type, get]) => {
    params.push(sims.map((s) => get(s.rec)));
    return `$${params.length}::${type}[]`;
  });
  await client.query(
    `UPDATE ${ts(schema, 'jobs')} j SET name = u.name, data = u.data, data_version = u.data_version, priority = u.priority,
       run_at = ${fromMs('u.run_at_ms')}, max_attempts = u.max_attempts, backoff = u.backoff, timeout = u.timeout,
       idempotency_key = u.idempotency_key, keep = u.keep, tags = ${jsonList('u.tags')}, context = u.context,
       codec = ${jsonList('u.codec')}, meta = u.meta, ext = u.ext, missed_ticks = u.missed_ticks, state = u.state,
       singleton_key = u.singleton_key, singleton_held = u.singleton_held, rev = u.rev, updated_at = ${fromMs('$1::bigint')}
     FROM unnest(${args.join(', ')}) AS u(${columns.map(([n]) => n).join(', ')})
     WHERE j.seq = u.seq`,
    params,
  );
}

/** The `ev` CTE of the one-statement add: a record per row of `ins`. Appends its parameters. */
function insertEvents(params: unknown[], schema: string, scope: Scope, events: EventConfig, t: string): string {
  params.push(channelName(schema, scope.namespace, scope.queue), events.podId);
  const n = params.length;
  return eventCte(`$${n - 1}::text`, 'ins', {
    queue: '$2::text', jobId: 'ins.id', op: `'add'`, to: 'ins.state', rev: 'ins.rev', attempt: 'ins.attempt', at: epochMs(t),
    podId: `$${n}::text`,
  });
}

/**
 * The records of a planned add, one per outcome in input order (`added` only when `insertsOnly`): a new job, or a
 * duplicate with the holder's state before and after and `duplicate:<action>`.
 */
export function planEvents(schema: string, scope: Scope, events: EventConfig, op: string, { plan, now }: Planned, insertsOnly: boolean): { sql: string; params: unknown[] } {
  const rows: EventRow[] = [];
  for (const { outcome } of plan.outcomes) {
    if (outcome.status === 'not-applied' || (insertsOnly && outcome.status !== 'added')) continue;
    const { job } = outcome;
    const duplicate = outcome.status === 'duplicate';
    rows.push({
      jobId: job.id,
      from: duplicate ? outcome.existingState : null,
      to: job.state,
      reason: duplicate ? `duplicate:${outcome.action}` : null,
      rev: job.rev,
      attempt: job.attempt,
    });
  }
  return valuesEvents(channelName(schema, scope.namespace, scope.queue), scope.queue, op, now, events, rows);
}
