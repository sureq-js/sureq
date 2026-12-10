import type { JobRecord, NewJob } from '@sureq/core';
import { epochMs } from '../sql/clock.js';
import { quoteIdent } from '../sql/ident.js';
import { JOB_COLUMNS, encodePayload, encodePayloadOrNull } from './rows.js';

// The SQL pieces `add` is built from: the inputs as typed arrays read by `unnest`, the insert, and the move of a
// finished record to its history key.

export const ts = (schema: string, table: string): string => `${quoteIdent(schema)}.${table}`;
export const regclass = (schema: string, name: string): string => `'${ts(schema, name).replace(/'/g, "''")}'::regclass`;
export const json = (v: unknown): string | null => (v === null || v === undefined ? null : JSON.stringify(v));

/** An integer epoch-ms SQL expression as a `timestamptz`, exact to the millisecond for every safe integer. */
export const fromMs = (ms: string): string =>
  `((timestamp 'epoch' + make_interval(days => (${ms} / 86400000)::int, secs => (${ms} % 86400000) / 1000.0)) AT TIME ZONE 'UTC')`;

/** The input columns of the insert, one array parameter each, as `unnest` reads them. */
const INPUT = [
  ['id', 'text'], ['name', 'text'], ['data', 'bytea'], ['data_version', 'int'], ['format_version', 'int'], ['priority', 'int'],
  ['first', 'boolean'], ['run_at_ms', 'bigint'], ['delay_ms', 'bigint'], ['max_attempts', 'int'], ['backoff', 'bytea'],
  ['timeout', 'bytea'], ['idempotency_key', 'text'], ['unique_while', 'text'], ['singleton_key', 'text'],
  ['singleton_held', 'boolean'], ['rev', 'bigint'], ['keep', 'bytea'], ['tags', 'jsonb'], ['context', 'bytea'],
  ['codec', 'jsonb'], ['meta', 'bytea'], ['ext', 'jsonb'], ['missed_ticks', 'int'], ['schedule_key', 'text'], ['scheduled_for_ms', 'bigint'],
] as const;
type InputColumn = (typeof INPUT)[number][0];
type InputRow = Record<InputColumn, unknown>;

/** An input as an insert row; `rec` (slow path) gives the resolved record, else the job's own fields are used. */
export function inputRow(job: NewJob, rec?: JobRecord): InputRow {
  const r = rec;
  const key = r ? r.singletonKey : (job.singletonKey ?? null);
  return {
    id: job.id,
    name: r ? r.name : (job.name ?? null),
    data: encodePayload(r ? r.data : job.data),
    data_version: r ? r.dataVersion : (job.dataVersion ?? null),
    format_version: job.formatVersion,
    priority: r ? r.priority : (job.priority ?? 0),
    first: job.first === true,
    run_at_ms: r ? r.runAt : (job.runAt ?? null),
    delay_ms: r ? 0 : (job.delayMs ?? 0),
    max_attempts: r ? r.maxAttempts : job.maxAttempts,
    backoff: encodePayloadOrNull(r ? r.backoff : job.backoff),
    timeout: encodePayloadOrNull(r ? r.timeout : job.timeout),
    idempotency_key: r ? r.idempotencyKey : (job.idempotencyKey ?? null),
    unique_while: r ? r.uniqueWhile : (job.uniqueWhile ?? 'pending'),
    singleton_key: key,
    singleton_held: r ? r.singletonHeld : key !== null,
    rev: r ? r.rev : 1,
    keep: encodePayloadOrNull(r ? r.keep : job.keep),
    tags: json(r ? r.tags : job.tags),
    context: encodePayloadOrNull(r ? r.context : job.context),
    codec: json(r ? r.codec : job.codec),
    meta: encodePayloadOrNull(r ? r.meta : job.meta),
    ext: json(r ? r.ext : job.ext),
    missed_ticks: r ? r.missedTicks : (job.missedTicks ?? null),
    schedule_key: r ? r.scheduleKey : null,
    scheduled_for_ms: r ? r.scheduledFor : null,
  };
}

/** `u`: the inputs as rows, with `ord` their 1-based input position. Appends one array parameter per column. */
export function inputCte(params: unknown[], rows: readonly InputRow[]): string {
  const args = INPUT.map(([name, type]) => {
    params.push(rows.map((row) => row[name]));
    return `$${params.length}::${type}[]`;
  });
  return `u AS (SELECT * FROM unnest(${args.join(', ')}) WITH ORDINALITY AS u(${INPUT.map(([n]) => n).join(', ')}, ord))`;
}

export const jsonList = (col: string): string =>
  `CASE WHEN ${col} IS NULL THEN NULL ELSE ARRAY(SELECT jsonb_array_elements_text(${col})) END`;

/**
 * `ins`: inserts the rows of `u` that `gate` lets through, in input order, so `seq` follows the input order (and
 * `first: true` rows take ever lower values from `seq_low`). `t` is the statement's store time.
 */
export function insertCte(schema: string, scope: [string, string], t: string, gate: string): string {
  const runAt = `COALESCE(${fromMs('u.run_at_ms')}, ${t} + u.delay_ms * interval '1 millisecond')`;
  return `ins AS (
    INSERT INTO ${ts(schema, 'jobs')} (seq, namespace, queue, id, format_version, name, data, data_version, state, priority, run_at,
      max_attempts, backoff, timeout, idempotency_key, unique_while, singleton_key, singleton_held, rev, created_at, updated_at,
      keep, tags, context, codec, meta, ext, missed_ticks, schedule_key, scheduled_for)
    SELECT CASE WHEN v.first THEN nextval(${regclass(schema, 'seq_low')}) ELSE nextval(${regclass(schema, 'seq_next')}) END,
      ${scope[0]}, ${scope[1]}, v.id, v.format_version, v.name, v.data, v.data_version,
      CASE WHEN v.run_at > ${t} THEN 'delayed' ELSE 'waiting' END, v.priority, v.run_at, v.max_attempts, v.backoff, v.timeout,
      v.idempotency_key, v.unique_while, v.singleton_key, v.singleton_held, v.rev, ${t}, ${t}, v.keep, ${jsonList('v.tags')},
      v.context, ${jsonList('v.codec')}, v.meta, v.ext, v.missed_ticks, v.schedule_key, ${fromMs('v.scheduled_for_ms')}
    FROM (SELECT u.*, ${runAt} AS run_at FROM u WHERE ${gate} ORDER BY u.ord) v
    RETURNING ${JOB_COLUMNS})`;
}

/**
 * `sup` and `fin`: moves the finished pending rows chosen by `where` to `id#<seq>` and, for each whose last finishing
 * write is still within the finals window, keeps that write's answer in `finals` (outcome `{ state, runAt? }`), so a
 * repeat of it is answered the same. Needs the clock CTE `c`.
 */
export function supersedeCtes(schema: string, where: string, t: string, ttlParam: string): string {
  return `sup AS (
    UPDATE ${ts(schema, 'jobs')} j SET id = j.id || '#' || j.seq, superseded = true, singleton_held = false
    WHERE ${where}
    RETURNING j.namespace, j.queue, left(j.id, -(length(j.seq::text) + 1)) AS old_id, j.seq, j.final_token, j.final_kind,
      j.final_state, j.final_run_at, j.finished_at),
  fin AS (${finalsInsert(schema, 'sup', t, ttlParam)})`;
}

/**
 * The finals tombstone of each row of `source` (columns `namespace, queue, old_id, seq, final_token, final_kind,
 * final_state, final_run_at, finished_at`) whose last finishing write is still within the finals window: key
 * `(namespace, queue, old_id, final_token)`, outcome `{ state, runAt? }`, expiring at `t + ttl`. `when` is an extra
 * SQL condition.
 */
export function finalsInsert(schema: string, source: string, t: string, ttlParam: string, when = 'true'): string {
  const ttl = `${ttlParam}::bigint * interval '1 millisecond'`;
  return `INSERT INTO ${ts(schema, 'finals')} (namespace, queue, id, token, kind, seq, outcome, expires_at)
    SELECT namespace, queue, old_id, final_token, final_kind, seq,
      jsonb_strip_nulls(jsonb_build_object('state', final_state, 'runAt', ${epochMs('final_run_at')})), ${t} + ${ttl}
    FROM ${source}
    WHERE ${when} AND final_token IS NOT NULL AND (finished_at IS NULL OR finished_at + ${ttl} > ${t})
    ON CONFLICT (namespace, queue, id, token) DO UPDATE
      SET kind = EXCLUDED.kind, seq = EXCLUDED.seq, outcome = EXCLUDED.outcome, expires_at = EXCLUDED.expires_at`;
}
