// Event records over LISTEN/NOTIFY. A write that changes a job (or a queue's pause flag) sends one record per changed
// row with `pg_notify` on the queue's channel, in the same statement or transaction as the change, so a record is
// published if and only if the write commits: Postgres delivers a transaction's notifications at its commit and drops
// them on a rollback. The records share the channel with the wake-ups and are told apart by `"t": "ev"`.
//
// The payload is a JSON object with short keys, absent fields left out:
//   t "ev", q queue, j jobId, o op, f from, s to, r reason, v rev, a attempt, at store time (epoch ms), p podId,
//   w workerId, g progress.
// A notification payload must stay under 8000 bytes; a record that would not drops `g` and is still sent. Without
// `g` a record always fits: a job id is at most 276 bytes (255, or a superseded record's `id#<seq>`), `open` refuses a
// podId over 200 bytes, and the other fields are names and numbers of the same order.

import type { StoreEvent } from '@sureq/core';

/** What publishing needs: present only on a store opened with `publish: true`. */
export interface EventConfig {
  /** The process name every record carries. */
  podId: string;
}

/** The fields of a record, each as SQL over the source's columns; an absent or NULL field is left out. */
export interface EventSql {
  queue: string;
  jobId?: string;
  op: string;
  from?: string;
  to?: string;
  reason?: string;
  rev: string;
  attempt?: string;
  /** Store time as integer epoch milliseconds. */
  at: string;
  podId: string;
  workerId?: string;
  progress?: string;
}

/** Postgres refuses a notification payload of this many bytes or more. */
export const PAYLOAD_LIMIT = 8000;

const KEYS: readonly [keyof EventSql, string][] = [
  ['queue', 'q'], ['jobId', 'j'], ['op', 'o'], ['from', 'f'], ['to', 's'], ['reason', 'r'], ['rev', 'v'], ['attempt', 'a'],
  ['at', 'at'], ['podId', 'p'], ['workerId', 'w'], ['progress', 'g'],
];

/** The record as a `jsonb` SQL expression, null fields stripped. */
function record(fields: EventSql): string {
  const pairs = [`'t', 'ev'`];
  for (const [field, key] of KEYS) {
    const value = fields[field];
    if (value !== undefined) pairs.push(`'${key}', ${value}`);
  }
  return `jsonb_strip_nulls(jsonb_build_object(${pairs.join(', ')}))`;
}

/**
 * A CTE `ev` that sends one record on `channel` (SQL of a text value) for each row of `source` (a FROM item), with
 * `fields` read from its columns. A CTE runs only when read, so the statement's final select must include `EVENTED`.
 */
export function eventCte(channel: string, source: string, fields: EventSql): string {
  return `ev AS (
      SELECT pg_notify(${channel}, CASE WHEN octet_length(e.p::text) >= ${PAYLOAD_LIMIT} THEN (e.p - 'g')::text ELSE e.p::text END)
      FROM ${source} CROSS JOIN LATERAL (SELECT ${record(fields)} AS p) e)`;
}

/** The final-select column that makes the `ev` CTE run. */
export const EVENTED = '(SELECT count(*) FROM ev) AS sent_events';

/**
 * Progress as the text a record carries: bytes read as UTF-8. Null when Postgres text cannot hold it (a NUL character),
 * so the record goes without it, as an oversize one does.
 */
export function progressText(progress: string | Uint8Array): string | null {
  const text = typeof progress === 'string' ? progress : Buffer.from(progress).toString('utf8');
  return text.includes('\u0000') ? null : text;
}

/** One record a write computed in memory (the add's slow path), sent with `valuesEvents`. */
export interface EventRow {
  jobId: string;
  from: string | null;
  to: string;
  reason: string | null;
  rev: number;
  attempt: number;
}

/**
 * A statement that sends one record per row of `rows` for `op`, at store time `at` (epoch ms), and its parameters. For
 * writes planned in memory, sent inside the write's transaction before it commits.
 */
export function valuesEvents(channel: string, queue: string, op: string, at: number, config: EventConfig, rows: readonly EventRow[]): { sql: string; params: unknown[] } {
  const params: unknown[] = [
    channel, queue, op, at, config.podId,
    rows.map((r) => r.jobId), rows.map((r) => r.from), rows.map((r) => r.to), rows.map((r) => r.reason),
    rows.map((r) => r.rev), rows.map((r) => r.attempt),
  ];
  const source = `unnest($6::text[], $7::text[], $8::text[], $9::text[], $10::bigint[], $11::int[]) WITH ORDINALITY
      AS x(job_id, from_state, to_state, reason, rev, attempt, ord)`;
  const cte = eventCte('$1::text', source, {
    queue: '$2::text', jobId: 'x.job_id', op: '$3::text', from: 'x.from_state', to: 'x.to_state', reason: 'x.reason',
    rev: 'x.rev', attempt: 'x.attempt', at: '$4::bigint', podId: '$5::text',
  });
  return { sql: `WITH ${cte} SELECT ${EVENTED}`, params };
}

const isText = (value: unknown): value is string => typeof value === 'string';
const isInt = (value: unknown): value is number => Number.isSafeInteger(value);

/**
 * The record a notification payload carries, or undefined for anything else: a wake-up, a payload that is not JSON, or
 * a record missing a field every record has or holding a field of the wrong type. Unknown keys are left out.
 */
export function decodeEvent(payload: string): StoreEvent | undefined {
  let raw: unknown;
  try {
    raw = JSON.parse(payload);
  } catch {
    return undefined;
  }
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return undefined;
  const p = raw as Record<string, unknown>;
  if (p['t'] !== 'ev' || !isText(p['q']) || !isText(p['o']) || !isInt(p['v']) || !isInt(p['at']) || !isText(p['p'])) return undefined;
  const e: StoreEvent = { queue: p['q'], op: p['o'], rev: p['v'], at: p['at'], podId: p['p'] };
  const optional: [string, keyof StoreEvent, (value: unknown) => boolean][] = [
    ['j', 'jobId', isText], ['f', 'from', isText], ['s', 'to', isText], ['r', 'reason', isText], ['a', 'attempt', isInt],
    ['w', 'workerId', isText], ['g', 'progress', isText],
  ];
  for (const [key, field, valid] of optional) {
    const value = p[key];
    if (value === undefined) continue;
    if (!valid(value)) return undefined;
    (e as unknown as Record<string, unknown>)[field] = value;
  }
  return e;
}
