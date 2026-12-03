import { StoreError } from '@sureq/core';
import type { JobRecord, JobState, Payload, ScheduleRecord } from '@sureq/core';
import { epochMs } from '../sql/clock.js';

// A payload is a string or bytes, and must come back as the same kind. The first byte of a `bytea` value says which.
const TEXT = 0;
const BYTES = 1;

/** A payload as stored: one kind byte, then the UTF-8 text or the bytes. */
export function encodePayload(value: Payload): Buffer {
  if (typeof value === 'string') return Buffer.concat([Buffer.of(TEXT), Buffer.from(value, 'utf8')]);
  return Buffer.concat([Buffer.of(BYTES), value]);
}

/**
 * A stored payload read back as the kind it was written as; bytes come back as a fresh `Uint8Array`. `operation`
 * names the store call that read it, for the error an unknown kind byte raises.
 */
export function decodePayload(stored: Uint8Array, operation: string): Payload {
  const body = stored.subarray(1);
  if (stored[0] === TEXT) return Buffer.from(body).toString('utf8');
  if (stored[0] === BYTES) return new Uint8Array(body);
  throw new StoreError(`A stored value has an unknown encoding (${String(stored[0])})`, {
    operation,
    retryable: false,
    outcomeUnknown: false,
  });
}

/** `encodePayload`, with null (or a left-out value) kept as null. */
export function encodePayloadOrNull(value: Payload | null | undefined): Buffer | null {
  return value === null || value === undefined ? null : encodePayload(value);
}

type Row = Record<string, unknown>;

const num = (v: unknown): number => Number(v);
const numOrNull = (v: unknown): number | null => (v === null || v === undefined ? null : Number(v));
const strOrNull = (v: unknown): string | null => (v === null || v === undefined ? null : String(v));
const payloadOrNull = (v: unknown, op: string): Payload | null => (v === null || v === undefined ? null : decodePayload(v as Uint8Array, op));

function timeColumns(columns: readonly string[], times: ReadonlySet<string>): string {
  return columns.map((c) => (times.has(c) ? `${epochMs(c)} AS ${c}` : c)).join(', ');
}

const JOB_TIMES = new Set([
  'run_at', 'lease_expires_at', 'final_run_at', 'created_at', 'started_at', 'first_run_at', 'finished_at', 'dead_letter_at',
  'retain_until', 'progress_at', 'batch_progress_at', 'scheduled_for', 'updated_at',
]);
const JOB_COLUMN_NAMES = [
  'seq', 'namespace', 'queue', 'id', 'format_version', 'name', 'data', 'data_version', 'state', 'priority', 'run_at', 'attempt',
  'max_attempts', 'crash_count', 'token', 'lease_owner', 'lease_expires_at', 'lease_claim_id', 'lease_held', 'final_token',
  'final_kind', 'final_state', 'final_run_at', 'result', 'error', 'backoff', 'timeout', 'idempotency_key', 'worker_id',
  'unique_while', 'singleton_key', 'singleton_held', 'rev', 'created_at', 'started_at', 'first_run_at', 'finished_at',
  'dead_letter_at', 'dead_letter_reason', 'redrive_count', 'last_error', 'retain_until', 'keep', 'progress', 'progress_at',
  'batch_progress', 'batch_progress_at', 'attempts_truncated', 'schedule_key', 'scheduled_for', 'cancel_reason', 'tags',
  'context', 'codec', 'meta', 'ext', 'missed_ticks', 'snooze_count', 'updated_at',
];

/** The select list of a job row, unqualified, with every instant as epoch milliseconds computed in SQL. */
export const JOB_COLUMNS: string = timeColumns(JOB_COLUMN_NAMES, JOB_TIMES);

/**
 * `JOB_COLUMNS` for a read at the instant `t` (an SQL expression): a `delayed` job that is due reads as `waiting`, the
 * state every reader must see (there is no promotion step).
 */
export function jobColumnsAt(t: string): string {
  return JOB_COLUMNS.replace(
    /(^|, )state(?=, )/,
    `$1CASE WHEN state = 'delayed' AND run_at <= ${t} THEN 'waiting' ELSE state END AS state`,
  );
}

/** A `jobs` row selected with `JOB_COLUMNS` as a `JobRecord`; `operation` names the store call that read it. */
export function toJobRecord(row: Row, operation: string): JobRecord {
  const op = operation;
  const progressOf = (value: unknown, at: unknown): JobRecord['progress'] =>
    value === null || value === undefined ? null : { value: decodePayload(value as Uint8Array, op), updatedAt: num(at) };
  return {
    formatVersion: num(row['format_version']),
    namespace: String(row['namespace']),
    queue: String(row['queue']),
    id: String(row['id']),
    name: strOrNull(row['name']),
    data: decodePayload(row['data'] as Uint8Array, op),
    dataVersion: numOrNull(row['data_version']),
    state: row['state'] as JobState,
    priority: num(row['priority']),
    seq: num(row['seq']),
    runAt: num(row['run_at']),
    attempt: num(row['attempt']),
    maxAttempts: num(row['max_attempts']),
    crashCount: num(row['crash_count']),
    lease:
      row['lease_owner'] === null || row['lease_owner'] === undefined
        ? null
        : {
            owner: String(row['lease_owner']),
            token: num(row['token']),
            expiresAt: num(row['lease_expires_at']),
            claimId: String(row['lease_claim_id']),
            ...(row['lease_held'] === true && { held: true }),
          },
    token: num(row['token']),
    lastFinal:
      row['final_token'] === null || row['final_token'] === undefined
        ? null
        : {
            token: num(row['final_token']),
            kind: row['final_kind'] as 'complete' | 'fail' | 'release',
            state: row['final_state'] as JobState,
            ...(row['final_run_at'] !== null && row['final_run_at'] !== undefined && { runAt: num(row['final_run_at']) }),
          },
    result: payloadOrNull(row['result'], op),
    error: payloadOrNull(row['error'], op),
    backoff: payloadOrNull(row['backoff'], op),
    timeout: payloadOrNull(row['timeout'], op),
    idempotencyKey: strOrNull(row['idempotency_key']),
    workerId: strOrNull(row['worker_id']),
    uniqueWhile: row['unique_while'] as 'pending' | 'retained',
    singletonKey: strOrNull(row['singleton_key']),
    singletonHeld: row['singleton_held'] === true,
    rev: num(row['rev']),
    createdAt: num(row['created_at']),
    startedAt: numOrNull(row['started_at']),
    finishedAt: numOrNull(row['finished_at']),
    deadLetter:
      row['dead_letter_at'] === null || row['dead_letter_at'] === undefined
        ? null
        : { at: num(row['dead_letter_at']), reason: row['dead_letter_reason'] as NonNullable<JobRecord['deadLetter']>['reason'] },
    retainUntil: numOrNull(row['retain_until']),
    keep: payloadOrNull(row['keep'], op),
    progress: progressOf(row['progress'], row['progress_at']),
    batchProgress: progressOf(row['batch_progress'], row['batch_progress_at']),
    redriveCount: num(row['redrive_count']),
    lastError: payloadOrNull(row['last_error'], op),
    attemptsTruncated: num(row['attempts_truncated']),
    scheduleKey: strOrNull(row['schedule_key']),
    scheduledFor: numOrNull(row['scheduled_for']),
    cancelReason: strOrNull(row['cancel_reason']) as JobRecord['cancelReason'],
    tags: (row['tags'] as string[] | null | undefined) ?? null,
    context: payloadOrNull(row['context'], op),
    codec: (row['codec'] as string[] | null | undefined) ?? null,
    meta: payloadOrNull(row['meta'], op),
    ext: (row['ext'] as JobRecord['ext'] | undefined) ?? null,
    missedTicks: numOrNull(row['missed_ticks']),
    snoozeCount: num(row['snooze_count']),
  };
}

const SCHEDULE_TIMES = new Set(['anchor_at', 'next_run_at', 'last_fired_for', 'created_at', 'updated_at', 'start_at', 'end_at']);
const SCHEDULE_COLUMN_NAMES = [
  'namespace', 'queue', 'key', 'format_version', 'rev', 'kind', 'cron', 'tz', 'every_ms', 'anchor_at', 'template_name',
  'template_data', 'template_opts', 'overlap', 'max_queued', 'paused', 'next_run_at', 'last_fired_for', 'last_job_id',
  'queued_ticks', 'run_count', 'definition_hash', 'definition_version', 'created_at', 'updated_at', 'missed', 'tolerance_ms',
  'catch_up', 'start_at', 'end_at', '"limit"', 'ended_reason', 'ext',
];

/** The select list of a schedule row, unqualified, with every instant as epoch milliseconds computed in SQL. */
export const SCHEDULE_COLUMNS: string = timeColumns(SCHEDULE_COLUMN_NAMES, SCHEDULE_TIMES);

/** A schedule field's type without the `undefined` of an optional property. */
type Field<K extends keyof ScheduleRecord> = Exclude<ScheduleRecord[K], undefined>;

/** A `schedules` row selected with `SCHEDULE_COLUMNS` as a `ScheduleRecord`; `operation` names the store call that read it. */
export function toScheduleRecord(row: Row, operation: string): ScheduleRecord {
  const optional = <K extends string, V>(key: K, value: V | null): { [P in K]?: V } =>
    (value === null ? {} : { [key]: value }) as { [P in K]?: V };
  return {
    formatVersion: num(row['format_version']),
    namespace: String(row['namespace']),
    queue: String(row['queue']),
    key: String(row['key']),
    kind: row['kind'] as ScheduleRecord['kind'],
    ...optional('cron', strOrNull(row['cron'])),
    ...optional('tz', strOrNull(row['tz'])),
    ...optional('everyMs', numOrNull(row['every_ms'])),
    ...optional('anchorAt', numOrNull(row['anchor_at'])),
    template: {
      name: strOrNull(row['template_name']),
      data: decodePayload(row['template_data'] as Uint8Array, operation),
      opts: row['template_opts'] as Record<string, unknown>,
    },
    overlap: row['overlap'] as ScheduleRecord['overlap'],
    maxQueued: num(row['max_queued']),
    paused: row['paused'] === true,
    nextRunAt: num(row['next_run_at']),
    lastFiredFor: numOrNull(row['last_fired_for']),
    lastJobId: strOrNull(row['last_job_id']),
    queuedTicks: ((row['queued_ticks'] as unknown[] | null | undefined) ?? []).map(num),
    runCount: num(row['run_count']),
    definitionHash: String(row['definition_hash']),
    definitionVersion: num(row['definition_version']),
    rev: num(row['rev']),
    createdAt: num(row['created_at']),
    updatedAt: num(row['updated_at']),
    missed: strOrNull(row['missed']) as Field<'missed'>,
    toleranceMs: numOrNull(row['tolerance_ms']),
    catchUp: (row['catch_up'] as Field<'catchUp'> | undefined) ?? null,
    startAt: numOrNull(row['start_at']),
    endAt: numOrNull(row['end_at']),
    limit: numOrNull(row['limit']),
    endedReason: strOrNull(row['ended_reason']) as Field<'endedReason'>,
    ext: (row['ext'] as Field<'ext'> | undefined) ?? null,
  };
}
