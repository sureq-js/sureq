import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { migrate } from '../src/migrations/runner.js';
import { JOB_COLUMNS, SCHEDULE_COLUMNS, decodePayload, encodePayload, toJobRecord, toScheduleRecord } from '../src/ops/rows.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

let url: string;
let pool: pg.Pool;
let schema: string;
let s: string;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema();
  s = `"${schema}"`;
  await migrate({ pool, schema });
});

afterAll(async () => {
  try {
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const ms = (n: number): string => `to_timestamp(${n} / 1000.0)`;

describe('rows', () => {
  it('pg: payloads keep their kind: text, empty text, bytes with zero bytes', () => {
    for (const value of ['abc', '', 'héllo 日本 🚀', Uint8Array.of(0, 255, 0, 1), new Uint8Array(0)]) {
      const back = decodePayload(encodePayload(value), 'get');
      if (typeof value === 'string') expect(back).toBe(value);
      else {
        expect(back).toBeInstanceOf(Uint8Array);
        expect(Buffer.isBuffer(back)).toBe(false);
        expect([...(back as Uint8Array)]).toEqual([...value]);
      }
    }
    expect(() => decodePayload(Uint8Array.of(9, 1), 'get')).toThrow(/unknown encoding/);
    let caught: unknown;
    try {
      decodePayload(Uint8Array.of(9, 1), 'claim');
    } catch (error) {
      caught = error;
    }
    expect(caught).toMatchObject({ operation: 'claim' });
  });

  it('pg: a job row with every column set maps to a full JobRecord', async () => {
    const p = (v: string | Uint8Array): Buffer => encodePayload(v);
    const { rows } = await pool.query(
      `INSERT INTO ${s}.jobs (namespace, queue, id, format_version, name, data, data_version, state, priority, run_at, attempt,
         max_attempts, crash_count, token, lease_owner, lease_expires_at, lease_claim_id, lease_held, final_token, final_kind,
         final_state, final_run_at, result, error, backoff, timeout, idempotency_key, worker_id, unique_while, singleton_key,
         singleton_held, rev, created_at, started_at, first_run_at, finished_at, dead_letter_at, dead_letter_reason, redrive_count,
         last_error, retain_until, keep, progress, progress_at, batch_progress, batch_progress_at, attempts_truncated,
         schedule_key, scheduled_for, cancel_reason, tags, context, codec, meta, ext, missed_ticks, snooze_count, updated_at)
       VALUES ('n', 'q', 'j1', 1, 'email', $1, 2, 'active', 5, ${ms(1000)}, 2, 3, 1, 7, 'w1', ${ms(5000)}, 'c1', true, 6,
         'fail', 'delayed', ${ms(900)}, $2, $3, $4, $5, 'idem', 'w1', 'retained', 'single', false, 4, ${ms(100)}, ${ms(2000)},
         ${ms(1500)}, NULL, ${ms(3000)}, 'exhausted', 1, $6, ${ms(9000)}, $7, $8, ${ms(2100)}, $9, ${ms(2200)}, 2, 'sched',
         ${ms(800)}, NULL, '{a,b}', $10, '{gzip}', $11, '{"x":[1,true,null]}', 3, 1, ${ms(2000)})
       RETURNING ${JOB_COLUMNS}`,
      [p('data'), p('res'), p(Uint8Array.of(1)), p('{"type":"fixed"}'), p('{"timeoutMs":5}'), p('last'), p('{"count":1}'),
        p('50'), p(Uint8Array.of(0, 2)), p(Uint8Array.of(3)), p('{"m":1}')],
    );
    const rec = toJobRecord(rows[0], 'get');
    expect(rec).toEqual({
      formatVersion: 1, namespace: 'n', queue: 'q', id: 'j1', name: 'email', data: 'data', dataVersion: 2, state: 'active',
      priority: 5, seq: expect.any(Number), runAt: 1000, attempt: 2, maxAttempts: 3, crashCount: 1,
      lease: { owner: 'w1', token: 7, expiresAt: 5000, claimId: 'c1', held: true }, token: 7,
      lastFinal: { token: 6, kind: 'fail', state: 'delayed', runAt: 900 }, result: 'res', error: Uint8Array.of(1),
      backoff: '{"type":"fixed"}', timeout: '{"timeoutMs":5}', idempotencyKey: 'idem', workerId: 'w1', uniqueWhile: 'retained',
      singletonKey: 'single', singletonHeld: false, rev: 4, createdAt: 100, startedAt: 2000, finishedAt: null,
      deadLetter: { at: 3000, reason: 'exhausted' }, retainUntil: 9000, keep: '{"count":1}',
      progress: { value: '50', updatedAt: 2100 }, batchProgress: { value: Uint8Array.of(0, 2), updatedAt: 2200 },
      redriveCount: 1, lastError: 'last', attemptsTruncated: 2, scheduleKey: 'sched', scheduledFor: 800, cancelReason: null,
      tags: ['a', 'b'], context: Uint8Array.of(3), codec: ['gzip'], meta: '{"m":1}', ext: { x: [1, true, null] }, missedTicks: 3,
      snoozeCount: 1,
    });
  });

  it('pg: a fresh job row maps nullable fields to null and omits lease.held', async () => {
    const { rows } = await pool.query(
      `INSERT INTO ${s}.jobs (namespace, queue, id, format_version, data, state, run_at, max_attempts, created_at, updated_at)
       VALUES ('n', 'q', 'j2', 1, $1, 'waiting', ${ms(10)}, 3, ${ms(10)}, ${ms(10)}) RETURNING ${JOB_COLUMNS}`,
      [encodePayload(Uint8Array.of())],
    );
    const rec = toJobRecord(rows[0], 'get');
    expect(rec).toMatchObject({
      data: new Uint8Array(0), lease: null, lastFinal: null, token: 0, rev: 1, uniqueWhile: 'pending', deadLetter: null,
      progress: null, batchProgress: null, tags: null, ext: null, missedTicks: null, snoozeCount: 0, startedAt: null,
    });
  });

  it('pg: a schedule row maps to a ScheduleRecord with reserved fields as null', async () => {
    const { rows } = await pool.query(
      `INSERT INTO ${s}.schedules (namespace, queue, key, format_version, kind, every_ms, anchor_at, template_name, template_data,
         template_opts, overlap, max_queued, next_run_at, queued_ticks, run_count, definition_hash, definition_version, created_at,
         updated_at, "limit", catch_up)
       VALUES ('n', 'q', 'k', 1, 'every', 60000, ${ms(0)}, 'tick', $1, '{"priority":2}', 'queue', 3, ${ms(60000)}, '{1000,2000}', 4,
         'h', 2, ${ms(5)}, ${ms(6)}, 10, '{"max":2}')
       RETURNING ${SCHEDULE_COLUMNS}`,
      [encodePayload('{}')],
    );
    expect(toScheduleRecord(rows[0], 'getSchedule')).toEqual({
      formatVersion: 1, namespace: 'n', queue: 'q', key: 'k', kind: 'every', everyMs: 60000, anchorAt: 0,
      template: { name: 'tick', data: '{}', opts: { priority: 2 } }, overlap: 'queue', maxQueued: 3, paused: false,
      nextRunAt: 60000, lastFiredFor: null, lastJobId: null, queuedTicks: [1000, 2000], runCount: 4, definitionHash: 'h',
      definitionVersion: 2, rev: 1, createdAt: 5, updatedAt: 6, missed: null, toleranceMs: null, catchUp: { max: 2 }, startAt: null,
      endAt: null, limit: 10, endedReason: null, ext: null,
    });
  });
});
