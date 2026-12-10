import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import type { FireScheduleResult, NewJob, NewSchedule, RegisterWorkerRequest, Scope } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { recordSql } from './helpers/record.js';

// The worker registry, the namespace format record and schedules: what the rows hold, the races the statements close,
// and the obliterate marker on the schedule writes.

let url: string;
let pool: pg.Pool;
let schema: string;
let s: string;
let store: PostgresStore;
/** A store on a test clock: `clockMs` is its time. */
let timed: PostgresStore;
let clockMs = 1_000_000;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 30 });
  schema = freshSchema('registry');
  s = `"${schema}"`;
  await migrate({ pool, schema });
  store = new PostgresStore({ pool, schema, listen: false });
  timed = new PostgresStore({ pool, schema, listen: false, ...({ clock: () => clockMs } as object) });
  await store.open();
  await timed.open();
});

afterAll(async () => {
  try {
    await store.close();
    await timed.close();
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const scope = (): Scope => ({ namespace: `ns-${randomUUID()}`, queue: 'q' });
const worker = (over: Partial<RegisterWorkerRequest> = {}): RegisterWorkerRequest => ({
  workerId: 'w1', queues: ['q'], names: [null, 'a'], concurrency: 2, sureqVersion: '1.0.0', formatVersion: 1, heartbeatIntervalMs: 1000,
  host: 'h', pid: 7, labels: { zone: 'a' }, scheduler: false, ...over,
});
const sched = (key: string, over: Partial<NewSchedule> = {}): NewSchedule => ({
  formatVersion: 1, key, kind: 'every', everyMs: 60_000, anchorAt: 0, template: { name: 't', data: 'payload', opts: { a: 1 } },
  overlap: 'skip', maxQueued: 3, paused: false, nextRunAt: clockMs, lastFiredFor: null, lastJobId: null, queuedTicks: [], runCount: 0,
  definitionHash: 'h', definitionVersion: 0, ...over,
});
const fireJob = (key: string, at: number): NewJob => ({ id: `sched:${key}:${at}`, data: '{}', formatVersion: 1, maxAttempts: 1, runAt: at });

/** Resolves to 'pending' when `p` has not settled within `ms`. */
async function settledWithin(p: Promise<unknown>, ms: number): Promise<'settled' | 'pending'> {
  let timer: NodeJS.Timeout | undefined;
  const pending = new Promise<'pending'>((resolve) => {
    timer = setTimeout(() => resolve('pending'), ms);
  });
  try {
    return await Promise.race([p.then(() => 'settled' as const, () => 'settled' as const), pending]);
  } finally {
    clearTimeout(timer);
  }
}

function fired(res: FireScheduleResult): Extract<FireScheduleResult, { outcome: 'fired' }> {
  expect(res.outcome).toBe('fired');
  return res as Extract<FireScheduleResult, { outcome: 'fired' }>;
}

describe('workers, namespace meta and schedules', () => {
  it('pg: workers, namespace_meta and schedules round-trip and ensureNamespaceMeta is atomic under 20 concurrent callers', async () => {
    const sc = scope();
    const ns = { namespace: sc.namespace };

    // workers
    const first = await timed.registerWorker(ns, worker());
    expect(first).toEqual({ startedAt: clockMs, now: clockMs });
    const startedAt = clockMs;
    clockMs += 500;
    expect(await timed.heartbeatWorker(ns, { workerId: 'w1', activeJobs: 2, concurrency: 3, status: 'draining', scheduler: true })).toEqual({ ok: true });
    expect(await timed.heartbeatWorker(ns, { workerId: 'nobody', activeJobs: 0, concurrency: 1, status: 'running', scheduler: false })).toEqual({ ok: false });
    let listed = await timed.listWorkers(ns, {});
    expect(listed).toEqual({
      now: clockMs,
      workers: [{ ...worker(), concurrency: 3, scheduler: true, activeJobs: 2, status: 'draining', startedAt, lastHeartbeatAt: clockMs }],
    });
    clockMs += 500;
    // a re-register keeps the first start time and starts the record over otherwise
    const unnamed = worker({ host: 'h2', queues: ['q', 'r'] });
    delete unnamed.names;
    const again = await timed.registerWorker(ns, unnamed);
    expect(again).toEqual({ startedAt, now: clockMs });
    const row = (await pool.query(`SELECT * FROM ${s}.workers WHERE namespace = $1`, [ns.namespace])).rows[0];
    expect([row.host, row.names, row.queues, row.active_jobs, row.status]).toEqual(['h2', null, ['q', 'r'], 0, 'running']);
    await timed.registerWorker(ns, worker({ workerId: 'w2', queues: ['r'] }));
    expect((await timed.listWorkers(ns, { queue: 'q' })).workers.map((w) => w.workerId)).toEqual(['w1']);
    expect((await timed.listWorkers(ns, { queue: 'r' })).workers.map((w) => w.workerId)).toEqual(['w1', 'w2']);
    expect((await timed.listWorkers({ namespace: `${ns.namespace}-other` }, {})).workers).toEqual([]);
    for (let k = 3; k <= 6; k++) await timed.registerWorker(ns, worker({ workerId: `w${k}`, heartbeatIntervalMs: 100 }));
    clockMs += 1001;
    // w3..w6 are ten intervals old; w1 and w2 are not yet
    expect(await timed.purgeWorkers(ns, { staleIntervals: 10, limit: 3 })).toEqual({ removed: 3 });
    expect(await timed.purgeWorkers(ns, { staleIntervals: 10, limit: 3 })).toEqual({ removed: 1 });
    await timed.unregisterWorker(ns, { workerId: 'w2' });
    listed = await timed.listWorkers(ns, {});
    expect(listed.workers.map((w) => w.workerId)).toEqual(['w1']);

    // namespace meta: 20 concurrent creators, then 20 concurrent raisers
    const pods = Array.from({ length: 20 }, () => new PostgresStore({ pool, schema, listen: false }));
    await Promise.all(pods.map((p) => p.open()));
    try {
      expect(await store.getNamespaceMeta(ns)).toBeNull();
      const created = await Promise.all(pods.map((p, k) => p.ensureNamespaceMeta(ns, { current: 1, minReadable: 1, maxReadable: 2, sureqVersion: `p${k}` })));
      expect(created.filter((r) => r.created)).toHaveLength(1);
      expect(created.every((r) => r.formatVersion === 1 && !r.raised)).toBe(true);
      const raised = await Promise.all(pods.map((p, k) => p.ensureNamespaceMeta(ns, { current: 2, minReadable: 1, maxReadable: 2, sureqVersion: `r${k}` })));
      expect(raised.filter((r) => r.raised)).toHaveLength(1);
      expect(raised.every((r) => r.formatVersion === 2 && !r.created)).toBe(true);
      const meta = await store.getNamespaceMeta(ns);
      const winner = created.findIndex((r) => r.created);
      expect(meta?.formatVersion).toBe(2);
      expect(meta?.createdBy).toBe(`p${winner}`);
      expect(meta?.lastRaisedBy).toBe(`r${raised.findIndex((r) => r.raised)}`);
      // never lowered, and nothing is written outside the readable range
      expect(await store.ensureNamespaceMeta(ns, { current: 1, minReadable: 1, maxReadable: 1, sureqVersion: 'old' })).toEqual({ formatVersion: 2, created: false, raised: false });
      expect(await store.ensureNamespaceMeta(ns, { current: 3, minReadable: 3, maxReadable: 3, sureqVersion: 'new' })).toEqual({ formatVersion: 2, created: false, raised: false });
      expect(await store.getNamespaceMeta(ns)).toEqual(meta);
      const metaRow = (await pool.query(`SELECT * FROM ${s}.namespace_meta WHERE namespace = $1`, [ns.namespace])).rows[0];
      expect([metaRow.format_version, metaRow.min_readable, metaRow.max_readable]).toEqual([2, 1, 2]);
    } finally {
      await Promise.all(pods.map((p) => p.close()));
    }

    // schedules
    const put = await timed.putSchedule(sc, { schedule: sched('b', { ext: { x: [1, 'y'] }, limit: 5, toleranceMs: 10, lastJobId: `sched:b:${clockMs}` }), expectedRev: null, firstJob: fireJob('b', clockMs) });
    expect(put.ok).toBe(true);
    if (!put.ok) return;
    expect(put.schedule).toMatchObject({ rev: 1, createdAt: clockMs, updatedAt: clockMs, ext: { x: [1, 'y'] }, limit: 5, toleranceMs: 10, missed: null });
    expect(await timed.getSchedule(sc, { key: 'b' })).toEqual(put.schedule);
    const firstJob = await timed.get(sc, `sched:b:${clockMs}`);
    expect([firstJob?.scheduleKey, firstJob?.scheduledFor]).toEqual(['b', clockMs]);
    expect(await timed.putSchedule(sc, { schedule: sched('b'), expectedRev: null })).toEqual({ ok: false, reason: 'exists' });
    expect(await timed.putSchedule(sc, { schedule: sched('a', { paused: true }), expectedRev: null })).toMatchObject({ ok: true });
    expect(await timed.putSchedule(sc, { schedule: sched('Z'), expectedRev: null })).toMatchObject({ ok: true });
    // key order is code-point order, whatever the database collation
    const page = await timed.listSchedules(sc, { limit: 2 });
    expect([page.schedules.map((r) => r.key), page.nextCursor]).toEqual([['Z', 'a'], 'a']);
    expect((await timed.listSchedules(sc, { limit: 2, cursor: 'a' })).schedules.map((r) => r.key)).toEqual(['b']);
    const due = await timed.listDueSchedules(sc, { limit: 10 });
    expect([due.now, due.due.map((r) => r.key), due.nextDueAt]).toEqual([clockMs, ['Z', 'b'], clockMs]);

    // the first job is still waiting, so the skip policy skips; bypassOverlap fires two jobs
    const skipped = await timed.fireSchedule(sc, { key: 'b', expectedRev: 1, mode: 'tick', nextRunAt: clockMs + 60_000, job: fireJob('b', clockMs) });
    expect(skipped).toMatchObject({ outcome: 'skipped', reason: 'overlap', schedule: { rev: 2, nextRunAt: clockMs + 60_000 } });
    clockMs += 60_000;
    const both = fired(await timed.fireSchedule(sc, {
      key: 'b', expectedRev: 2, mode: 'tick', nextRunAt: null, endedReason: 'limit', bypassOverlap: true, jobs: [fireJob('b', clockMs), { ...fireJob('b', clockMs), id: 'extra' }],
    }));
    expect([both.jobId, both.jobIds, both.schedule.endedReason, both.schedule.runCount, both.schedule.rev]).toEqual([`sched:b:${clockMs}`, [`sched:b:${clockMs}`, 'extra'], 'limit', 2, 3]);
    expect((await timed.get(sc, 'extra'))?.scheduledFor).toBe(clockMs);
    expect((await timed.listDueSchedules(sc, { limit: 10 })).due.map((r) => r.key)).toEqual(['Z']);
    expect(await timed.fireSchedule(sc, { key: 'b', expectedRev: 3, mode: 'tick', nextRunAt: clockMs + 1, job: fireJob('b', clockMs) })).toEqual({ outcome: 'gone' });
    const schedRow = (await pool.query(`SELECT ended_reason, rev, queued_ticks, template_opts FROM ${s}.schedules WHERE namespace = $1 AND key = 'b'`, [sc.namespace])).rows[0];
    expect([schedRow.ended_reason, schedRow.rev, schedRow.queued_ticks, schedRow.template_opts]).toEqual(['limit', '3', [], { a: 1 }]);
    expect(await timed.deleteSchedule(sc, { key: 'b', expectedRev: 2 })).toEqual({ deleted: false, reason: 'conflict' });
    expect(await timed.deleteSchedule(sc, { key: 'b', expectedRev: 3 })).toEqual({ deleted: true });
    expect(await timed.deleteSchedule(sc, { key: 'b' })).toEqual({ deleted: false, reason: 'not-found' });
  });

  it('schedules: template options that are not JSON are refused', async () => {
    const sc = scope();
    const circular: Record<string, unknown> = {};
    circular['self'] = circular;
    for (const opts of [{ x: 10n }, circular]) {
      const bad = sched('o', { template: { name: 't', data: 'payload', opts: opts as never } });
      await expect(store.putSchedule(sc, { schedule: bad, expectedRev: null })).rejects.toMatchObject({ name: 'StoreRequestError' });
    }
  });

  it('pg: concurrent fires of one tick insert one job and the losers see conflict', async () => {
    const sc = scope();
    const now = await store.now();
    const put = await store.putSchedule(sc, { schedule: sched('k', { nextRunAt: now - 1000 }), expectedRev: null });
    if (!put.ok) throw new Error('not created');
    const pods = Array.from({ length: 10 }, () => new PostgresStore({ pool, schema, listen: false }));
    await Promise.all(pods.map((p) => p.open()));
    try {
      const outs = await Promise.all(pods.map((p) => p.fireSchedule(sc, { key: 'k', expectedRev: 1, mode: 'tick', nextRunAt: now + 60_000, job: fireJob('k', now - 1000) })));
      expect(outs.filter((o) => o.outcome === 'fired')).toHaveLength(1);
      expect(outs.filter((o) => o.outcome === 'conflict')).toHaveLength(9);
    } finally {
      await Promise.all(pods.map((p) => p.close()));
    }
    expect((await store.counts(sc)).waiting).toBe(1);
  });

  it('pg: putSchedule and fireSchedule wait for an obliterate that holds the queue row and then see its marker', async () => {
    const sc = scope();
    const now = await store.now();
    await store.add(sc, [{ id: 'j', data: '{}', formatVersion: 1, maxAttempts: 1 }]);
    const put = await store.putSchedule(sc, { schedule: sched('k', { nextRunAt: now }), expectedRev: null });
    if (!put.ok) throw new Error('not created');
    const holder = await pool.connect();
    try {
      await holder.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      await holder.query(`SELECT 1 FROM ${s}.queues WHERE namespace = $1 AND queue = $2 FOR UPDATE`, [sc.namespace, sc.queue]);
      const putCall = store.putSchedule(sc, { schedule: sched('k2'), expectedRev: null, firstJob: fireJob('k2', now) });
      const fireCall = store.fireSchedule(sc, { key: 'k', expectedRev: 1, mode: 'tick', nextRunAt: now + 60_000, job: fireJob('k', now) });
      const advance = store.fireSchedule(sc, { key: 'k', expectedRev: 1, mode: 'tick', nextRunAt: now + 60_000, jobs: [] });
      expect(await settledWithin(Promise.race([putCall, fireCall, advance]), 300)).toBe('pending');
      await holder.query(`UPDATE ${s}.queues SET obliterating = true WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
      await holder.query('COMMIT');
      for (const call of [putCall, fireCall, advance]) await expect(call).rejects.toMatchObject({ code: 'QUEUE_OBLITERATING' });
    } finally {
      // a failed assertion must not leave the row lock held: the waiting calls would never end
      await holder.query('ROLLBACK').catch(() => {});
      holder.release();
    }
    expect(await store.getSchedule(sc, { key: 'k2' })).toBeNull();
    expect((await store.getSchedule(sc, { key: 'k' }))?.rev).toBe(1);
    expect(await store.get(sc, `sched:k:${now}`)).toBeNull();
    expect(await store.get(sc, `sched:k2:${now}`)).toBeNull();
    await pool.query(`UPDATE ${s}.queues SET obliterating = false WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
  });

  it('pg: clean with retainExpired checks the expiry again under the row lock', async () => {
    const sc = scope();
    const { sql } = await recordSql(() => store.clean(sc, { state: 'completed', retainExpired: true, olderThanMs: 10, limit: 5 }));
    const statement = sql.find((t) => /\bDELETE\b/.test(t))!;
    const lock = /lk AS MATERIALIZED \(([\s\S]*?)FOR UPDATE OF j SKIP LOCKED\)/.exec(statement)?.[1] ?? '';
    expect(lock).toMatch(/j\.retain_until/);
    expect(lock).toMatch(/j\.finished_at/);
  });

  it('pg: registry, meta and schedule operations send schema-qualified statements on the statement clock', async () => {
    const sc = scope();
    const ns = { namespace: sc.namespace };
    const { sql } = await recordSql(async () => {
      await store.registerWorker(ns, worker());
      await store.heartbeatWorker(ns, { workerId: 'w1', activeJobs: 0, concurrency: 1, status: 'running', scheduler: false });
      await store.listWorkers(ns, { queue: 'q' });
      await store.purgeWorkers(ns, { staleIntervals: 3, limit: 5 });
      await store.unregisterWorker(ns, { workerId: 'w1' });
      await store.ensureNamespaceMeta(ns, { current: 1, minReadable: 1, maxReadable: 1, sureqVersion: 'v' });
      await store.getNamespaceMeta(ns);
      const now = await store.now();
      await store.putSchedule(sc, { schedule: sched('k', { nextRunAt: now }), expectedRev: null, firstJob: fireJob('k', now) });
      await store.listSchedules(sc, { limit: 5 });
      await store.listDueSchedules(sc, { limit: 5 });
      await store.fireSchedule(sc, { key: 'k', expectedRev: 1, mode: 'tick', nextRunAt: now + 60_000, job: fireJob('k', now) });
      await store.getSchedule(sc, { key: 'k' });
      await store.deleteSchedule(sc, { key: 'k' });
    });
    expect(sql.length).toBeGreaterThan(10);
    for (const text of sql) {
      expect(text).not.toMatch(/\bnow\(\)|SET LOCAL|search_path/i);
      for (const table of ['jobs', 'queues', 'schedules', 'workers', 'namespace_meta']) {
        if (new RegExp(`(FROM|INTO|UPDATE|JOIN)\\s+${table}\\b`).test(text)) throw new Error(`unqualified ${table}: ${text}`);
      }
      if (/^BEGIN/.test(text)) expect(text).toBe('BEGIN ISOLATION LEVEL READ COMMITTED');
    }
  });
});
