import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import pg from 'pg';
import type { AddOutcome, JobRecord, NewJob, Scope } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// The queue-level operations: redrive, clean, obliterate and getAttempts, and how obliterate closes its races with
// add and claim.

let url: string;
let pool: pg.Pool;
let schema: string;
let s: string;
let store: PostgresStore;
let other: PostgresStore;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('queue');
  s = `"${schema}"`;
  await migrate({ pool, schema });
  store = new PostgresStore({ pool, schema, listen: false });
  other = new PostgresStore({ pool, schema, listen: false });
  await store.open();
  await other.open();
});

afterAll(async () => {
  try {
    await store.close();
    await other.close();
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const scope = (): Scope => ({ namespace: `ns-${randomUUID()}`, queue: 'q' });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3, ...over });
const LEASE = 30_000;

function added(o: AddOutcome | undefined): JobRecord {
  expect(o?.status).toBe('added');
  return (o as { job: JobRecord }).job;
}

async function claimOne(sc: Scope, st: PostgresStore = store): Promise<JobRecord> {
  const res = await st.claim(sc, { workerId: 'w', limit: 1, leaseMs: LEASE, claimId: randomUUID() });
  expect(res.jobs).toHaveLength(1);
  return res.jobs[0]!;
}

async function sequences(): Promise<Record<string, string>> {
  const out: Record<string, string> = {};
  for (const name of ['token_seq', 'seq_next', 'seq_low']) {
    out[name] = String((await pool.query(`SELECT last_value FROM ${s}.${name}`)).rows[0]?.last_value);
  }
  return out;
}

async function obliterateAll(sc: Scope, force = true, limit = 100): Promise<number> {
  let removed = 0;
  for (let i = 0; i < 1000; i++) {
    const res = await store.obliterate(sc, { ...(force && { force: true }), limit });
    removed += res.removed;
    if (res.done) return removed;
  }
  throw new Error('obliterate never reports done');
}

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

describe('queue-level operations', () => {
  it('pg: token sequence is never reset by remove, clean, retention or forced obliterate', async () => {
    const sc = scope();
    const [a, d] = [job(), job()];
    await store.add(sc, [a, job(), job(), d]);
    let last = 0;
    for (let i = 0; i < 3; i++) {
      const claimed = await claimOne(sc);
      last = Math.max(last, claimed.token);
      expect((await store.complete(sc, { id: claimed.id, token: claimed.token, result: null })).ok).toBe(true);
    }
    const active = await claimOne(sc);
    last = Math.max(last, active.token);
    const before = await sequences();
    expect((await store.remove(sc, { id: a.id })).removed).toBe(true);
    expect(await store.clean(sc, { state: 'completed', keepLast: 1, limit: 10 })).toEqual({ removed: 1, remaining: false });
    expect(await store.clean(sc, { state: 'completed', retainExpired: true, olderThanMs: 0, limit: 10 })).toEqual({ removed: 1, remaining: false });
    expect(await obliterateAll(sc)).toBe(1);
    expect(await sequences()).toEqual(before);
    await store.add(sc, [job({ id: d.id })]);
    expect((await claimOne(sc)).token).toBeGreaterThan(last);
  });

  it('pg: forced obliterate then re-add of the same id gives a larger token and the stale worker is rejected', async () => {
    const sc = scope();
    const first = added((await store.add(sc, [job()]))[0]);
    const stale = await claimOne(sc);
    await expect(store.obliterate(sc, { limit: 10 })).rejects.toMatchObject({ code: 'QUEUE_NOT_IDLE', active: 1 });
    expect(await obliterateAll(sc)).toBe(1);
    const again = added((await store.add(sc, [job({ id: first.id })]))[0]);
    expect(again.seq).toBeGreaterThan(first.seq);
    const fresh = await claimOne(sc);
    expect(fresh.token).toBeGreaterThan(stale.token);
    expect(await store.complete(sc, { id: first.id, token: stale.token, result: null })).toEqual({ ok: false, reason: 'superseded' });
    expect((await store.get(sc, first.id))?.state).toBe('active');
  });

  it('pg: obliterate waits for in-flight adds and no job survives it', async () => {
    const sc = scope();
    await store.add(sc, [job(), job()]);
    // an add in flight: its transaction holds the queue row FOR SHARE and inserts a job before it commits
    const adder = await pool.connect();
    try {
      await adder.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      await adder.query(`SELECT obliterating FROM ${s}.queues WHERE namespace = $1 AND queue = $2 FOR SHARE`, [sc.namespace, sc.queue]);
      const call = store.obliterate(sc, { force: true, limit: 100 });
      expect(await settledWithin(call, 300)).toBe('pending');
      await adder.query(
        `INSERT INTO ${s}.jobs (namespace, queue, id, format_version, data, state, run_at, max_attempts, created_at, updated_at)
         VALUES ($1, $2, 'late', 1, '\\x00', 'waiting', clock_timestamp(), 1, clock_timestamp(), clock_timestamp())`,
        [sc.namespace, sc.queue],
      );
      await adder.query('COMMIT');
      expect(await call).toEqual({ removed: 3, done: true });
    } finally {
      adder.release();
    }
    expect(await store.get(sc, 'late')).toBeNull();
    const left = await pool.query(`SELECT count(*)::int AS n FROM ${s}.jobs WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    expect(left.rows[0].n).toBe(0);
    const queues = await pool.query(`SELECT count(*)::int AS n FROM ${s}.queues WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    expect(queues.rows[0].n).toBe(0);
  });

  it('pg: a claim waits for an obliterate that holds the queue row and then sees its marker', async () => {
    const sc = scope();
    await store.add(sc, [job()]);
    const holder = await pool.connect();
    try {
      await holder.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      await holder.query(`SELECT 1 FROM ${s}.queues WHERE namespace = $1 AND queue = $2 FOR UPDATE`, [sc.namespace, sc.queue]);
      const call = other.claim(sc, { workerId: 'w', limit: 1, leaseMs: LEASE, claimId: 'c' });
      expect(await settledWithin(call, 300)).toBe('pending');
      await holder.query(`UPDATE ${s}.queues SET obliterating = true WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
      await holder.query('COMMIT');
      await expect(call).rejects.toMatchObject({ code: 'QUEUE_OBLITERATING' });
    } finally {
      holder.release();
    }
    expect((await store.get(sc, (await store.list(sc, { state: 'waiting', offset: 0, limit: 1, order: 'asc' }))[0]!.id))?.state).toBe('waiting');
    await obliterateAll(sc, false);
  });

  it('pg: a claim racing a forced obliterate never returns a job that survives it', async () => {
    for (let round = 0; round < 10; round++) {
      const sc = scope();
      await store.add(sc, Array.from({ length: 6 }, () => job()));
      await claimOne(sc);
      const claims = Array.from({ length: 3 }, (_, k) =>
        other.claim(sc, { workerId: `w${k}`, limit: 2, leaseMs: LEASE, claimId: randomUUID() }).then(
          (r) => r.jobs,
          (e: unknown) => {
            expect((e as { code?: string }).code).toBe('QUEUE_OBLITERATING');
            return [] as JobRecord[];
          },
        ),
      );
      const [, ...got] = await Promise.all([obliterateAll(sc, true, 2), ...claims]);
      for (const j of got.flat()) expect(await store.get(sc, j.id)).toBeNull();
      const left = await pool.query(`SELECT count(*)::int AS n FROM ${s}.jobs WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
      expect(left.rows[0].n).toBe(0);
    }
  });

  it('pg: obliterate pages the jobs, keeps the marker between pages and deletes the queue row, schedules and superseded rows last', async () => {
    const sc = scope();
    const reused = job();
    await store.add(sc, [reused, job(), job()]);
    const first = await claimOne(sc);
    expect((await store.complete(sc, { id: first.id, token: first.token, result: null })).ok).toBe(true);
    await store.add(sc, [job({ id: first.id })]);
    await store.setPaused(sc, true);
    const marker = async (): Promise<unknown> =>
      (await pool.query(`SELECT obliterating FROM ${s}.queues WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue])).rows[0]?.obliterating;
    expect(await store.obliterate(sc, { limit: 2 })).toEqual({ removed: 2, done: false });
    expect(await marker()).toBe(true);
    expect(await store.obliterate(sc, { limit: 2 })).toEqual({ removed: 2, done: true });
    expect(await marker()).toBeUndefined();
    const left = await pool.query(`SELECT count(*)::int AS n FROM ${s}.jobs WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    expect(left.rows[0].n).toBe(0);
    expect(await store.isPaused(sc)).toBe(false);
    // the completed job left a tombstone when its id moved on, so a repeat of its complete still answers
    expect(await store.complete(sc, { id: first.id, token: first.token, result: null })).toMatchObject({ ok: true, repeated: true });
    expect(await store.obliterate(scope(), { limit: 1 })).toEqual({ removed: 0, done: true });
  });

  it('pg: clean deletes one page per call, its attempts by cascade, and a finished job leaves a finals tombstone', async () => {
    const sc = scope();
    await store.add(sc, [job(), job(), job()]);
    const done: JobRecord[] = [];
    for (let i = 0; i < 3; i++) {
      const c = await claimOne(sc);
      expect((await store.complete(sc, { id: c.id, token: c.token, result: null })).ok).toBe(true);
      done.push(c);
    }
    expect(await store.clean(sc, { state: 'completed', limit: 2 })).toEqual({ removed: 2, remaining: true });
    expect(await store.clean(sc, { state: 'completed', limit: 2 })).toEqual({ removed: 1, remaining: false });
    const attempts = await pool.query(`SELECT count(*)::int AS n FROM ${s}.attempts WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    expect(attempts.rows[0].n).toBe(0);
    for (const c of done) {
      expect(await store.get(sc, c.id)).toBeNull();
      expect(await store.complete(sc, { id: c.id, token: c.token, result: null })).toMatchObject({ ok: true, repeated: true });
    }
  });

  /** Completes `n` jobs of `sc`, the i-th finished `agesMs[i]` ago, and returns their ids in that order. */
  async function finishedAgo(sc: Scope, agesMs: number[]): Promise<string[]> {
    const ids: string[] = [];
    for (const age of agesMs) {
      added((await store.add(sc, [job()]))[0]);
      const c = await claimOne(sc);
      expect((await store.complete(sc, { id: c.id, token: c.token, result: null })).ok).toBe(true);
      await pool.query(
        `UPDATE ${s}.jobs SET finished_at = clock_timestamp() - make_interval(secs => $4::float8 / 1000)
         WHERE namespace = $1 AND queue = $2 AND id = $3`,
        [sc.namespace, sc.queue, c.id, age],
      );
      ids.push(c.id);
    }
    return ids;
  }

  it('pg: clean: an age clean never deletes a job finished inside the threshold', async () => {
    const sc = scope();
    const [old, fresh] = await finishedAgo(sc, [2 * 3_600_000, 60_000]);
    expect(await store.clean(sc, { state: 'completed', olderThanMs: 3_600_000, limit: 10 })).toEqual({ removed: 1, remaining: false });
    expect(await store.get(sc, old!)).toBeNull();
    expect(await store.get(sc, fresh!)).not.toBeNull();
    expect(await store.clean(sc, { state: 'completed', olderThanMs: 3_600_000, limit: 10 })).toEqual({ removed: 0, remaining: false });
  });

  it('pg: clean: a keepLast clean keeps the newest jobs', async () => {
    const sc = scope();
    const ids = await finishedAgo(sc, [40_000, 10_000, 30_000, 20_000]);
    expect(await store.clean(sc, { state: 'completed', keepLast: 2, limit: 10 })).toEqual({ removed: 2, remaining: false });
    const left = await Promise.all(ids.map(async (id) => (await store.get(sc, id)) !== null));
    expect(left).toEqual([false, true, false, true]);
    expect(await store.clean(sc, { state: 'completed', keepLast: 2, limit: 10 })).toEqual({ removed: 0, remaining: false });
    // a page smaller than the excess deletes the oldest first
    await finishedAgo(sc, [50_000, 45_000]);
    expect(await store.clean(sc, { state: 'completed', keepLast: 2, limit: 1 })).toEqual({ removed: 1, remaining: true });
    expect(await store.clean(sc, { state: 'completed', keepLast: 2, limit: 1 })).toEqual({ removed: 1, remaining: false });
    expect((await Promise.all(ids.map(async (id) => (await store.get(sc, id)) !== null)))).toEqual([false, true, false, true]);
    // a row with no finished_at is never picked, so a drain loop is not stuck on it
    await pool.query(`UPDATE ${s}.jobs SET finished_at = NULL WHERE namespace = $1 AND queue = $2 AND id = $3`, [sc.namespace, sc.queue, ids[1]]);
    expect(await store.clean(sc, { state: 'completed', keepLast: 0, limit: 10 })).toEqual({ removed: 1, remaining: false });
    expect(await store.clean(sc, { state: 'completed', keepLast: 0, limit: 10 })).toEqual({ removed: 0, remaining: false });
  });

  /**
   * Runs `clean` with its statement held, after its snapshot and before it locks its rows, on an advisory lock this test
   * holds; meanwhile `id` is finished again (finished_at set to now) and committed, then the clean goes on.
   */
  async function cleanWhileRefinished(sc: Scope, req: Parameters<PostgresStore['clean']>[1], id: string) {
    const key = Math.floor(Math.random() * 1_000_000_000);
    const holder = await pool.connect();
    const query = pool.query.bind(pool) as (text: string, params?: unknown[]) => Promise<pg.QueryResult>;
    // the gate goes into the statement clock's CTE (clockCte in src/sql/clock.ts), read after the snapshot, before the lock
    const spy = vi.spyOn(pool, 'query').mockImplementation(((text: string, params?: unknown[]) =>
      query(
        text.includes('sib AS MATERIALIZED')
          ? text.replace('SELECT clock_timestamp() AS t)', `SELECT clock_timestamp() AS t FROM (SELECT pg_advisory_xact_lock(${key})) g)`)
          : text,
        params,
      )) as never);
    try {
      await holder.query('SELECT pg_advisory_lock($1)', [key]);
      const cleaning = store.clean(sc, req);
      await vi.waitFor(async () => {
        const waiting = await query(`SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND objid = $1`, [key]);
        expect(waiting.rowCount).toBe(1);
      });
      await query(`UPDATE ${s}.jobs SET finished_at = clock_timestamp() WHERE namespace = $1 AND queue = $2 AND id = $3`, [sc.namespace, sc.queue, id]);
      await holder.query('SELECT pg_advisory_unlock($1)', [key]);
      return await cleaning;
    } finally {
      spy.mockRestore();
      holder.release();
    }
  }

  it('pg: clean: a job finished again after the pick is not deleted by an age clean', async () => {
    const sc = scope();
    const [id] = await finishedAgo(sc, [2 * 3_600_000]);
    expect(await cleanWhileRefinished(sc, { state: 'completed', olderThanMs: 3_600_000, limit: 10 }, id!)).toEqual({ removed: 0, remaining: false });
    expect(await store.get(sc, id!)).not.toBeNull();
  });

  it('pg: clean: a job finished again after the pick is not deleted by a keepLast clean', async () => {
    const sc = scope();
    const [oldest, ...rest] = await finishedAgo(sc, [30_000, 20_000, 10_000]);
    expect(await cleanWhileRefinished(sc, { state: 'completed', keepLast: 2, limit: 10 }, oldest!)).toEqual({ removed: 0, remaining: false });
    for (const id of [oldest!, ...rest]) expect(await store.get(sc, id)).not.toBeNull();
  });

  it('pg: redrive clears the dead letter, retain_until and first_run_at, keeps last_error and the token', async () => {
    const sc = scope();
    const j = job({ maxAttempts: 1 });
    await store.add(sc, [j]);
    const c = await claimOne(sc);
    expect((await store.fail(sc, { id: j.id, token: c.token, error: 'boom', deadLetter: { keepMs: 60_000 } })).ok).toBe(true);
    const out = await store.redrive(sc, { ids: [j.id], delayMs: 5000, limit: 1 });
    expect(out).toEqual([{ id: j.id, status: 'redriven', state: 'delayed', viaDeadLetter: true }]);
    const row = (await pool.query(
      `SELECT state, dead_letter_at, dead_letter_reason, retain_until, first_run_at, finished_at, redrive_count, attempt, token
       FROM ${s}.jobs WHERE namespace = $1 AND queue = $2 AND id = $3`,
      [sc.namespace, sc.queue, j.id],
    )).rows[0];
    expect(row).toMatchObject({ state: 'delayed', dead_letter_at: null, dead_letter_reason: null, retain_until: null, first_run_at: null, finished_at: null, redrive_count: 1, attempt: 0 });
    expect(Number(row.token)).toBe(c.token);
    expect((await store.get(sc, j.id))?.lastError).toBe('boom');
  });

  it('pg: getAttempts reads a superseded job by its history key, and redrive by that key is skipped duplicate-id', async () => {
    const sc = scope();
    const j = job({ maxAttempts: 1 });
    await store.add(sc, [j]);
    const c = await claimOne(sc);
    expect((await store.fail(sc, { id: j.id, token: c.token, error: 'e', deadLetter: {} })).ok).toBe(true);
    await store.add(sc, [job({ id: j.id })]);
    const key = `${j.id}#${c.seq}`;
    const page = await store.getAttempts(sc, { id: key });
    expect(page.attempts.map((a) => [a.jobId, a.token, a.outcome])).toEqual([[j.id, c.token, 'failed']]);
    expect(page).toMatchObject({ truncated: 0, nextCursor: null });
    expect((await store.getAttempts(sc, { id: j.id })).attempts).toEqual([]);
    expect(await store.redrive(sc, { ids: [key, `${j.id}#999999`], limit: 2 })).toEqual([
      { id: key, status: 'skipped', reason: 'duplicate-id' },
      { id: `${j.id}#999999`, status: 'skipped', reason: 'not-found' },
    ]);
  });

  it('pg: queue operations send schema-qualified statements on the statement clock', async () => {
    const sc = scope();
    await store.add(sc, [job()]);
    const spy = vi.spyOn(pg.Client.prototype, 'query');
    try {
      await store.getAttempts(sc, { id: 'x' });
      await store.redrive(sc, { filter: {}, limit: 5 });
      await store.clean(sc, { state: 'completed', keepLast: 1, limit: 5 });
      await store.obliterate(sc, { limit: 5 });
      const texts = spy.mock.calls.map((call) => (typeof call[0] === 'string' ? call[0] : (call[0] as { text?: string }).text ?? ''));
      expect(texts.length).toBeGreaterThan(0);
      for (const text of texts) {
        expect(text).not.toMatch(/\bnow\(\)|SET LOCAL|search_path/i);
        if (/\bjobs\b/.test(text)) expect(text).toContain(`${s}.jobs`);
        if (/^BEGIN/.test(text)) expect(text).toBe('BEGIN ISOLATION LEVEL READ COMMITTED');
      }
    } finally {
      spy.mockRestore();
    }
  });
});
