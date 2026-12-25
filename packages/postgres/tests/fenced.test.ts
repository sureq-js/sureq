import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { QueueObliteratingError, StoreRequestError } from '@sureq/core';
import type { ClaimRequest, JobRecord, NewJob, Scope } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { epochMs } from '../src/sql/clock.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { DDL, recordSql } from './helpers/record.js';

let url: string;
let pool: pg.Pool;
let schema: string;
let s: string;
/** The test clock of `store`, in epoch ms. */
let time = 1_700_000_000_000;
let store: PostgresStore;
const FINALS_TTL = 60_000;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('fenced');
  s = `"${schema}"`;
  await migrate({ pool, schema });
  store = new PostgresStore({ connectionString: url, schema, listen: false, wakeCoalesceMs: 0, finalsTtlMs: FINALS_TTL, ...({ clock: () => time } as object) });
  await store.open();
});

afterAll(async () => {
  try {
    await store.close();
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const scope = (): Scope => ({ namespace: `ns-${randomUUID()}`, queue: 'q' });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3, ...over });
const claimReq = (over: Partial<ClaimRequest> = {}): ClaimRequest => ({ workerId: 'w1', limit: 1, leaseMs: 30_000, claimId: randomUUID(), ...over });
const keep = { refundAttempt: false, handlerStarted: true } as const;

/** Adds one job and claims it. */
async function claimed(sc: Scope, over: Partial<NewJob> = {}, req: Partial<ClaimRequest> = {}, st = store): Promise<JobRecord> {
  const [o] = await st.add(sc, [job(over)]);
  expect(o?.status).toBe('added');
  const res = await st.claim(sc, claimReq(req));
  expect(res.jobs).toHaveLength(1);
  return res.jobs[0]!;
}

async function row(seq: number): Promise<Record<string, unknown>> {
  const { rows } = await pool.query(
    `SELECT state, rev::int, token::int, attempt, lease_owner, lease_held, singleton_held, snooze_count, dead_letter_reason,
       convert_from(substring(keep from 2), 'UTF8') AS keep, ${epochMs('dead_letter_at')}::float8 AS dead_letter_at,
       ${epochMs('retain_until')}::float8 AS retain_until, ${epochMs('first_run_at')}::float8 AS first_run_at,
       ${epochMs('updated_at')}::float8 AS updated_at, ${epochMs('run_at')}::float8 AS run_at, final_kind, final_state
     FROM ${s}.jobs WHERE seq = $1`,
    [seq],
  );
  return rows[0] ?? {};
}

async function attempts(seq: number): Promise<Record<string, unknown>[]> {
  const { rows } = await pool.query(
    `SELECT token::int, outcome, ended_by, reason, paused_ms::int, worker_id, batch_id, held_ms::int,
       ${epochMs('last_renew_at')}::float8 AS last_renew_at, ${epochMs('finished_at')}::float8 AS finished_at
     FROM ${s}.attempts WHERE job_seq = $1 ORDER BY token`,
    [seq],
  );
  return rows;
}

describe('fenced writes', () => {
  it('pg: fenced complete rejects stale token, expired lease and non-active job with the right reason', async () => {
    const sc = scope();
    const a = await claimed(sc);
    expect(await store.release(sc, { id: a.id, token: a.token, ...keep })).toMatchObject({ ok: true, state: 'waiting' });
    const a2 = (await store.claim(sc, claimReq())).jobs[0]!;
    const before = await row(a.seq);
    expect(await store.complete(sc, { id: a.id, token: a.token, result: null })).toEqual({ ok: false, reason: 'superseded' });
    expect(await store.complete(sc, { id: a.id, token: a2.token + 1000, result: null })).toEqual({ ok: false, reason: 'not-active' });
    time += 30_000;
    expect(await store.complete(sc, { id: a.id, token: a2.token, result: null })).toEqual({ ok: false, reason: 'expired' });
    expect(await store.renew(sc, { id: a.id, token: a2.token, leaseMs: 1000 })).toEqual({ ok: false, reason: 'expired' });
    expect(await store.setProgress(sc, { id: a.id, token: a2.token, progress: 'p' })).toEqual({ ok: false, reason: 'expired' });
    expect(await row(a.seq)).toEqual(before);
    const b = await claimed(sc);
    await store.cancel(sc, { id: b.id });
    const cancelled = await row(b.seq);
    expect(await store.fail(sc, { id: b.id, token: b.token, error: 'e' })).toEqual({ ok: false, reason: 'not-active' });
    expect(await store.release(sc, { id: b.id, token: b.token, ...keep })).toEqual({ ok: false, reason: 'not-active' });
    expect(await store.complete(sc, { id: 'missing', token: 1, result: null })).toEqual({ ok: false, reason: 'not-active' });
    expect(await row(b.seq)).toEqual(cancelled);
  });

  it('pg: repeated complete, fail and release with the same token return the original outcome with repeated true', async () => {
    const sc = scope();
    const c = await claimed(sc);
    expect(await store.complete(sc, { id: c.id, token: c.token, result: 'r' })).toEqual({ ok: true, now: time });
    const done = await row(c.seq);
    time += 10;
    expect(await store.complete(sc, { id: c.id, token: c.token, result: 'other' })).toEqual({ ok: true, now: time, repeated: true });
    expect(await row(c.seq)).toEqual(done);
    // a fail of the same token is not the same write
    expect(await store.fail(sc, { id: c.id, token: c.token, error: 'e' })).toEqual({ ok: false, reason: 'not-active' });

    const f = await claimed(sc);
    const first = await store.fail(sc, { id: f.id, token: f.token, error: 'e', retryInMs: 5000 });
    expect(first).toEqual({ ok: true, state: 'delayed', runAt: time + 5000, now: time });
    const failed = await row(f.seq);
    time += 10;
    expect(await store.fail(sc, { id: f.id, token: f.token, error: 'e' })).toEqual({ ok: true, state: 'delayed', runAt: time + 4990, now: time, repeated: true });
    expect(await row(f.seq)).toEqual(failed);

    const r = await claimed(sc);
    const rel = await store.release(sc, { id: r.id, token: r.token, delayMs: 2000, ...keep });
    expect(rel).toEqual({ ok: true, state: 'delayed', runAt: time + 2000, now: time });
    const released = await row(r.seq);
    time += 10;
    expect(await store.release(sc, { id: r.id, token: r.token, delayMs: 9, ...keep })).toEqual({ ...rel, now: time, repeated: true });
    expect(await row(r.seq)).toEqual(released);

    // the tombstone answers once the job is deleted, and a fail into the dead letter path keeps its own outcome
    const d = await claimed(sc);
    expect(await store.complete(sc, { id: d.id, token: d.token, result: null, retention: { discard: true } })).toEqual({ ok: true, now: time });
    expect(await store.get(sc, d.id)).toBeNull();
    const { rows } = await pool.query(
      `SELECT kind, outcome, ${epochMs('expires_at')}::float8 AS expires_at FROM ${s}.finals WHERE namespace = $1 AND id = $2`,
      [sc.namespace, d.id],
    );
    expect(rows).toEqual([{ kind: 'complete', outcome: { state: 'completed' }, expires_at: time + FINALS_TTL }]);
    expect(await store.complete(sc, { id: d.id, token: d.token, result: null })).toEqual({ ok: true, now: time, repeated: true });
    expect(await store.release(sc, { id: d.id, token: d.token, ...keep })).toEqual({ ok: false, reason: 'not-active' });
    time += FINALS_TTL;
    expect(await store.complete(sc, { id: d.id, token: d.token, result: null })).toEqual({ ok: false, reason: 'not-active' });
  });

  it('pg: a statement that waited on a row lock judges the lease at statement time, not transaction start', async () => {
    const real = new PostgresStore({ connectionString: url, schema, listen: false });
    await real.open();
    const blocker = new pg.Client({ connectionString: url });
    await blocker.connect();
    try {
      const sc = scope();
      for (const expire of [true, false]) {
        const j = await claimed(sc, {}, { leaseMs: 1500 }, real);
        await blocker.query('BEGIN');
        await blocker.query(`SELECT 1 FROM ${s}.jobs WHERE seq = $1 FOR UPDATE`, [j.seq]);
        const done = real.complete(sc, { id: j.id, token: j.token, result: null });
        done.catch(() => {});
        // the complete is queued behind the lock
        for (let i = 0; ; i++) {
          const { rows } = await pool.query(
            `SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE OF lk%' AND datname = current_database()`,
          );
          if (rows.length > 0) break;
          if (i > 100) throw new Error('the complete never waited on the row lock');
          await sleep(20);
        }
        if (expire) await sleep(1700);
        await blocker.query('COMMIT');
        const res = await done;
        if (expire) {
          // the lease ran out while the statement waited: it is judged after the wait
          expect(res).toEqual({ ok: false, reason: 'expired' });
          expect((await row(j.seq))['state']).toBe('active');
          await real.cancel(sc, { id: j.id });
        } else {
          expect(res.ok).toBe(true);
        }
      }
    } finally {
      await blocker.end();
      await real.close();
    }
  });

  it('pg: closing an attempt with no row upserts it', async () => {
    const sc = scope();
    const c = await claimed(sc, {}, { history: false });
    const f = await claimed(sc, {}, { history: false });
    const r = await claimed(sc, {}, { history: false });
    expect(await attempts(c.seq)).toEqual([]);
    time += 100;
    await store.complete(sc, { id: c.id, token: c.token, result: null, history: { pausedMs: 7 } });
    await store.fail(sc, { id: f.id, token: f.token, error: 'e' });
    await store.release(sc, { id: r.id, token: r.token, refundAttempt: true, handlerStarted: false, reason: 'gate' });
    expect(await attempts(c.seq)).toEqual([
      expect.objectContaining({ token: c.token, outcome: 'completed', ended_by: 'worker', worker_id: 'w1', paused_ms: 7, finished_at: time }),
    ]);
    expect(await attempts(f.seq)).toEqual([expect.objectContaining({ token: f.token, outcome: 'failed', ended_by: 'worker' })]);
    expect(await attempts(r.seq)).toEqual([expect.objectContaining({ token: r.token, outcome: 'released', ended_by: 'shutdown', reason: 'gate' })]);
    // an open row is closed in place; history false writes nothing
    const s2 = scope();
    const o = await claimed(s2);
    await store.complete(s2, { id: o.id, token: o.token, result: null, history: false });
    expect(await attempts(o.seq)).toEqual([expect.objectContaining({ outcome: 'running' })]);
    const p = await claimed(s2);
    await store.release(s2, { id: p.id, token: p.token, ...keep, reason: 'snooze', history: { pausedMs: 3 } });
    expect(await attempts(p.seq)).toEqual([expect.objectContaining({ outcome: 'released', reason: 'snooze', paused_ms: 3 })]);
  });

  it('pg: fail writes dead letter, retain_until and keep', async () => {
    const sc = scope();
    const a = await claimed(sc, { keep: 'k1', maxAttempts: 1 });
    expect(await store.fail(sc, { id: a.id, token: a.token, error: 'e', retryInMs: 10, deadLetter: { reason: 'unrecoverable', keepMs: 5000 }, retention: { retainMs: 9 } }))
      .toEqual({ ok: true, state: 'failed', now: time });
    expect(await row(a.seq)).toMatchObject({ state: 'failed', dead_letter_at: time, dead_letter_reason: 'unrecoverable', retain_until: time + 5000, keep: 'k1', final_kind: 'fail', final_state: 'failed' });
    const b = await claimed(sc);
    await store.fail(sc, { id: b.id, token: b.token, error: 'e', retention: { discard: true } });
    expect(await row(b.seq)).toMatchObject({ dead_letter_reason: 'legacy', retain_until: null });
    const c = await claimed(sc);
    await store.fail(sc, { id: c.id, token: c.token, error: 'e', deadLetter: {} });
    expect(await row(c.seq)).toMatchObject({ dead_letter_reason: 'exhausted', retain_until: null });
    const d = await claimed(sc);
    await store.fail(sc, { id: d.id, token: d.token, error: 'e', deadLetter: false, retention: { retainMs: 700 } });
    expect(await row(d.seq)).toMatchObject({ dead_letter_at: null, dead_letter_reason: null, retain_until: time + 700 });
    const e = await claimed(sc);
    expect(await store.fail(sc, { id: e.id, token: e.token, error: 'e', deadLetter: false, retention: { discard: true } })).toMatchObject({ ok: true, state: 'failed' });
    expect(await row(e.seq)).toEqual({});
    expect(await store.fail(sc, { id: e.id, token: e.token, error: 'e' })).toEqual({ ok: true, state: 'failed', now: time, repeated: true });
    // a retry of 0 ms is claimable at once and is still reported as delayed
    const z = await claimed(sc);
    expect(await store.fail(sc, { id: z.id, token: z.token, error: 'e', retryInMs: 0 })).toEqual({ ok: true, state: 'delayed', runAt: time, now: time });
    expect(await row(z.seq)).toMatchObject({ state: 'waiting', run_at: time, final_state: 'delayed' });
    expect((await store.get(sc, z.id))?.state).toBe('waiting');
    // out-of-range durations write nothing
    const big = await claimed(sc);
    const was = await row(big.seq);
    await expect(store.fail(sc, { id: big.id, token: big.token, error: 'e', retryInMs: Number.MAX_SAFE_INTEGER })).rejects.toBeInstanceOf(StoreRequestError);
    await expect(store.fail(sc, { id: big.id, token: big.token, error: 'e', deadLetter: { keepMs: Number.MAX_SAFE_INTEGER } })).rejects.toBeInstanceOf(StoreRequestError);
    await expect(store.complete(sc, { id: big.id, token: big.token, result: null, retention: { retainMs: Number.MAX_SAFE_INTEGER } })).rejects.toBeInstanceOf(StoreRequestError);
    await expect(store.release(sc, { id: big.id, token: big.token, delayMs: Number.MAX_SAFE_INTEGER, ...keep })).rejects.toBeInstanceOf(StoreRequestError);
    await expect(store.renew(sc, { id: big.id, token: big.token, leaseMs: Number.MAX_SAFE_INTEGER })).rejects.toBeInstanceOf(StoreRequestError);
    expect(await row(big.seq)).toEqual(was);
  });

  it('pg: renew and setProgress do not change updated_at; setProgress is a HOT update', async () => {
    const own = new pg.Pool({ connectionString: url, max: 1 });
    const st = new PostgresStore({ pool: own, schema, listen: false, ...({ clock: () => time } as object) });
    await st.open();
    try {
      const sc = scope();
      const j = await claimed(sc, {}, {}, st);
      const before = await row(j.seq);
      const hot = async (): Promise<number> => {
        // the store's one backend flushes its counters when its next statement ends
        await own.query('SELECT pg_stat_force_next_flush()');
        const { rows } = await own.query(`SELECT n_tup_hot_upd::int AS n FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = 'jobs'`, [schema]);
        return rows[0].n as number;
      };
      const hot0 = await hot();
      time += 500;
      expect(await st.setProgress(sc, { id: j.id, token: j.token, progress: '50%' })).toEqual({ ok: true, now: time });
      expect(await st.setProgress(sc, { id: j.id, token: j.token, progress: 'b', field: 'batchProgress' })).toEqual({ ok: true, now: time });
      await own.query('SELECT 1');
      expect(await hot()).toBeGreaterThanOrEqual(hot0 + 2);
      expect(await st.renew(sc, { id: j.id, token: j.token, leaseMs: 1000 })).toEqual({ ok: true, expiresAt: time + 1000, now: time });
      const after = await row(j.seq);
      expect(after['updated_at']).toBe(before['updated_at']);
      expect(after['rev']).toBe((before['rev'] as number) + 3);
      const rec = await st.get(sc, j.id);
      expect(rec?.progress).toEqual({ value: '50%', updatedAt: time });
      expect(rec?.batchProgress).toEqual({ value: 'b', updatedAt: time });
      expect(rec?.lease?.expiresAt).toBe(time + 1000);
    } finally {
      await st.close();
      await own.end();
    }
  });

  it('renew: started clears the hold, sets the first run once and notes the batch on the attempt row', async () => {
    const sc = scope();
    const j = await claimed(sc, {}, { hold: true });
    expect(await row(j.seq)).toMatchObject({ lease_held: true, first_run_at: null });
    time += 40;
    await store.renew(sc, { id: j.id, token: j.token, leaseMs: 5000, started: true, batchId: 'b1' });
    expect(await row(j.seq)).toMatchObject({ lease_held: false, first_run_at: time });
    expect(await attempts(j.seq)).toEqual([expect.objectContaining({ batch_id: 'b1', held_ms: 40, last_renew_at: time })]);
    time += 10;
    await store.renew(sc, { id: j.id, token: j.token, leaseMs: 5000, started: true });
    expect(await row(j.seq)).toMatchObject({ first_run_at: time - 10 });
    expect((await store.get(sc, j.id))?.lease?.held).toBeUndefined();
  });

  it('release: reasons, snooze count, refund and the first run of a job given back before it ran', async () => {
    const sc = scope();
    const j = await claimed(sc, {}, { hold: true });
    await store.renew(sc, { id: j.id, token: j.token, leaseMs: 5000, started: true });
    expect((await row(j.seq))['first_run_at']).toBe(time);
    // a handler that never ran, refunded back to attempt 0: the job has not run yet
    await store.release(sc, { id: j.id, token: j.token, refundAttempt: true, handlerStarted: false, reason: 'pause' });
    expect(await row(j.seq)).toMatchObject({ state: 'waiting', attempt: 0, first_run_at: null, snooze_count: 0, lease_owner: null });
    const k = (await store.claim(sc, claimReq())).jobs[0]!;
    await store.release(sc, { id: k.id, token: k.token, refundAttempt: true, handlerStarted: true, reason: 'snooze', delayMs: 100 });
    expect(await row(k.seq)).toMatchObject({ state: 'delayed', attempt: 0, snooze_count: 1, run_at: time + 100 });
    expect((await row(k.seq))['first_run_at']).not.toBeNull();
    time += 100;
    const m = (await store.claim(sc, claimReq())).jobs[0]!;
    await store.release(sc, { id: m.id, token: m.token, ...keep, reason: 'rate-limit' });
    expect(await row(m.seq)).toMatchObject({ attempt: 1, snooze_count: 1 });
    await expect(store.release(sc, { id: m.id, token: m.token, ...keep, reason: 'park' as never })).rejects.toBeInstanceOf(StoreRequestError);
    await expect(store.release(sc, { id: m.id, token: m.token, refundAttempt: true } as never)).rejects.toBeInstanceOf(StoreRequestError);
  });

  it('release: a job given back takes its singleton key again when it is free, else goes back without it', async () => {
    const sc = scope();
    const a = await claimed(sc, { singletonKey: 'k' });
    const [o] = await store.add(sc, [job({ singletonKey: 'k' })]);
    expect(o?.status).toBe('added');
    const other = (o as { job: JobRecord }).job;
    expect(other.singletonHeld).toBe(true);
    await store.release(sc, { id: a.id, token: a.token, ...keep });
    expect(await row(a.seq)).toMatchObject({ state: 'waiting', singleton_held: false });
    const sc2 = scope();
    const z = await claimed(sc2, { singletonKey: 'z' });
    expect(await row(z.seq)).toMatchObject({ singleton_held: false });
    await store.fail(sc2, { id: z.id, token: z.token, error: 'e', retryInMs: 10 });
    expect(await row(z.seq)).toMatchObject({ state: 'delayed', singleton_held: true });
  });

  it('fenced: statements are single, schema-qualified and use no DDL, SET LOCAL, BEGIN or now()', async () => {
    const sc = scope();
    const j = await claimed(sc);
    const { sql } = await recordSql(async () => {
      await store.renew(sc, { id: j.id, token: j.token, leaseMs: 1000 });
      await store.setProgress(sc, { id: j.id, token: j.token, progress: 'x' });
      await store.complete(sc, { id: j.id, token: j.token, result: null });
    });
    expect(sql).toHaveLength(3);
    for (const text of sql) {
      expect(text).not.toMatch(DDL);
      expect(text).not.toMatch(/SET LOCAL|\bBEGIN\b|\bnow\(\)|pg_notify|search_path/i);
      expect(text).toContain(`${s}.jobs`);
    }
  });

  it('fenced: request checks, and an obliterating queue refuses setProgress and a started renew', async () => {
    const sc = scope();
    const j = await claimed(sc);
    const bad = [
      store.complete(sc, { id: j.id, token: -1, result: null }),
      store.complete(sc, { id: j.id, token: j.token, result: null, extra: 1 } as never),
      store.fail(sc, { id: j.id, token: j.token, error: null } as never),
      store.fail(sc, { id: j.id, token: j.token, error: 'e', deadLetter: { reason: 'crashLimit' } } as never),
      store.renew(sc, { id: j.id, token: j.token, leaseMs: 0 }),
      store.renew(sc, { id: j.id, token: j.token, leaseMs: 10, batchId: 'b' }),
      store.setProgress(sc, { id: j.id, token: j.token, progress: 'p', field: 'other' } as never),
      store.complete(sc, { id: j.id, token: j.token, result: null, retention: { discard: true, retainMs: 1 } } as never),
      store.complete({ namespace: '', queue: 'q' }, { id: j.id, token: j.token, result: null }),
    ];
    for (const p of bad) await expect(p).rejects.toBeInstanceOf(StoreRequestError);
    const before = await row(j.seq);
    await pool.query(`UPDATE ${s}.queues SET obliterating = true WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    await expect(store.setProgress(sc, { id: j.id, token: j.token, progress: 'p' })).rejects.toBeInstanceOf(QueueObliteratingError);
    await expect(store.renew(sc, { id: j.id, token: j.token, leaseMs: 10, started: true })).rejects.toBeInstanceOf(QueueObliteratingError);
    expect(await row(j.seq)).toEqual(before);
    expect((await store.renew(sc, { id: j.id, token: j.token, leaseMs: 10 })).ok).toBe(true);
    expect((await store.complete(sc, { id: j.id, token: j.token, result: null })).ok).toBe(true);
  });

  it('pg: release with history false gives the job back and writes no attempt row', async () => {
    const sc = scope();
    for (const over of [{}, { delayMs: 1000 }, { reason: 'shutdown' }] as const) {
      const j = await claimed(sc, {}, { history: false });
      expect(await store.release(sc, { id: j.id, token: j.token, ...keep, history: false, ...over })).toMatchObject({ ok: true, state: 'delayMs' in over ? 'delayed' : 'waiting' });
      expect(await attempts(j.seq)).toEqual([]);
      await store.remove(sc, { id: j.id });
    }
  });
});
