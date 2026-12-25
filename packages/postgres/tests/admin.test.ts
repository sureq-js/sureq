import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { StoreRequestError } from '@sureq/core';
import type { AddOutcome, JobRecord, JobState, NewJob, Scope } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { epochMs } from '../src/sql/clock.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { DDL, recordSql } from './helpers/record.js';

const TTL = 60_000;
let url: string;
let pool: pg.Pool;
let schema: string;
let s: string;
/** The test clock of `store`, in epoch ms. */
let time = 1_700_000_000_000;
let store: PostgresStore;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('admin');
  s = `"${schema}"`;
  await migrate({ pool, schema });
  // every add sends its own wake in its own statement, so no trailing wake lands in a recorded call
  store = new PostgresStore({ connectionString: url, schema, listen: false, wakeCoalesceMs: 0, finalsTtlMs: TTL, ...({ clock: () => time } as object) });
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

function added(o: AddOutcome | undefined): JobRecord {
  expect(o?.status).toBe('added');
  return (o as { job: JobRecord }).job;
}

async function one(sc: Scope, over: Partial<NewJob> = {}): Promise<JobRecord> {
  return added((await store.add(sc, [job(over)]))[0]);
}

const at = (ms: number): string => `to_timestamp(${ms} / 1000.0)`;

/** Moves a job by hand, standing in for the writes that claim and the finishing writes make. */
async function setRow(sc: Scope, id: string, sql: string): Promise<void> {
  await pool.query(`UPDATE ${s}.jobs SET ${sql} WHERE namespace = $1 AND queue = $2 AND id = $3 AND NOT superseded`, [sc.namespace, sc.queue, id]);
}

const finish = (state: 'completed' | 'failed' | 'cancelled', finishedAt = time): string =>
  `state = '${state}', singleton_held = false, finished_at = ${at(finishedAt)}, rev = rev + 1`;
const dead = (): string => `${finish('failed')}, dead_letter_at = ${at(time)}, dead_letter_reason = 'exhausted'`;

/** A claimed job: active under token 7, leased by w1, started now. */
async function activate(sc: Scope, id: string): Promise<void> {
  await setRow(sc, id, `state = 'active', token = 7, attempt = 1, lease_owner = 'w1', lease_expires_at = ${at(time + 30_000)},
    lease_claim_id = 'c1', worker_id = 'w1', started_at = ${at(time)}, first_run_at = ${at(time)}, rev = rev + 1`);
}

async function attemptRow(rec: JobRecord, token: number, outcome: string): Promise<void> {
  await pool.query(
    `INSERT INTO ${s}.attempts (job_seq, token, namespace, queue, job_id, format_version, attempt, cycle, worker_id, started_at,
       finished_at, wait_ms, outcome, last_renew_at)
     VALUES ($1, $2::bigint, $3, $4, $5, 1, $2::int, 0, 'w1', ${at(time - 1000)}, ${outcome === 'running' ? 'NULL' : at(time - 500)}, 0, $6, ${at(time - 1000)})`,
    [rec.seq, token, rec.namespace, rec.queue, rec.id, outcome],
  );
}

async function attempts(seq: number): Promise<Record<string, unknown>[]> {
  const { rows } = await pool.query(
    `SELECT token::int, outcome, ended_by, duration_ms::int, paused_ms::int, worker_id FROM ${s}.attempts WHERE job_seq = $1 ORDER BY token`,
    [seq],
  );
  return rows;
}

async function row(seq: number): Promise<Record<string, unknown> | undefined> {
  const { rows } = await pool.query(
    `SELECT id, state, superseded, singleton_held, cancel_reason, lease_owner, rev::int, attempts_truncated,
       ${epochMs('finished_at')} AS finished_at, ${epochMs('retain_until')} AS retain_until FROM ${s}.jobs WHERE seq = $1`,
    [seq],
  );
  return rows[0];
}

async function finals(sc: Scope, id: string): Promise<Record<string, unknown>[]> {
  const { rows } = await pool.query(
    `SELECT token::int, kind, seq::int, outcome, ${epochMs('expires_at')} AS expires_at FROM ${s}.finals WHERE namespace = $1 AND queue = $2 AND id = $3`,
    [sc.namespace, sc.queue, id],
  );
  return rows;
}

/** A dead letter whose id a newer job took: it lives on as `id#seq`. */
async function supersededDeadLetter(sc: Scope): Promise<{ old: JobRecord; next: JobRecord; key: string }> {
  const old = await one(sc, { name: 'dl' });
  await setRow(sc, old.id, dead());
  const next = await one(sc, { id: old.id, name: 'dl' });
  return { old, next, key: `${old.id}#${old.seq}` };
}

async function rejects(p: Promise<unknown>): Promise<void> {
  await expect(p).rejects.toBeInstanceOf(StoreRequestError);
}

describe('cancel', () => {
  it('cancel: waiting, delayed and due delayed jobs become cancelled and free their id and key', async () => {
    const sc = scope();
    const w = await one(sc, { singletonKey: 'k' });
    const d = await one(sc, { delayMs: 5000 });
    const due = await one(sc, { delayMs: 1000 });
    time += 1000;
    expect(await store.cancel(sc, { id: w.id })).toEqual({ ok: true, previousState: 'waiting' });
    expect(await store.cancel(sc, { id: d.id })).toEqual({ ok: true, previousState: 'delayed' });
    expect(await store.cancel(sc, { id: due.id })).toEqual({ ok: true, previousState: 'waiting' });
    expect(await row(w.seq)).toMatchObject({ state: 'cancelled', cancel_reason: 'user', singleton_held: false, rev: 2, finished_at: String(time), retain_until: null });
    const rec = (await store.get(sc, w.id))!;
    expect([rec.state, rec.cancelReason, rec.finishedAt, rec.rev]).toEqual(['cancelled', 'user', time, 2]);
    expect(added((await store.add(sc, [job({ singletonKey: 'k' })]))[0]).singletonHeld).toBe(true);
    expect(added((await store.add(sc, [job({ id: w.id })]))[0]).seq).toBeGreaterThan(w.seq);
  });

  it('cancel: a finished job is already-terminal with its state; an unknown id is not-found', async () => {
    const sc = scope();
    const a = await one(sc);
    await setRow(sc, a.id, finish('completed'));
    expect(await store.cancel(sc, { id: a.id })).toEqual({ ok: false, reason: 'already-terminal', state: 'completed' });
    expect(await store.cancel(sc, { id: 'missing' })).toEqual({ ok: false, reason: 'not-found' });
    // a superseded record is not the job of its id, nor reachable by its history key
    const { old, key } = await supersededDeadLetter(sc);
    expect(await store.cancel(sc, { id: key })).toEqual({ ok: false, reason: 'not-found' });
    expect(await store.cancel(sc, { id: old.id })).toEqual({ ok: true, previousState: 'waiting' });
  });

  it('cancel: an active job loses its lease; without history only its open attempt row is closed', async () => {
    const sc = scope();
    const a = await one(sc);
    await activate(sc, a.id);
    await attemptRow(a, 7, 'running');
    time += 250;
    expect(await store.cancel(sc, { id: a.id })).toEqual({ ok: true, previousState: 'active' });
    const rec = (await store.get(sc, a.id))!;
    expect([rec.state, rec.lease, rec.token]).toEqual(['cancelled', null, 7]);
    expect(await attempts(a.seq)).toEqual([{ token: 7, outcome: 'cancelled', ended_by: 'cancel', duration_ms: 1250, paused_ms: null, worker_id: 'w1' }]);
    // no open row: nothing is added
    const b = await one(sc);
    await activate(sc, b.id);
    await store.cancel(sc, { id: b.id });
    expect(await attempts(b.seq)).toEqual([]);
  });

  it('cancel: with history the attempt row is upserted, closed and capped', async () => {
    const sc = scope();
    const a = await one(sc);
    await activate(sc, a.id);
    for (const token of [3, 4, 5]) await attemptRow(a, token, 'failed');
    await attemptRow(a, 7, 'running');
    expect(await store.cancel(sc, { id: a.id, history: { max: 2, pausedMs: 9 } })).toEqual({ ok: true, previousState: 'active' });
    expect((await attempts(a.seq)).map((r) => [r['token'], r['outcome'], r['paused_ms']])).toEqual([[5, 'failed', null], [7, 'cancelled', 9]]);
    expect((await row(a.seq))!['attempts_truncated']).toBe(2);
    // a job claimed without a row gets a closed one built from the record
    const b = await one(sc);
    await activate(sc, b.id);
    time += 40;
    await store.cancel(sc, { id: b.id, history: {} });
    expect(await attempts(b.seq)).toEqual([{ token: 7, outcome: 'cancelled', ended_by: 'cancel', duration_ms: 40, paused_ms: null, worker_id: 'w1' }]);
    // history false writes no attempt row
    const c = await one(sc);
    await activate(sc, c.id);
    await attemptRow(c, 7, 'running');
    await store.cancel(sc, { id: c.id, history: false });
    expect((await attempts(c.seq))[0]!['outcome']).toBe('running');
  });

  it('cancel: retention discards the job leaving a tombstone, or sets retainUntil; an out-of-range retainMs writes nothing', async () => {
    const sc = scope();
    const a = await one(sc);
    await setRow(sc, a.id, `final_token = 4, final_kind = 'release', final_state = 'waiting'`);
    expect(await store.cancel(sc, { id: a.id, retention: { discard: true } })).toEqual({ ok: true, previousState: 'waiting' });
    expect(await store.get(sc, a.id)).toBeNull();
    expect(await finals(sc, a.id)).toEqual([{ token: 4, kind: 'release', seq: a.seq, outcome: { state: 'waiting' }, expires_at: String(time + TTL) }]);
    const b = await one(sc);
    await store.cancel(sc, { id: b.id, retention: { retainMs: 5000 } });
    expect((await store.get(sc, b.id))!.retainUntil).toBe(time + 5000);
    const c = await one(sc);
    await rejects(store.cancel(sc, { id: c.id, retention: { retainMs: Number.MAX_SAFE_INTEGER } }));
    expect((await store.get(sc, c.id))!.state).toBe('waiting');
    await rejects(store.cancel(sc, { id: c.id, retention: { discard: true, retainMs: 1 } }));
    await rejects(store.cancel(sc, { id: c.id, extra: 1 } as never));
  });
});

describe('remove', () => {
  it('remove: deletes a job that is not active with its attempt rows; an active job is refused', async () => {
    const sc = scope();
    const a = await one(sc);
    await activate(sc, a.id);
    await attemptRow(a, 7, 'running');
    expect(await store.remove(sc, { id: a.id })).toEqual({ removed: false, reason: 'active' });
    await setRow(sc, a.id, finish('completed'));
    expect(await store.remove(sc, { id: a.id })).toEqual({ removed: true, previousState: 'completed' });
    expect(await row(a.seq)).toBeUndefined();
    expect(await attempts(a.seq)).toEqual([]);
    expect(await store.remove(sc, { id: a.id })).toEqual({ removed: false, reason: 'not-found' });
    const due = await one(sc, { delayMs: 10 });
    time += 10;
    expect(await store.remove(sc, { id: due.id })).toEqual({ removed: true, previousState: 'waiting' });
  });

  it('remove: a job with a last finishing write leaves a finals tombstone, unless it finished past the window', async () => {
    const sc = scope();
    const a = await one(sc);
    await setRow(sc, a.id, `${finish('completed')}, final_token = 7, final_kind = 'complete', final_state = 'completed'`);
    time += 100;
    await store.remove(sc, { id: a.id });
    expect(await finals(sc, a.id)).toEqual([{ token: 7, kind: 'complete', seq: a.seq, outcome: { state: 'completed' }, expires_at: String(time + TTL) }]);
    const b = await one(sc);
    await setRow(sc, b.id, `${finish('failed')}, final_token = 8, final_kind = 'fail', final_state = 'delayed', final_run_at = ${at(time + 5)}`);
    time += TTL;
    await store.remove(sc, { id: b.id });
    expect(await finals(sc, b.id)).toEqual([]);
  });

  it('remove: a superseded dead letter goes by its history key, and only then', async () => {
    const sc = scope();
    const { old, next, key } = await supersededDeadLetter(sc);
    expect(await store.remove(sc, { id: `${old.id}#${next.seq}` })).toEqual({ removed: false, reason: 'not-found' });
    expect(await store.remove(sc, { id: `${old.id}#99999999999999999999` })).toEqual({ removed: false, reason: 'not-found' });
    expect(await store.remove(sc, { id: key })).toEqual({ removed: true, previousState: 'failed' });
    expect(await row(old.seq)).toBeUndefined();
    expect(await finals(sc, old.id)).toEqual([]);
    expect((await store.get(sc, old.id))!.seq).toBe(next.seq);
    // a superseded record that is not a dead letter cannot be removed
    const done = await one(sc);
    await setRow(sc, done.id, finish('completed'));
    await one(sc, { id: done.id });
    expect(await store.remove(sc, { id: `${done.id}#${done.seq}` })).toEqual({ removed: false, reason: 'not-found' });
    await rejects(store.remove(sc, { id: '' }));
  });
});

describe('update', () => {
  it('update: edits a waiting job under its rev and keeps seq', async () => {
    const sc = scope();
    const a = await one(sc, { dataVersion: 2 });
    const res = await store.update(sc, { id: a.id, expectedRev: 1, patch: { data: '"x"', priority: 5, dataVersion: null } });
    expect(res.ok).toBe(true);
    const updated = (res as { job: JobRecord }).job;
    expect(updated).toEqual({ ...a, data: '"x"', priority: 5, dataVersion: null, rev: 2 });
    expect(await store.get(sc, a.id)).toEqual(updated);
    expect(await store.update(sc, { id: a.id, expectedRev: 1, patch: { priority: 1 } })).toEqual({ ok: false, reason: 'conflict' });
    expect(await store.update(sc, { id: 'missing', expectedRev: 1, patch: { priority: 1 } })).toEqual({ ok: false, reason: 'not-found' });
    await activate(sc, a.id);
    expect(await store.update(sc, { id: a.id, expectedRev: 3, patch: { priority: 1 } })).toEqual({ ok: false, reason: 'not-editable' });
  });

  it('update: runAt and delayMs move the job between waiting and delayed on store time', async () => {
    const sc = scope();
    const a = await one(sc);
    const later = await store.update(sc, { id: a.id, expectedRev: 1, patch: { delayMs: 3000 } });
    expect(later.ok && [later.job.state, later.job.runAt]).toEqual(['delayed', time + 3000]);
    const now = await store.update(sc, { id: a.id, expectedRev: 2, patch: { runAt: time } });
    expect(now.ok && [now.job.state, now.job.runAt]).toEqual(['waiting', time]);
    // a due delayed job is edited as the waiting job it reads as
    const due = await one(sc, { delayMs: 10 });
    time += 10;
    const res = await store.update(sc, { id: due.id, expectedRev: 1, patch: { data: '"d"' } });
    expect(res.ok && [res.job.state, res.job.data]).toEqual(['waiting', '"d"']);
    await rejects(store.update(sc, { id: a.id, expectedRev: 3, patch: { delayMs: Number.MAX_SAFE_INTEGER } }));
    expect((await store.get(sc, a.id))!.rev).toBe(3);
    await rejects(store.update(sc, { id: a.id, expectedRev: 3, patch: {} }));
    await rejects(store.update(sc, { id: a.id, expectedRev: 3, patch: { delayMs: 1, runAt: 1 } }));
    await rejects(store.update(sc, { id: a.id, expectedRev: 3, patch: { priority: 2 ** 31 } }));
  });
});

describe('list', () => {
  it('list: due delayed jobs list as waiting; superseded records are left out except under the dead-letter filter', async () => {
    const sc = scope();
    const w = await one(sc);
    const due = await one(sc, { delayMs: 100 });
    const d = await one(sc, { delayMs: 10_000 });
    time += 100;
    const ids = async (state: JobState, extra: object = {}): Promise<string[]> =>
      (await store.list(sc, { state, offset: 0, limit: 100, order: 'asc', ...extra })).map((j) => j.id);
    expect(await ids('waiting')).toEqual([w.id, due.id]);
    expect((await store.list(sc, { state: 'waiting', offset: 1, limit: 1, order: 'asc' }))[0]!.state).toBe('waiting');
    expect(await ids('delayed')).toEqual([d.id]);
    const { old, next, key } = await supersededDeadLetter(sc);
    expect(await ids('failed')).toEqual([]);
    expect(await ids('waiting')).toEqual([w.id, due.id, next.id]);
    expect(await ids('failed', { deadLetter: {} })).toEqual([key]);
    expect(await ids('failed', { deadLetter: { reason: 'crashLimit' } })).toEqual([]);
    expect(await ids('failed', { deadLetter: { olderThanMs: 1 } })).toEqual([]);
    time += 1;
    expect(await ids('failed', { deadLetter: { olderThanMs: 1 }, orderBy: 'deadLetterAt' })).toEqual([key]);
    expect(old.id).toBe(next.id);
  });

  it('list: orders by the chosen time, unset times lowest, ties by seq in the same direction, filtered by name', async () => {
    const sc = scope();
    const [a, b, c] = [await one(sc, { name: 'x' }), await one(sc), await one(sc, { name: 'x' })];
    await setRow(sc, a.id, finish('completed', time + 5));
    await setRow(sc, b.id, finish('completed', time + 5));
    await setRow(sc, c.id, finish('completed'));
    const ids = async (extra: object): Promise<string[]> =>
      (await store.list(sc, { state: 'completed', offset: 0, limit: 10, order: 'asc', ...extra })).map((j) => j.id);
    expect(await ids({ orderBy: 'finishedAt' })).toEqual([c.id, a.id, b.id]);
    expect(await ids({ orderBy: 'finishedAt', order: 'desc' })).toEqual([b.id, a.id, c.id]);
    expect(await ids({ orderBy: 'runAt', order: 'desc' })).toEqual([c.id, b.id, a.id]);
    expect(await ids({ orderBy: 'startedAt' })).toEqual([a.id, b.id, c.id]);
    expect(await ids({ name: 'x', order: 'desc' })).toEqual([c.id, a.id]);
    expect(await ids({ name: null })).toEqual([b.id]);
    for (const bad of [{ limit: 0 }, { limit: 1001 }, { offset: -1 }, { orderBy: 'deadLetterAt' }, { deadLetter: {}, state: 'waiting' }, { order: 'up' }, { extra: 1 }]) {
      await rejects(store.list(sc, { state: 'completed', offset: 0, limit: 10, order: 'asc', ...bad } as never));
    }
  });
});

describe('pg', () => {
  it('pg: counts match a direct COUNT by state under concurrent writes; due delayed rows count as waiting', async () => {
    const sc = scope();
    const jobs = await store.add(sc, Array.from({ length: 30 }, (_, i) => job(i % 3 === 0 ? { delayMs: 1000 } : i % 5 === 0 ? { delayMs: 60_000 } : {})));
    time += 1000;
    const ids = jobs.map((o) => added(o).id);
    await activate(sc, ids[1]!);
    await setRow(sc, ids[2]!, finish('completed'));
    await supersededDeadLetter(sc);
    const direct = async (): Promise<Record<string, number>> => {
      const { rows } = await pool.query(
        `SELECT CASE WHEN state = 'delayed' AND run_at <= ${at(time)} THEN 'waiting' ELSE state END AS state, count(*)::int AS n
         FROM ${s}.jobs WHERE namespace = $1 AND queue = $2 AND NOT superseded GROUP BY 1`,
        [sc.namespace, sc.queue],
      );
      return Object.fromEntries(rows.map((r) => [r.state, r.n]));
    };
    const expected = (d: Record<string, number>, blocked: boolean): Record<string, number> => {
      const out: Record<string, number> = {};
      for (const st of ['waiting', 'delayed', 'active', 'completed', 'failed', 'cancelled']) out[st] = d[st] ?? 0;
      return { ...out, blocked: blocked ? out['waiting']! : 0 };
    };
    const first = await store.counts(sc);
    expect(first).toEqual(expected(await direct(), false));
    expect(first.waiting).toBeGreaterThan(0);
    expect(first.delayed).toBe(4);
    // concurrent cancels move jobs between states: every read sums to the same total
    const total = Object.entries(first).reduce((n, [k, v]) => (k === 'blocked' ? n : n + v), 0);
    let done = false;
    const sums: number[] = [];
    const reader = (async () => {
      while (!done) {
        const c = await store.counts(sc);
        sums.push(Object.entries(c).reduce((n, [k, v]) => (k === 'blocked' ? n : n + v), 0));
      }
    })();
    await Promise.all(ids.slice(3, 25).map((id) => store.cancel(sc, { id })));
    done = true;
    await reader;
    expect(sums.length).toBeGreaterThan(0);
    expect([...new Set(sums)]).toEqual([total]);
    expect(await store.counts(sc)).toEqual(expected(await direct(), false));
    await pool.query(`UPDATE ${s}.queues SET paused = true WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    const paused = await store.counts(sc);
    expect(paused).toEqual(expected(await direct(), true));
    expect(paused.blocked).toBeGreaterThan(0);
    expect(await store.counts(scope())).toEqual(expected({}, false));
    // the per-state count reads jobs_state alone (index-only) and the due delayed count reads jobs_delayed
    const { sql } = await recordSql(() => store.counts(sc));
    const client = await pool.connect();
    try {
      // A transaction of another test file can hold back the vacuum horizon and leave pages not all-visible; the planner
      // then prices the index-only scan as heap fetches and may pick another index. Vacuum until every page is visible.
      for (let i = 0; ; i++) {
        await client.query('VACUUM (ANALYZE) ' + `${s}.jobs`);
        const { rows } = await client.query(`SELECT relallvisible >= relpages AS visible FROM pg_class WHERE oid = '${s}.jobs'::regclass`);
        if (rows[0]?.['visible'] === true) break;
        if (i >= 300) throw new Error('VACUUM did not make every page of jobs all-visible within 60 s; the EXPLAIN would not be meaningful');
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
      await client.query('SET enable_seqscan = off');
      await client.query('SET enable_bitmapscan = off');
      const plan = (await client.query(`EXPLAIN ${sql[0]}`, [sc.namespace, sc.queue, time])).rows.map((r) => r['QUERY PLAN']).join('\n');
      expect(plan).toMatch(/Index Only Scan using jobs_state/);
      expect(plan).toMatch(/using jobs_delayed/);
    } finally {
      client.release(true);
    }
  }, 90_000);

  it('pg: stats returns counts and the oldest waiting run_at in one statement and ignores a paused queue', async () => {
    const sc = scope();
    const w = await one(sc, { runAt: time - 50 });
    await one(sc);
    const due = await one(sc, { runAt: time + 10 });
    await one(sc, { delayMs: 60_000 });
    await supersededDeadLetter(sc);
    const f = await one(sc);
    await setRow(sc, f.id, dead());
    const { result, sql } = await recordSql(() => store.stats(sc, {}));
    expect(sql).toHaveLength(1);
    expect(result).toEqual({ counts: await store.counts(sc), oldestWaitingRunAt: w.runAt, deadLetters: 2, deadLettersByReason: { exhausted: 2 }, now: time });
    expect(result.counts).toMatchObject({ waiting: 3, delayed: 2, failed: 1, blocked: 0 });
    await store.remove(sc, { id: w.id });
    expect((await store.stats(sc, {})).oldestWaitingRunAt).not.toBe(w.runAt);
    time += 10;
    // only the due delayed job and the job added at store time wait; the delayed one is the oldest
    expect((await store.stats(sc, {})).oldestWaitingRunAt).toBe(Math.min(due.runAt, time - 10));
    await pool.query(`UPDATE ${s}.queues SET paused = true WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    const paused = await store.stats(sc, {});
    expect(paused.oldestWaitingRunAt).toBeNull();
    expect(paused.counts.blocked).toBe(paused.counts.waiting);
    const empty = await store.stats(scope(), {});
    expect([empty.oldestWaitingRunAt, empty.deadLetters, empty.counts.waiting]).toEqual([null, 0, 0]);
    await rejects(store.stats(sc, { extra: 1 } as never));
  });

  it('pg: pending id is reusable after completion; retained id is not', async () => {
    const sc = scope();
    const p = await one(sc);
    await setRow(sc, p.id, finish('completed'));
    const again = await one(sc, { id: p.id });
    expect(again.seq).toBeGreaterThan(p.seq);
    expect(await row(p.seq)).toMatchObject({ id: `${p.id}#${p.seq}`, superseded: true });
    const r = await one(sc, { uniqueWhile: 'retained' });
    await setRow(sc, r.id, finish('completed'));
    const [o] = await store.add(sc, [job({ id: r.id })]);
    expect(o).toMatchObject({ status: 'duplicate', existingState: 'completed' });
    expect((await store.counts(sc)).completed).toBe(1);
    // removing the retained record frees its id
    expect(await store.remove(sc, { id: r.id })).toEqual({ removed: true, previousState: 'completed' });
    expect((await one(sc, { id: r.id })).id).toBe(r.id);
  });

  it('pg: every operation is one schema-qualified statement with no DDL, SET LOCAL or now()', async () => {
    const sc = scope();
    const a = await one(sc);
    const b = await one(sc);
    const calls: [string, () => Promise<unknown>][] = [
      ['list', () => store.list(sc, { state: 'waiting', offset: 0, limit: 10, order: 'desc', orderBy: 'runAt' })],
      ['counts', () => store.counts(sc)],
      ['stats', () => store.stats(sc, {})],
      ['update', () => store.update(sc, { id: a.id, expectedRev: 1, patch: { priority: 3 } })],
      ['cancel', () => store.cancel(sc, { id: a.id, history: {}, retention: { retainMs: 10 } })],
      ['cancel discard', () => store.cancel(sc, { id: b.id, retention: { discard: true } })],
      ['remove', () => store.remove(sc, { id: a.id })],
    ];
    for (const [name, call] of calls) {
      const { sql } = await recordSql(call);
      expect(sql, name).toHaveLength(1);
      expect(sql[0]).not.toMatch(DDL);
      expect(sql[0]).not.toMatch(/SET LOCAL|\bnow\(\)|BEGIN/i);
      expect(sql[0]).toMatch(new RegExp(`${s.replace(/"/g, '"')}\\.jobs`));
      expect(sql[0]!.replace(new RegExp(`${s}\\.(jobs|queues|finals|attempts)`, 'g'), '')).not.toMatch(/\b(FROM|JOIN|INTO|UPDATE)\s+(jobs|queues|finals|attempts)\b/i);
    }
  });
});

describe('clean by count', () => {
  it('clean: a count also keeps only the newest superseded records of reused ids, apart from the live jobs', async () => {
    const sc = scope();
    const seqs: number[] = [];
    for (const id of ['r', 'r', 'r', 'r', 'r', 'other']) {
      await store.add(sc, [job({ id })]);
      const [rec] = (await store.claim(sc, { workerId: 'w', claimId: `c${seqs.length}`, limit: 1, leaseMs: 30_000, history: { max: 10 } })).jobs;
      await store.complete(sc, { id, token: rec!.token, result: 'r' });
      seqs.push(rec!.seq);
    }
    // r and other are live; r#1 to r#4 are superseded
    const kept = async (): Promise<number[]> => (await Promise.all(seqs.map(async (seq) => ((await store.getAttempts(sc, { id: `r#${seq}` })).attempts.length > 0 ? seq : 0)))).filter((seq) => seq > 0);
    expect(await kept()).toEqual(seqs.slice(0, 4));
    expect(await store.clean(sc, { state: 'completed', keepLast: 2, olderThanMs: 60_000, limit: 10 })).toEqual({ removed: 0, remaining: false });
    expect(await store.clean(sc, { state: 'completed', keepLast: 2, name: 'x', limit: 10 })).toEqual({ removed: 0, remaining: false });
    expect(await store.clean(sc, { state: 'completed', keepLast: 2, limit: 1 })).toEqual({ removed: 1, remaining: true });
    expect(await kept()).toEqual(seqs.slice(1, 4));
    expect(await store.clean(sc, { state: 'completed', keepLast: 2, limit: 10 })).toEqual({ removed: 1, remaining: false });
    expect(await kept()).toEqual(seqs.slice(2, 4));
    expect(await store.counts(sc)).toMatchObject({ completed: 2 });
  });

  it('pg: clean of expired jobs takes name and excludeNames without an age', async () => {
    // what a queue with a `byName` policy and no age sends
    const sc = scope();
    for (const name of ['report', 'mail']) await setRow(sc, (await one(sc, { name })).id, `${finish('completed')}, retain_until = ${at(time - 1)}`);
    // `retainUntil` decides whatever the name
    expect(await store.clean(sc, { state: 'completed', retainExpired: true, name: 'report', limit: 1 })).toEqual({ removed: 1, remaining: true });
    expect(await store.clean(sc, { state: 'completed', retainExpired: true, excludeNames: ['report'], limit: 10 })).toEqual({ removed: 1, remaining: false });
  });
});
