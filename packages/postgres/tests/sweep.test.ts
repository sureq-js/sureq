import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { QueueObliteratingError, StoreRequestError } from '@sureq/core';
import type { ClaimRequest, JobRecord, NewJob, Scope, SweepRequest } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { epochMs } from '../src/sql/clock.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

let url: string;
let pool: pg.Pool;
let schema: string;
let s: string;
/** The test clock of `store`, in epoch ms. */
let time = 1_700_000_000_000;
let store: PostgresStore;
const LEASE = 30_000;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('sweep');
  s = `"${schema}"`;
  await migrate({ pool, schema });
  store = new PostgresStore({ connectionString: url, schema, listen: false, finalsTtlMs: 60_000, ...({ clock: () => time } as object) });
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
const claimReq = (over: Partial<ClaimRequest> = {}): ClaimRequest => ({ workerId: 'w1', limit: 1, leaseMs: LEASE, claimId: randomUUID(), ...over });
const sweepReq = (over: Partial<SweepRequest> = {}): SweepRequest => ({ limit: 100, maxCrashes: 3, failError: 'stalled', poisonError: 'poison', ...over });

/** Adds one job and claims it. */
async function claimed(sc: Scope, over: Partial<NewJob> = {}, req: Partial<ClaimRequest> = {}): Promise<JobRecord> {
  const [o] = await store.add(sc, [job(over)]);
  expect(o?.status).toBe('added');
  const res = await store.claim(sc, claimReq(req));
  expect(res.jobs).toHaveLength(1);
  return res.jobs[0]!;
}

async function row(seq: number): Promise<Record<string, unknown> | undefined> {
  const { rows } = await pool.query(
    `SELECT state, rev::int, token::int, attempt, crash_count, lease_owner, lease_held, singleton_held, dead_letter_reason,
       convert_from(substring(error from 2), 'UTF8') AS error, convert_from(substring(keep from 2), 'UTF8') AS keep,
       ${epochMs('dead_letter_at')}::float8 AS dead_letter_at, ${epochMs('retain_until')}::float8 AS retain_until,
       ${epochMs('first_run_at')}::float8 AS first_run_at, ${epochMs('finished_at')}::float8 AS finished_at,
       ${epochMs('run_at')}::float8 AS run_at, ${epochMs('updated_at')}::float8 AS updated_at, final_token, attempts_truncated
     FROM ${s}.jobs WHERE seq = $1`,
    [seq],
  );
  return rows[0];
}

async function attempts(seq: number): Promise<Record<string, unknown>[]> {
  const { rows } = await pool.query(
    `SELECT token::int, outcome, ended_by, reason, paused_ms::int, ${epochMs('finished_at')}::float8 AS finished_at
     FROM ${s}.attempts WHERE job_seq = $1 ORDER BY token`,
    [seq],
  );
  return rows;
}

/** One client per row, each holding its row's lock in an open transaction, as a slow write would. */
async function holding(seqs: number[]): Promise<pg.Client[]> {
  const clients: pg.Client[] = [];
  for (const seq of seqs) {
    const c = new pg.Client({ connectionString: url });
    await c.connect();
    await c.query('BEGIN');
    await c.query(`SELECT 1 FROM ${s}.jobs WHERE seq = $1 FOR UPDATE`, [seq]);
    clients.push(c);
  }
  return clients;
}

/** Resolves once Postgres reports a statement waiting on `holder`'s lock; fails if `sweeping` settles first. */
async function blockedBy(holder: pg.Client, sweeping: Promise<unknown>): Promise<void> {
  const pid = (await holder.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]!.pid;
  let settled = false;
  sweeping.then(
    () => (settled = true),
    () => (settled = true),
  );
  for (;;) {
    const { rowCount } = await pool.query('SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))', [pid]);
    if (rowCount) return;
    if (settled) throw new Error('the sweep finished without waiting for the held row');
    await sleep(5);
  }
}

describe('sweep', () => {
  it('pg: sweep skips a row locked by a renew and never undoes it', async () => {
    const sc = scope();
    const j = await claimed(sc);
    time += LEASE + 1;
    const blocker = new pg.Client({ connectionString: url });
    await blocker.connect();
    try {
      // a renew in flight: it holds the row lock and has extended the lease, not yet committed
      await blocker.query('BEGIN');
      await blocker.query(
        `UPDATE ${s}.jobs SET lease_expires_at = to_timestamp($2 / 1000.0), rev = rev + 1 WHERE seq = $1`,
        [j.seq, time + LEASE],
      );
      const started = Date.now();
      const res = await store.sweep(sc, sweepReq());
      expect(res).toEqual({ swept: [], now: time });
      expect(Date.now() - started).toBeLessThan(2000);
      await blocker.query('COMMIT');
    } finally {
      await blocker.end();
    }
    // the renew landed: its lease is live, and the sweep leaves it alone
    expect((await store.sweep(sc, sweepReq())).swept).toEqual([]);
    expect(await row(j.seq)).toMatchObject({ state: 'active', crash_count: 0, lease_owner: 'w1' });
    expect(await store.complete(sc, { id: j.id, token: j.token, result: null })).toMatchObject({ ok: true });
  });

  it('pg: sweep waits for an expired row a slow write holds past the quick retries, then sweeps it', async () => {
    const sc = scope();
    const j = await claimed(sc);
    time += LEASE + 1;
    // a release judging the lease expired: it holds the row a while and changes nothing
    const [blocker] = await holding([j.seq]);
    try {
      const sweeping = store.sweep(sc, sweepReq());
      await blockedBy(blocker!, sweeping);
      // the store's clock moves on while the sweep waits: its write is judged when it holds the row
      time += 500;
      await blocker!.query('COMMIT');
      const res = await sweeping;
      expect(res.swept.map((x) => x.id)).toEqual([j.id]);
      expect(res.now).toBe(time);
    } finally {
      await blocker!.end();
    }
    expect(await row(j.seq)).toMatchObject({ state: 'waiting', crash_count: 1, run_at: time, updated_at: time });
  });

  it('pg: a row held past the wait does not keep the sweep from rows that came free', async () => {
    const sc = scope();
    const a = await claimed(sc, { name: 'a' }, { names: ['a'] });
    const b = await claimed(sc, { name: 'b' }, { names: ['b'] });
    time += LEASE + 1;
    const [ha, hb] = await holding([a.seq, b.seq]);
    try {
      const sweeping = store.sweep(sc, sweepReq());
      await blockedBy(ha!, sweeping);
      await ha!.query('COMMIT');
      const res = await sweeping;
      expect(res.swept.map((x) => x.id)).toEqual([a.id]);
    } finally {
      await ha!.end();
      await hb!.end();
    }
    expect(await row(b.seq)).toMatchObject({ state: 'active', lease_owner: 'w1' });
  });

  it('pg: when the waiting pass may have committed, the sweep runs no other pass after it', async () => {
    const lossy = new pg.Pool({ connectionString: url, max: 2 });
    let lost = false;
    let after = 0;
    const plain = lossy.query.bind(lossy) as (...a: unknown[]) => Promise<unknown>;
    (lossy as unknown as { query: unknown }).query = (...a: unknown[]) => {
      if (lost && String(a[0]).includes('SKIP LOCKED')) after++;
      return plain(...a);
    };
    const connect = lossy.connect.bind(lossy) as (...a: unknown[]) => Promise<pg.PoolClient>;
    // pool.query connects with a callback: that form is left alone, only the store's own connect() is wrapped
    (lossy as unknown as { connect: unknown }).connect = async (...a: unknown[]) => {
      if (a.length > 0) return connect(...a);
      const c = await connect();
      const q = c.query.bind(c) as (...a: unknown[]) => Promise<unknown>;
      (c as unknown as { query: unknown }).query = async (...a: unknown[]) => {
        const res = await q(...a);
        // the commit lands, but its reply never reaches the store
        if (a[0] === 'COMMIT') {
          lost = true;
          throw Object.assign(new Error('connection lost'), { code: '08006' });
        }
        return res;
      };
      return c;
    };
    const st = new PostgresStore({ pool: lossy, schema, listen: false, ...({ clock: () => time } as object) });
    await st.open();
    const sc = scope();
    const j = await claimed(sc);
    time += LEASE + 1;
    const [blocker] = await holding([j.seq]);
    try {
      const sweeping = st.sweep(sc, sweepReq());
      await blockedBy(blocker!, sweeping);
      await blocker!.query('COMMIT');
      await sweeping;
      expect(lost).toBe(true);
      expect(after).toBe(0);
    } finally {
      await blocker!.end();
      await st.close();
      await lossy.end();
    }
    expect(await row(j.seq)).toMatchObject({ state: 'waiting' });
  });

  it('pg: the sweep never waits for a held row past a shorter statement_timeout the pool set', async () => {
    const short = new pg.Pool({ connectionString: url, max: 2, statement_timeout: 200 });
    const st = new PostgresStore({ pool: short, schema, listen: false, ...({ clock: () => time } as object) });
    await st.open();
    const sc = scope();
    const j = await claimed(sc);
    time += LEASE + 1;
    const [blocker] = await holding([j.seq]);
    try {
      const started = Date.now();
      expect((await st.sweep(sc, sweepReq())).swept).toEqual([]);
      expect(Date.now() - started).toBeLessThan(800);
      // the pool's own timeout is back for the session's later statements
      expect((await short.query('SHOW statement_timeout')).rows[0]).toEqual({ statement_timeout: '200ms' });
    } finally {
      await blocker!.end();
      await st.close();
      await short.end();
    }
  });

  it('pg: the sweep waits for held rows 1 s in all, not 1 s for each', async () => {
    const sc = scope();
    const a = await claimed(sc, { name: 'a' }, { names: ['a'] });
    const b = await claimed(sc, { name: 'b' }, { names: ['b'] });
    time += LEASE + 1;
    const [ha, hb] = await holding([a.seq, b.seq]);
    try {
      const sweeping = store.sweep(sc, sweepReq());
      await blockedBy(ha!, sweeping);
      // each row comes free within 1 s of the last, but the second only after 1 s in all
      await sleep(700);
      await ha!.query('COMMIT');
      await sleep(700);
      await hb!.query('COMMIT');
      const res = await sweeping;
      expect(res.swept.map((x) => x.id)).toEqual([a.id]);
    } finally {
      await ha!.end();
      await hb!.end();
    }
  });

  it('pg: sweep of a held lease refunds the attempt and does not count a crash; of a started lease counts one', async () => {
    const sc = scope();
    const held = await claimed(sc, { name: 'h' }, { hold: true, names: ['h'] });
    const begun = await claimed(sc, { name: 'b' }, { hold: true, names: ['b'] });
    const plain = await claimed(sc, { name: 'p' }, { names: ['p'] });
    time += 5;
    expect((await store.renew(sc, { id: begun.id, token: begun.token, leaseMs: LEASE, started: true })).ok).toBe(true);
    time += LEASE + 1;
    const res = await store.sweep(sc, sweepReq({ history: { pausedMs: 4 } }));
    expect(res.now).toBe(time);
    expect(res.swept).toEqual([
      { id: held.id, token: held.token, previousOwner: 'w1', action: 'requeued', attempt: 0, crashCount: 0 },
      { id: plain.id, token: plain.token, previousOwner: 'w1', action: 'requeued', attempt: 1, crashCount: 1 },
      { id: begun.id, token: begun.token, previousOwner: 'w1', action: 'requeued', attempt: 1, crashCount: 1 },
    ]);
    expect(await row(held.seq)).toMatchObject({ state: 'waiting', attempt: 0, crash_count: 0, first_run_at: null, run_at: time, lease_owner: null, lease_held: false });
    expect(await row(begun.seq)).toMatchObject({ state: 'waiting', attempt: 1, crash_count: 1, first_run_at: time - LEASE - 1, run_at: time });
    expect(await attempts(held.seq)).toEqual([{ token: held.token, outcome: 'released', ended_by: 'sweeper', reason: null, paused_ms: 4, finished_at: time }]);
    expect(await attempts(begun.seq)).toEqual([{ token: begun.token, outcome: 'crashed', ended_by: 'sweeper', reason: null, paused_ms: 4, finished_at: time }]);
    // a held lease never counts towards the crash limit, even at maxCrashes 1 and no attempts left
    const last = await claimed(sc, { name: 'l', maxAttempts: 1 }, { hold: true, names: ['l'] });
    time += LEASE + 1;
    const again = await store.sweep(sc, sweepReq({ maxCrashes: 1 }));
    expect(again.swept.find((x) => x.id === last.id)).toMatchObject({ action: 'requeued', attempt: 0, crashCount: 0 });
  });

  it('pg: sweep skips records above maxFormat', async () => {
    const sc = scope();
    const v2 = await claimed(sc, { formatVersion: 2 });
    time += 10;
    const v1 = await claimed(sc);
    time += LEASE + 1;
    // the newer record expired first but is left for a pod that reads it, and does not use up the limit
    expect((await store.sweep(sc, sweepReq({ limit: 1, maxFormat: 1 }))).swept.map((x) => x.id)).toEqual([v1.id]);
    expect(await row(v2.seq)).toMatchObject({ state: 'active', crash_count: 0 });
    expect((await store.sweep(sc, sweepReq({ maxFormat: 1 }))).swept).toEqual([]);
    expect((await store.sweep(sc, sweepReq({ maxFormat: 2 }))).swept.map((x) => x.id)).toEqual([v2.id]);
  });

  it('pg: sweep writes dead letter, retain_until and keep', async () => {
    const sc = scope();
    const crashing: Partial<NewJob> = { maxAttempts: 5, keep: 'count:3' };
    const kept = await claimed(sc, crashing);
    const used = await claimed(sc, { maxAttempts: 1 });
    time += LEASE + 1;
    const t1 = time;
    const res = await store.sweep(sc, sweepReq({ maxCrashes: 1, deadLetter: { keepMs: 5000 }, retention: { retainMs: 9 } }));
    expect(res.swept.map((x) => x.action)).toEqual(['failed', 'failed']);
    const keptRow = await row(kept.seq);
    expect(keptRow).toMatchObject({ state: 'failed', error: 'poison', dead_letter_reason: 'crashLimit', dead_letter_at: t1, retain_until: t1 + 5000, finished_at: t1, final_token: null, singleton_held: false });
    expect(keptRow?.['keep']).toBe('count:3');
    // the crash limit wins over used-up attempts
    expect(await row(used.seq)).toMatchObject({ state: 'failed', error: 'poison', dead_letter_reason: 'crashLimit' });

    const ex = await claimed(sc, { maxAttempts: 1 });
    const legacy = await claimed(sc, { maxAttempts: 1 });
    time += LEASE + 1;
    await store.sweep(sc, sweepReq({ limit: 1, deadLetter: {} }));
    await store.sweep(sc, sweepReq({ limit: 1 }));
    expect(await row(ex.seq)).toMatchObject({ state: 'failed', error: 'stalled', dead_letter_reason: 'exhausted', retain_until: null });
    expect(await row(legacy.seq)).toMatchObject({ state: 'failed', dead_letter_reason: 'legacy', dead_letter_at: time });

    const plain = await claimed(sc, { maxAttempts: 1 });
    const gone = await claimed(sc, { maxAttempts: 1 });
    time += LEASE + 1;
    await store.sweep(sc, sweepReq({ limit: 1, deadLetter: false, retention: { retainMs: 700 } }));
    expect(await row(plain.seq)).toMatchObject({ state: 'failed', dead_letter_reason: null, dead_letter_at: null, retain_until: time + 700 });
    const out = await store.sweep(sc, sweepReq({ deadLetter: false, retention: { discard: true } }));
    expect(out.swept).toEqual([{ id: gone.id, token: gone.token, previousOwner: 'w1', action: 'failed', attempt: 1, crashCount: 1 }]);
    expect(await row(gone.seq)).toBeUndefined();
    // the sweep was not the job's own finishing write: no tombstone answers a repeat
    const { rows } = await pool.query(`SELECT 1 FROM ${s}.finals WHERE namespace = $1 AND id = $2`, [sc.namespace, gone.id]);
    expect(rows).toEqual([]);
    expect(await store.complete(sc, { id: gone.id, token: gone.token, result: null })).toEqual({ ok: false, reason: 'not-active' });

    // range errors and an obliterating queue write nothing
    const live = await claimed(sc, { maxAttempts: 1 });
    time += LEASE + 1;
    const before = await row(live.seq);
    await expect(store.sweep(sc, sweepReq({ deadLetter: { keepMs: Number.MAX_SAFE_INTEGER } }))).rejects.toThrow(StoreRequestError);
    await expect(store.sweep(sc, sweepReq({ retention: { retainMs: Number.MAX_SAFE_INTEGER } }))).rejects.toThrow(StoreRequestError);
    await pool.query(`UPDATE ${s}.queues SET obliterating = true WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    await expect(store.sweep(sc, sweepReq())).rejects.toThrow(QueueObliteratingError);
    expect(await row(live.seq)).toEqual(before);
    await pool.query(`UPDATE ${s}.queues SET obliterating = false WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
  });

  it('pg: sweep requeue re-takes a free singleton key once per key and keeps the attempt cap', async () => {
    const sc = scope();
    const a = await claimed(sc, { singletonKey: 'k' });
    const b = await claimed(sc, { singletonKey: 'k' });
    time += LEASE + 1;
    const res = await store.sweep(sc, sweepReq({ history: { max: 1 } }));
    expect(res.swept.map((x) => x.id)).toEqual([a.id, b.id]);
    expect((await row(a.seq))?.['singleton_held']).toBe(true);
    expect((await row(b.seq))?.['singleton_held']).toBe(false);
    // the second crash's row pushes the first one out of a cap of 1
    const again = (await store.claim(sc, claimReq({ limit: 2 }))).jobs;
    expect(again.map((x) => x.id)).toEqual([a.id, b.id]);
    time += LEASE + 1;
    await store.sweep(sc, sweepReq({ history: { max: 1 } }));
    expect((await attempts(a.seq)).map((x) => x['token'])).toEqual([again[0]!.token]);
    expect(await row(a.seq)).toMatchObject({ attempts_truncated: 1, crash_count: 2 });
    // history false writes no attempt row
    const c = await claimed(sc, { name: 'c' }, { history: false, names: ['c'] });
    time += LEASE + 1;
    await store.sweep(sc, sweepReq({ history: false }));
    expect(await attempts(c.seq)).toEqual([]);
  });

  it('pg: a sweep that fails a singleton holder lets a requeued job with the same key take it', async () => {
    for (const discard of [false, true]) {
      const sc = scope();
      const h = await claimed(sc, { singletonKey: 'k', maxAttempts: 1 });
      time += 5;
      const n = await claimed(sc, { singletonKey: 'k' });
      // No store write leaves an active job holding its key (a claim gives it up); set it by hand, so the sweep meets
      // a holder it fails (or deletes) in the same statement as a job of that key it requeues.
      await pool.query(`UPDATE ${s}.jobs SET singleton_held = true WHERE seq = $1`, [h.seq]);
      time += LEASE + 1;
      const res = await store.sweep(sc, sweepReq(discard ? { deadLetter: false, retention: { discard: true } } : {}));
      expect(res.swept.map((x) => [x.id, x.action])).toEqual([[h.id, 'failed'], [n.id, 'requeued']]);
      if (discard) expect(await row(h.seq)).toBeUndefined();
      else expect(await row(h.seq)).toMatchObject({ state: 'failed', singleton_held: false });
      expect(await row(n.seq)).toMatchObject({ state: 'waiting', singleton_held: true });
    }
  });

  it('pg: two jobs requeued by one sweep never both hold the same singleton key', async () => {
    const sc = scope();
    const jobs: JobRecord[] = [];
    for (let i = 0; i < 3; i++) {
      jobs.push(await claimed(sc, { singletonKey: 'k' }));
      time += 5;
    }
    const other = await claimed(sc, { singletonKey: 'other' });
    time += LEASE + 1;
    const res = await store.sweep(sc, sweepReq());
    expect(res.swept.map((x) => x.action)).toEqual(['requeued', 'requeued', 'requeued', 'requeued']);
    // the first in expiry order takes the key, as one sweep after the other would
    const held = async (key: string) =>
      (await pool.query(`SELECT seq::int FROM ${s}.jobs WHERE namespace = $1 AND singleton_key = $2 AND singleton_held`, [sc.namespace, key])).rows;
    expect(await held('k')).toEqual([{ seq: jobs[0]!.seq }]);
    expect(await held('other')).toEqual([{ seq: other.seq }]);
    // with the key held by a waiting job outside the sweep, no requeued job takes it
    const again = (await store.claim(sc, claimReq({ limit: 4 }))).jobs;
    expect(again).toHaveLength(4);
    await store.add(sc, [job({ singletonKey: 'k' })]);
    time += LEASE + 1;
    await store.sweep(sc, sweepReq());
    const holders = await held('k');
    expect(holders).toHaveLength(1);
    expect(jobs.map((j) => j.seq)).not.toContain(holders[0]!['seq']);
  });

  it('pg: expired finals rows are deleted in batches', async () => {
    const spied = new pg.Pool({ connectionString: url, max: 2, options: `-c search_path=${s}` });
    const statements: string[] = [];
    const original = spied.query.bind(spied) as (...args: unknown[]) => unknown;
    (spied as unknown as { query: (...args: unknown[]) => unknown }).query = (...args: unknown[]) => {
      if (typeof args[0] === 'string') statements.push(args[0]);
      return original(...args);
    };
    const own = new PostgresStore({ pool: spied, schema, listen: false, ...({ clock: () => time } as object) });
    await own.open();
    try {
      const sc = scope();
      const other = scope();
      const insert = (ns: string, n: number, offset: number) =>
        pool.query(
          `INSERT INTO ${s}.finals (namespace, queue, id, token, kind, seq, outcome, expires_at)
           SELECT $1, 'q', 'j' || g, g, 'complete', g, '{"state":"completed"}', to_timestamp(($2 + $3::bigint) / 1000.0)
           FROM generate_series(1, $4) g`,
          [ns, time, offset, n],
        );
      await insert(sc.namespace, 2500, 0); // expiring exactly now
      await pool.query(`UPDATE ${s}.finals SET id = 'live' || id, expires_at = expires_at + interval '1 ms' WHERE namespace = $1 AND token <= 3`, [sc.namespace]);
      await insert(other.namespace, 5, -1000); // another namespace's rows are another sweeper's
      statements.length = 0;
      expect((await own.sweep(sc, sweepReq())).swept).toEqual([]);
      const deletes = statements.filter((q) => /DELETE FROM[^;]*finals/.test(q));
      expect(deletes.length).toBe(3);
      for (const q of deletes) expect(q).toMatch(/LIMIT 1000/);
      const left = await pool.query(`SELECT namespace = $1 AS mine, count(*)::int AS n FROM ${s}.finals WHERE namespace IN ($1, $2) GROUP BY 1 ORDER BY 1`, [sc.namespace, other.namespace]);
      expect(left.rows).toEqual([{ mine: false, n: 5 }, { mine: true, n: 3 }]);
    } finally {
      await own.close();
      await spied.end();
    }
  });

  it('sweep: request checks', async () => {
    const sc = scope();
    for (const bad of [{ limit: 0 }, { limit: 1001 }, { maxCrashes: 0 }, { maxCrashes: 2_147_483_648 }, { failError: 5 }, { maxFormat: 0 }, { history: { host: 'x' } },
      { deadLetter: { reason: 'exhausted' } }, { retention: { discard: true, retainMs: 1 } }, { extra: 1 }]) {
      await expect(store.sweep(sc, sweepReq(bad as Partial<SweepRequest>)), JSON.stringify(bad)).rejects.toThrow(StoreRequestError);
    }
  });
});
