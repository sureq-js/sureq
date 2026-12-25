import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { QueueObliteratingError, StoreRequestError, StoreUnavailableError } from '@sureq/core';
import type { AddOutcome, ClaimRequest, JobRecord, NewJob, Scope } from '@sureq/core';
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

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('claim');
  s = `"${schema}"`;
  await migrate({ pool, schema });
  store = new PostgresStore({ connectionString: url, schema, listen: false, wakeCoalesceMs: 0, ...({ clock: () => time } as object) });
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
const req = (over: Partial<ClaimRequest> = {}): ClaimRequest => ({ workerId: 'w1', limit: 1, leaseMs: 30_000, claimId: randomUUID(), ...over });

function added(o: AddOutcome | undefined): JobRecord {
  expect(o?.status).toBe('added');
  return (o as { job: JobRecord }).job;
}

async function many(sc: Scope, n: number, over: Partial<NewJob> = {}): Promise<JobRecord[]> {
  return (await store.add(sc, Array.from({ length: n }, () => job(over)))).map(added);
}

async function one(sc: Scope, over: Partial<NewJob> = {}): Promise<JobRecord> {
  return (await many(sc, 1, over))[0]!;
}

const ids = (jobs: JobRecord[]): string[] => jobs.map((j) => j.id);
const at = (ms: number): string => `to_timestamp(${ms} / 1000.0)`;

async function row(seq: number): Promise<Record<string, unknown>> {
  const { rows } = await pool.query(
    `SELECT state, rev::int, token::int, attempt, lease_owner, lease_held, singleton_held, attempts_truncated,
       ${epochMs('started_at')}::float8 AS started_at, ${epochMs('first_run_at')}::float8 AS first_run_at FROM ${s}.jobs WHERE seq = $1`,
    [seq],
  );
  return rows[0]!;
}

async function attempts(seq: number): Promise<Record<string, unknown>[]> {
  const { rows } = await pool.query(
    `SELECT token::int, outcome, worker_id, host, attempt, cycle, wait_ms::int, ${epochMs('started_at')}::float8 AS started_at,
       ${epochMs('last_renew_at')}::float8 AS last_renew_at, finished_at FROM ${s}.attempts WHERE job_seq = $1 ORDER BY token`,
    [seq],
  );
  return rows;
}

async function attemptRow(rec: JobRecord, token: number, outcome: string): Promise<void> {
  await pool.query(
    `INSERT INTO ${s}.attempts (job_seq, token, namespace, queue, job_id, format_version, attempt, cycle, worker_id, started_at,
       finished_at, wait_ms, outcome, last_renew_at)
     VALUES ($1, $2::bigint, $3, $4, $5, 1, 1, 0, 'w0', ${at(time - 1000)}, ${outcome === 'running' ? 'NULL' : at(time - 500)}, 0, $6, ${at(time - 1000)})`,
    [rec.seq, token, rec.namespace, rec.queue, rec.id, outcome],
  );
}

/** Puts an active job back to waiting by hand, standing in for a release. */
async function requeue(seq: number): Promise<void> {
  await pool.query(
    `UPDATE ${s}.jobs SET state = 'waiting', lease_owner = NULL, lease_expires_at = NULL, lease_claim_id = NULL, lease_held = false
     WHERE seq = $1`,
    [seq],
  );
}

async function rejects(p: Promise<unknown>): Promise<void> {
  await expect(p).rejects.toBeInstanceOf(StoreRequestError);
}

describe('claim', () => {
  it('claim: takes the best waiting or due delayed jobs, sets the lease, token, attempt and rev, and returns the stored record', async () => {
    const sc = scope();
    const low = await one(sc, { priority: 1 });
    const due = await one(sc, { priority: 5, delayMs: 1000 });
    const later = await one(sc, { priority: 9, delayMs: 60_000 });
    const plain = await one(sc, { priority: 5 });
    time += 1000;
    const res = await store.claim(sc, req({ limit: 10, workerId: 'pod', claimId: 'c1' }));
    expect(ids(res.jobs)).toEqual([due.id, plain.id, low.id]);
    expect(res).toMatchObject({ now: time, nextRunAt: later.runAt, paused: false });
    expect(res.blocked).toBeUndefined();
    expect(res.recovered).toBeUndefined();
    const tokens = res.jobs.map((j) => j.token);
    expect([...tokens].sort((a, b) => a - b)).toEqual(tokens);
    for (const j of res.jobs) {
      expect(j).toMatchObject({ state: 'active', attempt: 1, startedAt: time, workerId: 'pod', lastFinal: null, rev: 2 });
      expect(j.lease).toEqual({ owner: 'pod', token: j.token, expiresAt: time + 30_000, claimId: 'c1' });
      expect(await store.get(sc, j.id)).toEqual(j);
    }
    // the due delayed row is claimed straight from `delayed`
    expect((await row(due.seq))['state']).toBe('active');
  });

  it('claim: lifo, first, names with null, leaseMsByName, history host and hold', async () => {
    const sc = scope();
    const [a, b] = await many(sc, 2);
    expect(ids((await store.claim(sc, req({ order: 'lifo' }))).jobs)).toEqual([b!.id]);
    const f = await one(sc, { first: true });
    expect(ids((await store.claim(sc, req())).jobs)).toEqual([f.id]);
    expect(ids((await store.claim(sc, req())).jobs)).toEqual([a!.id]);
    const named = await one(sc, { name: 'slow' });
    const other = await one(sc, { name: 'other' });
    const anon = await one(sc);
    const res = await store.claim(sc, req({ limit: 10, names: ['slow', null], leaseMs: 1000, leaseMsByName: { slow: 5000 }, hold: true, history: { host: 'h1' } }));
    expect(ids(res.jobs)).toEqual([named.id, anon.id]);
    expect(res.jobs.map((j) => j.lease?.expiresAt)).toEqual([time + 5000, time + 1000]);
    expect(res.jobs.map((j) => j.lease?.held)).toEqual([true, true]);
    expect((await row(named.seq))['first_run_at']).toBeNull();
    expect((await attempts(named.seq))[0]).toMatchObject({ host: 'h1', outcome: 'running', worker_id: 'w1' });
    expect((await store.claim(sc, req({ limit: 10, names: [] }))).jobs).toEqual([]);
    expect(ids((await store.claim(sc, req({ limit: 10 }))).jobs)).toEqual([other.id]);
  });

  it('claim: a repeat with the same workerId and claimId returns its live jobs with recovered and claims nothing new', async () => {
    const sc = scope();
    await many(sc, 4);
    const first = await store.claim(sc, req({ limit: 2, claimId: 'same' }));
    const again = await store.claim(sc, req({ limit: 2, claimId: 'same' }));
    expect(again.recovered).toBe(true);
    expect(again.jobs).toEqual(first.jobs);
    expect((await store.counts(sc)).waiting).toBe(2);
    // another worker with the same claimId is an ordinary claim; an expired lease is not recovered
    expect((await store.claim(sc, req({ workerId: 'w2', claimId: 'same' }))).recovered).toBeUndefined();
    time += 30_000;
    const late = await store.claim(sc, req({ limit: 1, claimId: 'same' }));
    expect(late.recovered).toBeUndefined();
    expect(late.jobs).toHaveLength(1);
    expect(await attempts(first.jobs[0]!.seq)).toHaveLength(1);
  });

  it('claim: opens a running attempt row and caps the history as the memory store does', async () => {
    const sc = scope();
    const a = await one(sc);
    for (const token of [-5, -4]) await attemptRow(a, token, 'failed');
    await attemptRow(a, -3, 'running');
    time += 250;
    const got = (await store.claim(sc, req({ history: { max: 2 } }))).jobs[0]!;
    // three old rows plus the new one, cap 2: the two closed rows go, the orphaned running row stays
    expect((await attempts(a.seq)).map((r) => [r['token'], r['outcome']])).toEqual([[-3, 'running'], [got.token, 'running']]);
    expect(got.attemptsTruncated).toBe(2);
    expect((await attempts(a.seq))[1]).toMatchObject({ worker_id: 'w1', host: null, attempt: 1, cycle: 0, wait_ms: 250, started_at: time, last_renew_at: time, finished_at: null });
    // history false writes no row
    const b = await one(sc);
    await store.claim(sc, req({ history: false }));
    expect(await attempts(b.seq)).toEqual([]);
  });

  it('claim: a paused queue takes nothing and reports blocked only when waiting jobs are held back', async () => {
    const sc = scope();
    expect(await store.isPaused(sc)).toBe(false);
    expect(await store.setPaused(sc, false)).toEqual({ changed: false });
    expect(await store.setPaused(sc, true)).toEqual({ changed: true });
    expect(await store.setPaused(sc, true)).toEqual({ changed: false });
    expect(await store.isPaused(sc)).toBe(true);
    expect(await store.claim(sc, req())).toEqual({ jobs: [], now: time, nextRunAt: null, paused: false });
    const d = await one(sc, { delayMs: 500 });
    expect((await store.claim(sc, req())).blocked).toBeUndefined();
    time += 500;
    expect(await store.claim(sc, req())).toEqual({ jobs: [], now: time, nextRunAt: null, paused: true, blocked: { reason: 'paused' } });
    expect(await store.claim(sc, req({ names: ['x'] }))).toMatchObject({ paused: false });
    expect((await row(d.seq))['rev']).toBe(1);
    expect(await store.setPaused(sc, false)).toEqual({ changed: true });
    expect(ids((await store.claim(sc, req())).jobs)).toEqual([d.id]);
    await rejects(store.setPaused(sc, 'yes' as never));
  });

  it('claim: request checks, an out-of-range lease and an obliterating queue write nothing', async () => {
    const sc = scope();
    const a = await one(sc);
    for (const limit of [0, 1001, 2.5]) await rejects(store.claim(sc, req({ limit })));
    await rejects(store.claim(sc, req({ leaseMs: 0 })));
    await rejects(store.claim(sc, req({ extra: 1 } as never)));
    await rejects(store.claim(sc, req({ names: [1] as never })));
    await rejects(store.claim(sc, req({ leaseMsByName: { x: Number.MAX_SAFE_INTEGER } })));
    expect((await row(a.seq))['rev']).toBe(1);
    await pool.query(`UPDATE ${s}.queues SET obliterating = true WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    await expect(store.claim(sc, req())).rejects.toBeInstanceOf(QueueObliteratingError);
    expect((await row(a.seq))['rev']).toBe(1);
  });

  // The heavy run (CI) takes about 45 s on a fast machine: past the 30 s default, its claims would run on into the next tests.
  const heavy = process.env['SUREQ_PG_HEAVY'] === '1';
  it('pg: claim uses SKIP LOCKED and 100 workers receive disjoint jobs', { timeout: heavy ? 600_000 : 30_000 }, async () => {
    const repeats = heavy ? 1000 : 20;
    const shared = new pg.Pool({ connectionString: url, max: 40 });
    const pods = Array.from({ length: 4 }, () => new PostgresStore({ pool: shared, schema, listen: false }));
    try {
      await Promise.all(pods.map((p) => p.open()));
      const { sql } = await recordSql(() => pods[0]!.claim(scope(), req()));
      expect(sql).toHaveLength(1);
      expect(sql[0]).toMatch(/FOR UPDATE SKIP LOCKED/);
      for (let r = 0; r < repeats; r++) {
        const sc = scope();
        await pods[0]!.add(sc, Array.from({ length: 300 }, (_, i) => job(i % 10 === 0 ? { priority: i % 3 } : {})));
        const results = await Promise.all(
          Array.from({ length: 100 }, (_, w) => pods[w % 4]!.claim(sc, req({ workerId: `w${w}`, limit: 5 }))),
        );
        const got = results.flatMap((x) => ids(x.jobs));
        expect(new Set(got).size).toBe(got.length);
        const tokens = results.flatMap((x) => x.jobs.map((j) => j.token));
        expect(new Set(tokens).size).toBe(tokens.length);
        // a skipped row can leave a claimer short, never with a job twice; what is left is still claimable
        const rest = await pods[0]!.claim(sc, req({ limit: 1000 }));
        expect(got.length + rest.jobs.length).toBe(300);
      }
    } finally {
      await Promise.all(pods.map((p) => p.close()));
      await shared.end();
    }
  });

  it('pg: claim query uses jobs_claim_fifo, lifo claim uses jobs_claim_lifo (EXPLAIN, no Sort node)', async () => {
    const sc = scope();
    for (let i = 0; i < 4; i++) await many(sc, 1000, { priority: i });
    await many(sc, 200, { delayMs: 60_000 });
    const client = await pool.connect();
    try {
      await client.query(`VACUUM (ANALYZE) ${s}.jobs`);
      for (const [order, index] of [['fifo', 'jobs_claim_fifo'], ['lifo', 'jobs_claim_lifo']] as const) {
        const { sql } = await recordSql(() => store.claim(sc, req({ order, limit: 10, names: ['x', null], maxFormat: 3 })));
        const params = (await captureParams(() => store.claim(sc, req({ order, limit: 10, names: ['x', null], maxFormat: 3 }))))!;
        const plan = (await client.query(`EXPLAIN (FORMAT JSON) ${sql[0]}`, params)).rows[0]['QUERY PLAN'][0].Plan as PlanNode;
        expect(find(plan, (n) => n['Index Name'] === index), `${order} reads ${index}`).toBeDefined();
        // The waiting rows are read in index order and bounded by `limit`: no Sort node reads the claim index except
        // through a Limit. Rows locked FOR UPDATE keep no sort order for the planner, so the merge of the waiting and
        // the due delayed candidates (at most 2 x limit rows) is a top-N sort, and the due delayed rows are sorted.
        for (const sort of all(plan, (n) => n['Node Type'] === 'Sort')) {
          expect(unbounded(sort, index), `${order}: a Sort reads ${index} without a Limit`).toBe(false);
        }
        expect(all(plan, (n) => n['Index Name'] === 'jobs_delayed').length).toBeGreaterThan(0);
      }
    } finally {
      client.release(true);
    }
  });

  it('pg: due delayed job is claimed without any promotion job and no wake is sent for it', async () => {
    const sc = scope();
    const d = await one(sc, { delayMs: 1000 });
    const quiet = await recordSql(async () => {
      time += 1000;
      await new Promise((r) => setTimeout(r, 200));
    });
    expect(quiet.sql, 'nothing runs while the job comes due').toEqual([]);
    expect((await row(d.seq))['state']).toBe('delayed');
    const { result, sql } = await recordSql(() => store.claim(sc, req()));
    expect(ids(result.jobs)).toEqual([d.id]);
    expect(sql).toHaveLength(1);
    expect(sql[0]).not.toMatch(/notify/i);
    expect(sql[0]).not.toMatch(DDL);
    expect(sql[0]).not.toMatch(/SET LOCAL|\bnow\(\)|BEGIN/i);
    expect(sql[0]!.replace(new RegExp(`${s}\\.(jobs|queues|attempts|token_seq)`, 'g'), '')).not.toMatch(/\b(FROM|JOIN|INTO|UPDATE)\s+(jobs|queues|attempts)\b/i);
  });

  it('pg: claim skips records above maxFormat', async () => {
    const sc = scope();
    const v2 = await one(sc, { formatVersion: 2, priority: 9 });
    const v2due = await one(sc, { formatVersion: 2, delayMs: 10, priority: 9 });
    const v1 = await one(sc);
    time += 10;
    expect(ids((await store.claim(sc, req({ limit: 10, maxFormat: 1 }))).jobs)).toEqual([v1.id]);
    expect((await row(v2.seq))['rev']).toBe(1);
    expect((await row(v2due.seq))['state']).toBe('delayed');
    expect(ids((await store.claim(sc, req({ limit: 10, maxFormat: 2 }))).jobs)).toEqual([v2.id, v2due.id]);
  });

  it('pg: startedAt is the latest claim and firstRunAt the first', async () => {
    const sc = scope();
    const a = await one(sc);
    const held = await store.claim(sc, req({ hold: true }));
    expect((await row(a.seq))).toMatchObject({ started_at: time, first_run_at: null, lease_held: true });
    await requeue(a.seq);
    const t1 = (time += 100);
    await store.claim(sc, req());
    await requeue(a.seq);
    time += 100;
    const again = (await store.claim(sc, req())).jobs[0]!;
    expect(again.startedAt).toBe(time);
    expect(again.attempt).toBe(3);
    expect(again.token).toBeGreaterThan(held.jobs[0]!.token);
    expect(await row(a.seq)).toMatchObject({ started_at: time, first_run_at: t1, lease_held: false });
  });

  it('pg: connection kill mid-claim leaves no job half-claimed', async () => {
    const sc = scope();
    const jobs = await many(sc, 5);
    // a test-only trigger holds the claim inside its statement, after the job rows were changed
    await pool.query(`CREATE FUNCTION ${s}.hold_claim() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(30); RETURN NULL; END $$`);
    await pool.query(`CREATE TRIGGER hold_claim BEFORE INSERT ON ${s}.attempts FOR EACH STATEMENT EXECUTE FUNCTION ${s}.hold_claim()`);
    try {
      // caught from the start: the claim can fail before the kill's own answer is back
      const failed = store.claim(sc, req({ limit: 5, claimId: 'kill' })).then(() => undefined, (e: unknown) => e);
      let pid: number | undefined;
      for (let i = 0; i < 200 && pid === undefined; i++) {
        await new Promise((r) => setTimeout(r, 25));
        const { rows } = await pool.query(`SELECT pid FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query LIKE '%lease_claim_id%'`);
        pid = rows[0]?.pid;
      }
      expect(pid).toBeDefined();
      await pool.query('SELECT pg_terminate_backend($1)', [pid]);
      const error = await failed;
      expect(error).toBeInstanceOf(StoreUnavailableError);
      expect((error as StoreUnavailableError).outcomeUnknown).toBe(true);
    } finally {
      await pool.query(`DROP TRIGGER hold_claim ON ${s}.attempts`);
      await pool.query(`DROP FUNCTION ${s}.hold_claim()`);
    }
    for (const j of jobs) {
      expect(await row(j.seq)).toMatchObject({ state: 'waiting', rev: 1, token: 0, attempt: 0, lease_owner: null });
      expect(await attempts(j.seq)).toEqual([]);
    }
    // the repeat with the same claimId finds nothing applied and claims normally
    const retry = await store.claim(sc, req({ limit: 5, claimId: 'kill' }));
    expect(retry.recovered).toBeUndefined();
    expect(retry.jobs).toHaveLength(5);
  });

  it('pg: a claim whose claimable rows are all locked by a short write looks again and takes the job', async () => {
    const sc = scope();
    const j = await one(sc);
    const holder = await pool.connect();
    try {
      // a write holding the row for a moment, as a replace does
      await holder.query('BEGIN');
      await holder.query(`SELECT 1 FROM ${s}.jobs WHERE seq = $1 FOR UPDATE`, [j.seq]);
      const pending = store.claim(sc, req());
      await new Promise((r) => setTimeout(r, 15));
      await holder.query('COMMIT');
      expect(ids((await pending).jobs)).toEqual([j.id]);
    } finally {
      await holder.query('ROLLBACK').catch(() => {});
      holder.release();
    }
    // nothing claimable: one statement, no second look
    const { sql } = await recordSql(() => store.claim(scope(), req()));
    expect(sql).toHaveLength(1);
  });

  it('pg: setPaused upserts the queue row and bumps rev only on a change', async () => {
    const sc = scope();
    const read = async (): Promise<Record<string, unknown> | undefined> =>
      (await pool.query(`SELECT paused, rev::int, ${epochMs('updated_at')}::float8 AS updated_at FROM ${s}.queues WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue])).rows[0];
    expect(await store.setPaused(sc, true)).toEqual({ changed: true });
    expect(await read()).toEqual({ paused: true, rev: 1, updated_at: time });
    time += 5;
    await store.setPaused(sc, true);
    expect(await read()).toEqual({ paused: true, rev: 1, updated_at: time - 5 });
    await store.setPaused(sc, false);
    expect(await read()).toEqual({ paused: false, rev: 2, updated_at: time });
    const other = scope();
    expect(await store.setPaused(other, false)).toEqual({ changed: false });
    const many = await Promise.all(Array.from({ length: 10 }, () => store.setPaused(other, true)));
    expect(many.filter((r) => r.changed)).toHaveLength(1);
  });
});

describe('cancel cap', () => {
  it('cancel: the cap counts the closed row like the memory store, also past an orphaned running row', async () => {
    const sc = scope();
    const a = await one(sc);
    await attemptRow(a, -9, 'running');
    const got = (await store.claim(sc, req({ history: false }))).jobs[0]!;
    await attemptRow(a, got.token, 'running');
    expect(await store.cancel(sc, { id: a.id, history: { max: 1 } })).toEqual({ ok: true, previousState: 'active' });
    // the closed row is the oldest closed one, so the cap drops it and keeps the running row
    expect((await attempts(a.seq)).map((r) => [r['token'], r['outcome']])).toEqual([[-9, 'running']]);
    expect((await row(a.seq))['attempts_truncated']).toBe(1);
  });
});

type PlanNode = Record<string, unknown> & { Plans?: PlanNode[] };

function all(node: PlanNode, test: (n: PlanNode) => boolean): PlanNode[] {
  const out = test(node) ? [node] : [];
  for (const child of node.Plans ?? []) out.push(...all(child, test));
  return out;
}

function find(node: PlanNode, test: (n: PlanNode) => boolean): PlanNode | undefined {
  return all(node, test)[0];
}

/** True when `index` is scanned below `node` with no Limit node in between. */
function unbounded(node: PlanNode, index: string): boolean {
  return (node.Plans ?? []).some((child) => child['Node Type'] !== 'Limit' && (child['Index Name'] === index || unbounded(child, index)));
}

/** The parameters of the one statement `run` sends. */
async function captureParams(run: () => Promise<unknown>): Promise<unknown[] | undefined> {
  let params: unknown[] | undefined;
  const original = pg.Client.prototype.query;
  pg.Client.prototype.query = function (this: pg.Client, ...args: unknown[]) {
    if (Array.isArray(args[1])) params = args[1] as unknown[];
    return (original as (...a: unknown[]) => unknown).apply(this, args);
  } as never;
  try {
    await run();
  } finally {
    pg.Client.prototype.query = original;
  }
  return params;
}
