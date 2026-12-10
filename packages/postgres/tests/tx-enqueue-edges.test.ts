import { randomBytes, randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { InvalidTransactionError, JobNotFoundError, Queue, StoreError, StoreUnavailableError } from '@sureq/core';
import type { NewJob, Scope, StoreEvent } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// Adds on a caller's transaction at its edges: the caller's own timeouts and isolation, a commit that comes late, a
// connection that dies or was closed, a role without grants and a driver with its own type parsers.

let url: string;
let schema: string;
/** A scratch schema for the caller's own rows, beside SureQ's. */
let own: string;
let pool: pg.Pool;
let store: PostgresStore;
const clients = new Set<pg.Client>();
const queues: Queue[] = [];

beforeAll(async () => {
  url = await pgUrl();
  schema = freshSchema('txedge');
  own = freshSchema('txown');
  pool = new pg.Pool({ connectionString: url, max: 6 });
  pool.on('error', () => {});
  await migrate({ pool, schema });
  await pool.query(`CREATE SCHEMA "${own}"`);
  await pool.query(`CREATE TABLE "${own}".rows (id text PRIMARY KEY)`);
  await pool.query(`CREATE TABLE "${own}".skew (k text PRIMARY KEY, v int NOT NULL)`);
  await pool.query(`INSERT INTO "${own}".skew VALUES ('a', 0), ('b', 0)`);
  store = new PostgresStore({ connectionString: url, schema });
  await store.open({ publish: true, podId: 'edges' });
});

afterAll(async () => {
  try {
    await Promise.all(queues.map((q) => q.close()));
    await Promise.all([...clients].map((c) => c.end().catch(() => {})));
    await store.close();
    await dropSchema(url, schema);
    await dropSchema(url, own);
  } finally {
    await pool.end();
  }
});

const scope = (): Scope => ({ namespace: `ns-${randomUUID()}`, queue: 'q' });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3, ...over });
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
const code = (e: unknown): unknown => (e as { code?: unknown }).code;

async function client(config: pg.ClientConfig = {}): Promise<pg.Client> {
  const c = new pg.Client({ connectionString: url, ...config });
  c.on('error', () => {});
  clients.add(c);
  await c.connect();
  return c;
}

/** A client inside a transaction; `end` commits or rolls back and closes it. */
async function begin(
  opts: { config?: pg.ClientConfig; sql?: string } = {},
): Promise<{ c: pg.Client; end: (sql: 'COMMIT' | 'ROLLBACK') => Promise<void> }> {
  const c = await client(opts.config);
  await c.query(opts.sql ?? 'BEGIN');
  return {
    c,
    end: async (sql) => {
      try {
        await c.query(sql);
      } finally {
        clients.delete(c);
        await c.end();
      }
    },
  };
}

function queueOf(s: Scope, finishedPollMs?: number): Queue {
  const q = new Queue(s.queue, {
    store,
    namespace: s.namespace,
    logger: false,
    ...(finishedPollMs !== undefined && { events: { finishedPollMs } }),
  });
  queues.push(q);
  return q;
}

/** The caller's own row, inserted on its transaction. */
async function ownRow(c: pg.Client): Promise<string> {
  const id = randomUUID();
  await c.query(`INSERT INTO "${own}".rows (id) VALUES ($1)`, [id]);
  return id;
}

const ownCommitted = async (id: string): Promise<boolean> =>
  (await pool.query(`SELECT 1 FROM "${own}".rows WHERE id = $1`, [id])).rowCount === 1;
const visible = async (s: Scope, id: string): Promise<boolean> => (await store.get(s, id)) !== null;

/** A second session holding the scope's queue row `FOR UPDATE`, which every add on the scope reads `FOR SHARE`. */
async function holdQueueRow(s: Scope): Promise<{ release: () => Promise<void> }> {
  // the queue row exists before the hold, so the add never inserts it on the store's pool
  await store.add(s, [job()]);
  const holder = await pool.connect();
  await holder.query('BEGIN');
  const { rowCount } = await holder.query(`SELECT 1 FROM "${schema}".queues WHERE namespace = $1 AND queue = $2 FOR UPDATE`, [
    s.namespace,
    s.queue,
  ]);
  expect(rowCount).toBe(1);
  return {
    release: async () => {
      try {
        await holder.query('ROLLBACK');
      } finally {
        holder.release();
      }
    },
  };
}

async function timedOut(setting: string): Promise<void> {
  const s = scope();
  const queue = queueOf(s);
  const hold = await holdQueueRow(s);
  const tx = await begin();
  try {
    const mine = await ownRow(tx.c);
    await tx.c.query(`SET LOCAL ${setting} = '100ms'`);
    const id = randomUUID();
    const err = await queue.add({ n: 1 }, { id, transaction: tx.c }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreError);
    expect(err).not.toBeInstanceOf(StoreUnavailableError);
    expect((err as StoreError).outcomeUnknown).toBe(false);
    expect((err as StoreError).retryable).toBe(true);
    await expect(tx.c.query('SELECT 1')).resolves.toBeTruthy();
    await tx.end('COMMIT');
    expect(await ownCommitted(mine)).toBe(true);
    expect(await visible(s, id)).toBe(false);
  } finally {
    await hold.release();
  }
}

describe('add on a caller transaction, at its edges', () => {
  it('txenqueue: db error inside add rolls back savepoint and keeps user transaction usable', async () => {
    await timedOut('lock_timeout');
  });

  it("txenqueue: the caller's statement_timeout surfaces as a retryable StoreError", async () => {
    await timedOut('statement_timeout');
  });

  it('txenqueue: serializable commit failure rolls back the job', async () => {
    const s = scope();
    const queue = queueOf(s);
    // the queue row exists before either snapshot is taken
    await store.add(s, [job()]);
    const level = 'BEGIN ISOLATION LEVEL SERIALIZABLE';
    const t1 = await begin({ sql: level });
    const t2 = await begin({ sql: level });
    await t1.c.query(`SELECT sum(v) FROM "${own}".skew`);
    await t2.c.query(`SELECT sum(v) FROM "${own}".skew`);
    await t1.c.query(`UPDATE "${own}".skew SET v = v + 1 WHERE k = 'a'`);
    await t2.c.query(`UPDATE "${own}".skew SET v = v + 1 WHERE k = 'b'`);
    const j1 = (await queue.add({ n: 1 }, { transaction: t1.c })).job;
    const j2 = (await queue.add({ n: 2 }, { transaction: t2.c })).job;
    await expect(t1.c.query('SELECT 1')).resolves.toBeTruthy();
    await expect(t2.c.query('SELECT 1')).resolves.toBeTruthy();
    const commits = await Promise.allSettled([t1.end('COMMIT'), t2.end('COMMIT')]);
    const failed = commits.flatMap((r, i) => (r.status === 'rejected' ? [{ i, e: r.reason as unknown }] : []));
    expect(failed).toHaveLength(1);
    expect(code(failed[0]!.e)).toBe('40001');
    const [lost, kept] = failed[0]!.i === 0 ? [j1, j2] : [j2, j1];
    expect(await visible(s, lost.id)).toBe(false);
    expect(await visible(s, kept.id)).toBe(true);
  });

  it('txenqueue: long transaction commit claimable and may missed only by changedSince polling', async () => {
    const s = scope();
    const queue = queueOf(s);
    const heard: StoreEvent[] = [];
    const off = await store.subscribeEvents(s, { onEvent: (e) => void heard.push(e), onStatus: () => {} });
    try {
      const start = await store.changedSince!(s, { cursor: null, limit: 1000, lookbackMs: 0 });
      if (start.expired) throw new Error('never expired');
      const tx = await begin();
      const mine = await ownRow(tx.c);
      const x = (await queue.add({ n: 'x' }, { transaction: tx.c })).job;
      await sleep(5);
      const y = (await queue.add({ n: 'y' })).job;
      const page = await store.changedSince!(s, { cursor: start.cursor, limit: 1000, lookbackMs: 0 });
      if (page.expired) throw new Error('never expired');
      expect(page.changes.map((c) => c.jobId)).toEqual([y.id]);
      expect(heard.some((e) => e.jobId === x.id)).toBe(false);
      await expect(tx.c.query('SELECT 1')).resolves.toBeTruthy();
      await tx.end('COMMIT');
      expect(await ownCommitted(mine)).toBe(true);
      // the documented limit: X's change is older than the cursor, so a poll without lookback never returns it
      const after = await store.changedSince!(s, { cursor: page.cursor, limit: 1000, lookbackMs: 0 });
      if (after.expired) throw new Error('never expired');
      expect(after.changes.map((c) => c.jobId)).not.toContain(x.id);
      // the event record went out with the commit
      await expect.poll(() => heard.some((e) => e.jobId === x.id && e.op === 'add'), { timeout: 5000 }).toBe(true);
      const claimed = await store.claim(s, { workerId: 'w', limit: 10, leaseMs: 30_000, claimId: randomUUID() });
      expect(claimed.jobs.map((j) => j.id)).toContain(x.id);
    } finally {
      await off();
    }
  });

  it('txenqueue: crash add and commit leaves no job', async () => {
    const s = scope();
    const queue = queueOf(s);
    const c = await client();
    await c.query('BEGIN');
    const { rows } = await c.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
    const pid = rows[0]!.pid;
    const id = randomUUID();
    expect((await queue.add({ n: 1 }, { id, transaction: c })).added).toBe(true);
    const ended = new Promise<void>((resolve) => c.once('end', () => resolve()));
    await pool.query('SELECT pg_terminate_backend($1)', [pid]);
    await ended;
    clients.delete(c);
    await expect(c.query('COMMIT')).rejects.toBeTruthy();
    expect(await queue.getJob(id)).toBeNull();
    expect((await queue.add({ n: 2 }, { id })).added).toBe(true);
    expect((await queue.getJob(id))?.data).toEqual({ n: 2 });
  });

  it('txenqueue: an aborted transaction throws StoreError', async () => {
    const s = scope();
    const queue = queueOf(s);
    const tx = await begin();
    await tx.c.query('SELECT 1/0').catch(() => {});
    const err = await queue.add({ n: 1 }, { transaction: tx.c }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreError);
    expect(err).not.toBeInstanceOf(InvalidTransactionError);
    expect((err as StoreError).message).toContain('25P02');
    expect((err as StoreError).outcomeUnknown).toBe(false);
    await tx.end('ROLLBACK');
  });

  it('txenqueue: a closed client throws StoreUnavailableError and starts no outage', async () => {
    const s = scope();
    const queue = queueOf(s);
    // the queue is opened and format-checked first, so the failure can only be the handle's
    await queue.add({ n: 0 });
    const outages: unknown[] = [];
    queue.on('storeDisconnected', (e) => void outages.push(e));
    const c = await client();
    await c.query('BEGIN');
    clients.delete(c);
    await c.end();
    const err = await queue.add({ n: 1 }, { transaction: c }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreUnavailableError);
    expect((err as StoreError).outcomeUnknown).toBe(false);
    await sleep(100);
    expect(outages).toEqual([]);
    expect(queue.connectionState).toBe('connected');
    expect((await queue.add({ n: 2 })).added).toBe(true);
  });

  it('txenqueue: finished on a rolled-back add rejects JobNotFoundError', async () => {
    const s = scope();
    const queue = queueOf(s, 250);
    const tx = await begin();
    const { job: added } = await queue.add({ n: 1 }, { transaction: tx.c });
    await tx.end('ROLLBACK');
    const err = await added.finished({ timeoutMs: 5000 }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(JobNotFoundError);
  });

  it('txenqueue: a role without grants throws StoreError and keeps the transaction usable', async () => {
    const s = scope();
    const queue = queueOf(s);
    const role = `sq_norole_${randomBytes(4).toString('hex')}`;
    await pool.query(`CREATE ROLE "${role}" NOLOGIN`);
    try {
      // the role may write the caller's own rows, and nothing of SureQ's
      await pool.query(`GRANT USAGE ON SCHEMA "${own}" TO "${role}"`);
      await pool.query(`GRANT SELECT, INSERT ON "${own}".rows TO "${role}"`);
      const tx = await begin();
      await tx.c.query(`SET LOCAL ROLE "${role}"`);
      const mine = await ownRow(tx.c);
      const id = randomUUID();
      const err = await queue.add({ n: 1 }, { id, transaction: tx.c }).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(StoreError);
      expect(err).not.toBeInstanceOf(StoreUnavailableError);
      expect((err as StoreError).message).toContain('42501');
      expect((err as StoreError).outcomeUnknown).toBe(false);
      await expect(tx.c.query('SELECT 1')).resolves.toBeTruthy();
      await tx.end('COMMIT');
      expect(await ownCommitted(mine)).toBe(true);
      expect(await visible(s, id)).toBe(false);
    } finally {
      await pool.query(`DROP OWNED BY "${role}"`);
      await pool.query(`DROP ROLE "${role}"`);
    }
  });

  it('txenqueue: a handle with its own type parsers', async () => {
    const s = scope();
    const queue = queueOf(s);
    const INT8 = 20;
    const TIMESTAMPTZ = 1184;
    const types = {
      getTypeParser: ((oid: number, format?: 'text' | 'binary') => {
        if (oid === INT8) return (v: string) => BigInt(v);
        if (oid === TIMESTAMPTZ) return (v: string) => v;
        return pg.types.getTypeParser(oid, format as 'text');
      }) as pg.CustomTypesConfig['getTypeParser'],
    };
    const tx = await begin({ config: { types } });
    // the handle does parse as configured
    const probe = await tx.c.query('SELECT 1::int8 AS n, clock_timestamp() AS t');
    expect(typeof probe.rows[0].n).toBe('bigint');
    expect(typeof probe.rows[0].t).toBe('string');
    const mine = await ownRow(tx.c);
    const { job: added } = await queue.add({ n: 1 }, { delay: 1000, transaction: tx.c });
    expect(typeof added.seq).toBe('number');
    expect(typeof added.runAt).toBe('number');
    expect(typeof added.createdAt).toBe('number');
    expect(Number.isSafeInteger(added.seq)).toBe(true);
    expect(added.runAt).toBe(added.createdAt + 1000);
    await expect(tx.c.query('SELECT 1')).resolves.toBeTruthy();
    await tx.end('COMMIT');
    expect(await ownCommitted(mine)).toBe(true);
    const stored = await queue.getJob(added.id);
    expect(stored?.seq).toBe(added.seq);
    expect(stored?.runAt).toBe(added.runAt);
    expect(stored?.createdAt).toBe(added.createdAt);
  });

  it('txenqueue: delay measured add statement, not transaction start', async () => {
    const s = scope();
    const queue = queueOf(s);
    const tx = await begin();
    const mine = await ownRow(tx.c);
    const { rows } = await tx.c.query<{ ms: string }>('SELECT floor(extract(epoch from now()) * 1000)::bigint AS ms');
    const started = Number(rows[0]!.ms);
    await tx.c.query('SELECT pg_sleep(0.3)');
    const { job: added } = await queue.add({ n: 1 }, { delay: 1000, transaction: tx.c });
    expect(added.createdAt).toBeGreaterThanOrEqual(started + 300);
    expect(added.runAt).toBeGreaterThanOrEqual(started + 1300);
    expect(added.runAt).toBe(added.createdAt + 1000);
    await expect(tx.c.query('SELECT 1')).resolves.toBeTruthy();
    await tx.end('COMMIT');
    expect(await ownCommitted(mine)).toBe(true);
    expect((await queue.getJob(added.id))?.runAt).toBe(added.runAt);
  });
});
