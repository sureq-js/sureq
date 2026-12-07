import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { InvalidTransactionError, Queue, StoreError, StoreUnavailableError } from '@sureq/core';
import type { AddOutcome, NewJob, Scope, SqlExecutor } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { QUEUE_ROW_ACQUIRE_MS } from '../src/ops/add-tx.js';
import { channelName } from '../src/sql/ident.js';
import { PostgresStore } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

let url: string;
let schema: string;
let pool: pg.Pool;
let store: PostgresStore;
const clients = new Set<pg.Client>();

beforeAll(async () => {
  url = await pgUrl();
  schema = freshSchema('txadd');
  pool = new pg.Pool({ connectionString: url, max: 4 });
  await migrate({ pool, schema });
  store = new PostgresStore({ connectionString: url, schema });
  await store.open();
});

afterAll(async () => {
  try {
    await Promise.all([...clients].map((c) => c.end().catch(() => {})));
    await store.close();
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const scope = (): Scope => ({ namespace: `ns-${randomUUID()}`, queue: 'q' });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3, ...over });
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function client(): Promise<pg.Client> {
  const c = new pg.Client({ connectionString: url });
  c.on('error', () => {});
  clients.add(c);
  await c.connect();
  return c;
}

/** A client inside a transaction; `end` commits or rolls back and closes it. */
async function begin(): Promise<{ c: pg.Client; end: (sql: 'COMMIT' | 'ROLLBACK') => Promise<void> }> {
  const c = await client();
  await c.query('BEGIN');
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

function record(h: SqlExecutor): { handle: SqlExecutor; texts: string[] } {
  const texts: string[] = [];
  return { texts, handle: { query: (t, v) => (texts.push(t), h.query(t, v)) } };
}

const visible = async (s: Scope, id: string): Promise<boolean> => (await store.get(s, id)) !== null;
const addOn = (s: Scope, jobs: NewJob[], handle: SqlExecutor, atomic?: boolean): Promise<AddOutcome[]> =>
  store.add(s, jobs, { transaction: handle, ...(atomic !== undefined && { atomic }) });

describe('add on a caller transaction', () => {
  it('txenqueue: wake-up notify fires only after commit', async () => {
    const s = scope();
    const listener = await client();
    const notes: number[] = [];
    // the channel also carries the event records of a publishing store: count the wake-ups only
    listener.on('notification', (n) => {
      if ((JSON.parse(n.payload ?? '{}') as { t?: unknown }).t === 'wake') notes.push(Date.now());
    });
    await listener.query(`LISTEN "${channelName(schema, s.namespace, s.queue)}"`);
    const queue = new Queue(s.queue, { store, namespace: s.namespace, logger: false });
    try {
      const tx = await begin();
      await queue.add({ n: 1 }, { transaction: tx.c });
      await sleep(200);
      expect(notes).toHaveLength(0);
      await tx.end('COMMIT');
      await expect.poll(() => notes.length, { timeout: 2000 }).toBe(1);

      const tx2 = await begin();
      await queue.add({ n: 2 }, { transaction: tx2.c });
      await tx2.end('ROLLBACK');
      await sleep(200);
      expect(notes).toHaveLength(1);
    } finally {
      await queue.close();
    }
  });

  it('txenqueue: a pool as the handle throws InvalidTransactionError', async () => {
    const s = scope();
    const queue = new Queue(s.queue, { store, namespace: s.namespace, logger: false });
    try {
      const err = await queue.add({ n: 1 }, { transaction: pool }).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(InvalidTransactionError);
      expect((err as InvalidTransactionError).reason).toBe('no-transaction');
      // InvalidTransactionError is no StoreError and carries no outcomeUnknown: it must not claim an unknown outcome
      expect((err as { outcomeUnknown?: unknown }).outcomeUnknown).not.toBe(true);
      expect((await store.counts(s)).waiting).toBe(0);
    } finally {
      await queue.close();
    }
  });

  it('txenqueue: two adds awaited together on one handle', async () => {
    const s = scope();
    const [existing] = await store.add(s, [job()]);
    const taken = (existing as { job: { id: string } }).job.id;
    const tx = await begin();
    const a = job();
    const b = job();
    const [plain, refused] = await Promise.all([
      addOn(s, [a], tx.c),
      addOn(s, [b, job({ id: taken, onDuplicate: 'reject' })], tx.c, true),
    ]);
    expect(plain.map((o) => o.status)).toEqual(['added']);
    expect(refused.map((o) => o.status)).toEqual(['not-applied', 'duplicate']);
    await tx.end('COMMIT');
    expect(await visible(s, a.id)).toBe(true);
    expect(await visible(s, b.id)).toBe(false);
  });

  it('txenqueue: the handle is checked once', async () => {
    const s = scope();
    const tx = await begin();
    const r = record(tx.c);
    await addOn(s, [job()], r.handle);
    const first = r.texts.splice(0);
    await addOn(s, [job()], r.handle);
    expect(first.some((t) => t.includes('to_regclass'))).toBe(true);
    expect(r.texts.some((t) => t.includes('to_regclass'))).toBe(false);
    await tx.end('ROLLBACK');
  });

  it('txenqueue: a duplicate of a job committed meanwhile is planned again', async () => {
    const s = scope();
    const x = job({ data: '"first"' });
    const tx1 = await begin();
    const tx2 = await begin();
    expect((await addOn(s, [x], tx1.c))[0]?.status).toBe('added');
    let settled = false;
    const second = addOn(s, [job({ id: x.id, data: '"second"', onDuplicate: 'replace' })], tx2.c).finally(() => (settled = true));
    await sleep(200);
    expect(settled).toBe(false);
    await tx1.end('COMMIT');
    const [out] = await second;
    expect(out?.status).toBe('duplicate');
    expect((out as { action: string }).action).toBe('replaced');
    await tx2.end('COMMIT');
    expect((await store.get(s, x.id))?.data).toBe('"second"');
  });

  it("txenqueue: the store's own adds are unaffected", async () => {
    const s = scope();
    const tx = await begin();
    const inTx = job();
    await addOn(s, [inTx], tx.c);
    const own = job();
    expect((await store.add(s, [own]))[0]?.status).toBe('added');
    expect(await visible(s, own.id)).toBe(true);
    expect(await visible(s, inTx.id)).toBe(false);
    await tx.end('ROLLBACK');
    expect(await visible(s, own.id)).toBe(true);
  });

  it('txenqueue: an aborted caller transaction is a StoreError', async () => {
    const s = scope();
    const tx = await begin();
    await tx.c.query('SELECT 1/0').catch(() => {});
    const err = await addOn(s, [job()], tx.c).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreError);
    expect(err).not.toBeInstanceOf(InvalidTransactionError);
    expect((err as StoreError).retryable).toBe(false);
    expect((err as StoreError).outcomeUnknown).toBe(false);
    await tx.end('ROLLBACK');
  });

  it("txenqueue: a caller's statement timeout rolls back the savepoint and leaves the transaction usable", async () => {
    const s = scope();
    const x = job();
    const tx1 = await begin();
    await addOn(s, [x], tx1.c);
    const tx2 = await begin();
    await tx2.c.query('SET LOCAL statement_timeout = 100');
    const err = await addOn(s, [job({ id: x.id })], tx2.c).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreError);
    expect(err).not.toBeInstanceOf(StoreUnavailableError);
    expect((err as StoreError).retryable).toBe(true);
    expect((err as StoreError).outcomeUnknown).toBe(false);
    await tx2.c.query('SET LOCAL statement_timeout = 0');
    await expect(tx2.c.query('SELECT 1')).resolves.toBeTruthy();
    const other = job();
    expect((await addOn(s, [other], tx2.c))[0]?.status).toBe('added');
    await tx1.end('ROLLBACK');
    await tx2.end('COMMIT');
    expect(await visible(s, other.id)).toBe(true);
  });

  it("txenqueue: a first add on a pool's only client goes ahead on the caller's transaction", async () => {
    const small = new pg.Pool({ connectionString: url, max: 1 });
    small.on('error', () => {});
    const own = new PostgresStore({ pool: small, schema, listen: false });
    await own.open();
    const s = scope();
    const held = await small.connect();
    try {
      await held.query('BEGIN');
      const x = job();
      const started = Date.now();
      const [out] = await own.add(s, [x], { transaction: held });
      expect(out?.status).toBe('added');
      expect(Date.now() - started).toBeLessThan(5000);
      await held.query('COMMIT');
    } finally {
      held.release();
    }
    try {
      expect((await own.counts(s)).waiting).toBe(1);
    } finally {
      await own.close();
      await small.end();
    }
  });

  it('txenqueue: a later add after the queue row went in on the handle does not wait on that row', async () => {
    const small = new pg.Pool({ connectionString: url, max: 2 });
    small.on('error', () => {});
    const own = new PostgresStore({ pool: small, schema, listen: false });
    await own.open();
    const s = scope();
    const held = await small.connect();
    const other = await small.connect();
    let released = false;
    try {
      await held.query('BEGIN');
      const x = job();
      expect((await own.add(s, [x], { transaction: held }))[0]?.status).toBe('added');
      // a client is free again: the store's pool would now wait on the row the caller's transaction inserted
      other.release();
      released = true;
      const y = job();
      const started = Date.now();
      expect((await own.add(s, [y], { transaction: held }))[0]?.status).toBe('added');
      expect(Date.now() - started).toBeLessThan(QUEUE_ROW_ACQUIRE_MS);
      await held.query('COMMIT');
    } finally {
      if (!released) other.release();
      held.release();
    }
    try {
      expect((await own.counts(s)).waiting).toBe(2);
    } finally {
      await own.close();
      await small.end();
    }
  });

  it("txenqueue: the store's queue-row insert gives up on a row the caller's transaction holds", async () => {
    const small = new pg.Pool({ connectionString: url, max: 2 });
    small.on('error', () => {});
    const own = new PostgresStore({ pool: small, schema, listen: false });
    await own.open();
    const s = scope();
    const held = await small.connect();
    const other = await small.connect();
    let released = false;
    try {
      await held.query('BEGIN');
      // two handle objects on one connection: the second knows nothing of what the first inserted
      const first: SqlExecutor = { query: (t, v) => held.query(t, v) };
      const second: SqlExecutor = { query: (t, v) => held.query(t, v) };
      expect((await own.add(s, [job()], { transaction: first }))[0]?.status).toBe('added');
      other.release();
      released = true;
      const started = Date.now();
      expect((await own.add(s, [job()], { transaction: second }))[0]?.status).toBe('added');
      expect(Date.now() - started).toBeLessThan(5000);
      await held.query('COMMIT');
    } finally {
      if (!released) other.release();
      held.release();
    }
    try {
      expect((await own.counts(s)).waiting).toBe(2);
      // the client that gave up went back to the pool usable
      await expect(small.query('SELECT 1')).resolves.toBeTruthy();
    } finally {
      await own.close();
      await small.end();
    }
  });

  it('txenqueue: an open transaction that added to a queue does not hold up its pause or resume', async () => {
    const s = scope();
    const queue = new Queue(s.queue, { store, namespace: s.namespace, logger: false });
    const tx = await begin();
    try {
      await queue.add({ n: 1 }, { transaction: tx.c });
      const late = sleep(2000).then(() => 'waited' as const);
      expect(await Promise.race([queue.pause().then(() => 'done' as const), late])).toBe('done');
      expect(await Promise.race([queue.resume().then(() => 'done' as const), late])).toBe('done');
    } finally {
      await tx.end('COMMIT');
      await queue.close();
    }
    expect((await store.counts(s)).waiting).toBe(1);
  });

  it('txenqueue: an obliterate waits for an open transaction that added to the queue', async () => {
    const s = scope();
    const tx = await begin();
    await addOn(s, [job()], tx.c);
    let settled = false;
    const wiping = store.obliterate(s, { force: true, limit: 100 }).finally(() => (settled = true));
    await sleep(300);
    expect(settled).toBe(false);
    await tx.end('COMMIT');
    await wiping;
    for (;;) if ((await store.obliterate(s, { force: true, limit: 100 })).done) break;
    expect((await store.counts(s)).waiting).toBe(0);
  });

  it('txenqueue: an add after an obliterate does not hold the queue row', async () => {
    const s = scope();
    const first = await begin();
    await addOn(s, [job()], first.c);
    await first.end('COMMIT');
    for (;;) if ((await store.obliterate(s, { force: true, limit: 100 })).done) break;
    const tx = await begin();
    try {
      await addOn(s, [job()], tx.c);
      const plain = store.add(s, [job()]);
      const late = sleep(2000).then(() => 'waited' as const);
      expect(await Promise.race([plain.then(() => 'done' as const), late])).toBe('done');
    } finally {
      await tx.end('COMMIT');
    }
    expect((await store.counts(s)).waiting).toBe(2);
  });
});
