import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { StoreRequestError, type AddOutcome, type JobRecord, type NewJob, type NewSchedule, type Scope } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { channelName } from '../src/sql/ident.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// The event records the store publishes with pg_notify on the queue's channel, as a raw listener hears them.

let url: string;
let pool: pg.Pool;
let schema: string;
let store: PostgresStore;
let silent: PostgresStore;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 6 });
  schema = freshSchema('events');
  await migrate({ pool, schema });
  store = new PostgresStore({ pool, schema, listen: false, applicationName: 'app-a' });
  await store.open({ publish: true, podId: 'A' });
  silent = new PostgresStore({ pool, schema, listen: false });
  await silent.open();
});

afterAll(async () => {
  try {
    await store.close();
    await silent.close();
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const scope = (): Scope => ({ namespace: `ns-${randomUUID()}`, queue: 'q' });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3, ...over });
const LEASE = 30_000;
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** A payload as sent: short keys, absent fields left out. */
type Payload = Record<string, unknown>;

interface Heard {
  /** Every parsed event payload, in arrival order. */
  events: Payload[];
  /** How many wake-ups arrived. */
  wakes: () => number;
  /** Wait for the first unconsumed record of `jobId` (null: a queue record) with op `o`, consume and return it. */
  take: (jobId: string | null, o: string) => Promise<Payload>;
  end: () => Promise<void>;
}

async function listen(sc: Scope): Promise<Heard> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  const events: Payload[] = [];
  let wakes = 0;
  client.on('notification', (msg) => {
    const p = JSON.parse(msg.payload ?? 'null') as Payload;
    if (p['t'] === 'ev') events.push(p);
    else wakes++;
  });
  await client.query(`LISTEN "${channelName(schema, sc.namespace, sc.queue)}"`);
  const match = (jobId: string | null, o: string) => (e: Payload) => e['o'] === o && (jobId === null ? !('j' in e) : e['j'] === jobId);
  return {
    events,
    wakes: () => wakes,
    async take(jobId, o) {
      const end = Date.now() + 5000;
      while (!events.some(match(jobId, o))) {
        if (Date.now() > end) throw new Error(`no ${o} record for ${jobId ?? 'the queue'}; heard ${JSON.stringify(events)}`);
        await sleep(5);
      }
      return events.splice(events.findIndex(match(jobId, o)), 1)[0]!;
    },
    end: () => client.end(),
  };
}

/** Run `body` with a listener on a fresh scope. */
async function heard(body: (sc: Scope, h: Heard) => Promise<void>): Promise<void> {
  const sc = scope();
  const h = await listen(sc);
  try {
    await body(sc, h);
  } finally {
    await h.end();
  }
}

function added(o: AddOutcome | undefined): JobRecord {
  expect(o?.status).toBe('added');
  return (o as { job: JobRecord }).job;
}

async function claimOne(sc: Scope, leaseMs = LEASE): Promise<JobRecord> {
  const res = await store.claim(sc, { workerId: 'w1', limit: 1, leaseMs, claimId: randomUUID() });
  expect(res.jobs).toHaveLength(1);
  return res.jobs[0]!;
}

/** The record matches the stored job: rev, attempt and state; `at` is a store time integer; `p` is the writer's. */
async function stored(sc: Scope, e: Payload, want: Payload): Promise<void> {
  const rec = await store.get(sc, String(e['j']));
  expect(e).toMatchObject({ t: 'ev', q: sc.queue, p: 'A', ...want });
  expect(Number.isInteger(e['at'])).toBe(true);
  if (rec) expect(e).toMatchObject({ v: rec.rev, a: rec.attempt, s: rec.state });
}

const scheduleInput = (key: string, over: Partial<NewSchedule> = {}): NewSchedule => ({
  formatVersion: 1, key, kind: 'every', everyMs: 60_000, anchorAt: 0, template: { name: null, data: '{}', opts: {} },
  overlap: 'skip', maxQueued: 10, paused: false, nextRunAt: 60_000, lastFiredFor: null, lastJobId: null, queuedTicks: [],
  runCount: 0, definitionHash: 'h', definitionVersion: 0, ...over,
});

describe('pg events: each op publishes the record the contract table lists', () => {
  it('add and fireSchedule', async () => {
    await heard(async (sc, h) => {
      const a = added((await store.add(sc, [job()]))[0]);
      await stored(sc, await h.take(a.id, 'add'), { j: a.id, s: 'waiting', v: 1, a: 0 });
      const d = added((await store.add(sc, [job({ delayMs: 60_000 })]))[0]);
      const ed = await h.take(d.id, 'add');
      await stored(sc, ed, { s: 'delayed' });
      expect(ed).not.toHaveProperty('f');
      expect(ed).not.toHaveProperty('w');
      expect(ed).not.toHaveProperty('r');
      // each duplicate action against the waiting holder
      for (const [onDuplicate, action] of [['ignore', 'ignored'], ['replace', 'replaced'], ['reject', 'rejected']] as const) {
        const [out] = await store.add(sc, [job({ id: a.id, onDuplicate })]);
        expect(out?.status).toBe('duplicate');
        await stored(sc, await h.take(a.id, 'add'), { f: 'waiting', s: 'waiting', r: `duplicate:${action}` });
      }
      // a batch through the slow path: one input meets the holder, the other is new
      const fresh = job();
      await store.add(sc, [job({ id: a.id, onDuplicate: 'ignore' }), fresh]);
      await stored(sc, await h.take(a.id, 'add'), { r: 'duplicate:ignored' });
      await stored(sc, await h.take(fresh.id, 'add'), { s: 'waiting', v: 1 });

      const now = await store.now();
      const first: NewJob = { id: `sched:first:${now}`, data: '{}', formatVersion: 1, maxAttempts: 1, runAt: now, onDuplicate: 'ignore' };
      expect((await store.putSchedule(sc, { schedule: scheduleInput('first'), expectedRev: null, firstJob: first })).ok).toBe(true);
      await stored(sc, await h.take(first.id, 'add'), { s: 'waiting' });
      const put = await store.putSchedule(sc, { schedule: scheduleInput('tick', { nextRunAt: now }), expectedRev: null });
      if (!put.ok) throw new Error('putSchedule');
      const tick: NewJob = { id: `sched:tick:${now}`, data: '{}', formatVersion: 1, maxAttempts: 1, runAt: now, onDuplicate: 'ignore' };
      const fired = await store.fireSchedule(sc, { key: 'tick', expectedRev: put.schedule.rev, mode: 'tick', nextRunAt: now + 60_000, job: tick });
      expect(fired.outcome).toBe('fired');
      const ef = await h.take(tick.id, 'fireSchedule');
      await stored(sc, ef, { s: 'waiting', v: 1, a: 0 });
      expect(ef).not.toHaveProperty('f');
    });
  });

  it('claim, complete and fail', async () => {
    await heard(async (sc, h) => {
      const a = added((await store.add(sc, [job()]))[0]);
      const held = await claimOne(sc);
      await stored(sc, await h.take(a.id, 'claim'), { f: 'waiting', s: 'active', w: 'w1', v: held.rev, a: 1 });
      expect((await store.complete(sc, { id: a.id, token: held.token, result: null })).ok).toBe(true);
      await stored(sc, await h.take(a.id, 'complete'), { f: 'active', s: 'completed', w: 'w1' });

      const b = added((await store.add(sc, [job({ maxAttempts: 2 })]))[0]);
      let lease = await claimOne(sc);
      expect((await store.fail(sc, { id: b.id, token: lease.token, error: '"x"', retryInMs: 60_000 })).ok).toBe(true);
      const retry = await h.take(b.id, 'fail');
      await stored(sc, retry, { f: 'active', s: 'delayed', w: 'w1', a: 1 });
      expect(retry).not.toHaveProperty('r');

      const c = added((await store.add(sc, [job({ maxAttempts: 1 })]))[0]);
      lease = await claimOne(sc);
      expect(lease.id).toBe(c.id);
      expect((await store.fail(sc, { id: c.id, token: lease.token, error: '"x"', deadLetter: {} })).ok).toBe(true);
      await stored(sc, await h.take(c.id, 'fail'), { f: 'active', s: 'failed', w: 'w1', r: 'dead-letter' });

      const d = added((await store.add(sc, [job({ maxAttempts: 1 })]))[0]);
      lease = await claimOne(sc);
      expect((await store.fail(sc, { id: d.id, token: lease.token, error: '"x"', deadLetter: false })).ok).toBe(true);
      const plain = await h.take(d.id, 'fail');
      await stored(sc, plain, { s: 'failed' });
      expect(plain).not.toHaveProperty('r');
    });
  });

  it('release and sweep', async () => {
    await heard(async (sc, h) => {
      const a = added((await store.add(sc, [job()]))[0]);
      let lease = await claimOne(sc);
      const rel = { refundAttempt: true, handlerStarted: false } as const;
      expect((await store.release(sc, { id: a.id, token: lease.token, ...rel, reason: 'pause' })).ok).toBe(true);
      await stored(sc, await h.take(a.id, 'release'), { f: 'active', s: 'waiting', w: 'w1', r: 'pause', a: 0 });
      lease = await claimOne(sc);
      expect((await store.release(sc, { id: a.id, token: lease.token, ...rel, delayMs: 60_000, reason: 'snooze' })).ok).toBe(true);
      await stored(sc, await h.take(a.id, 'release'), { f: 'active', s: 'delayed', r: 'snooze' });

      const b = added((await store.add(sc, [job({ maxAttempts: 3 })]))[0]);
      await claimOne(sc, 1);
      await sleep(10);
      const sweepReq = { limit: 10, maxCrashes: 3, failError: '"stalled"', poisonError: '"poison"' };
      expect((await store.sweep(sc, sweepReq)).swept.map((j) => j.id)).toEqual([b.id]);
      const back = await h.take(b.id, 'sweep');
      await stored(sc, back, { f: 'active', s: 'waiting', w: 'w1' });
      expect(back).not.toHaveProperty('r');

      const c = added((await store.add(sc, [job({ maxAttempts: 1 })]))[0]);
      await store.update(sc, { id: b.id, expectedRev: (await store.get(sc, b.id))!.rev, patch: { delayMs: 60_000 } });
      await claimOne(sc, 1);
      await sleep(10);
      expect((await store.sweep(sc, { ...sweepReq, deadLetter: {} })).swept.map((j) => j.id)).toEqual([c.id]);
      await stored(sc, await h.take(c.id, 'sweep'), { f: 'active', s: 'failed', w: 'w1', r: 'dead-letter' });
    });
  });

  it('cancel, remove, update and redrive', async () => {
    await heard(async (sc, h) => {
      const a = added((await store.add(sc, [job()]))[0]);
      const up = await store.update(sc, { id: a.id, expectedRev: a.rev, patch: { delayMs: 60_000 } });
      expect(up.ok).toBe(true);
      await stored(sc, await h.take(a.id, 'update'), { f: 'waiting', s: 'delayed', v: a.rev + 1 });
      expect((await store.cancel(sc, { id: a.id })).ok).toBe(true);
      const ec = await h.take(a.id, 'cancel');
      await stored(sc, ec, { f: 'delayed', s: 'cancelled' });
      const before = (await store.get(sc, a.id))!;
      expect((await store.remove(sc, { id: a.id })).removed).toBe(true);
      const er = await h.take(a.id, 'remove');
      expect(er).toMatchObject({ t: 'ev', q: sc.queue, p: 'A', f: 'cancelled', v: before.rev });
      expect(er).not.toHaveProperty('s');
      expect(er).not.toHaveProperty('a');

      const b = added((await store.add(sc, [job()]))[0]);
      const lease = await claimOne(sc);
      expect((await store.cancel(sc, { id: b.id })).ok).toBe(true);
      await stored(sc, await h.take(b.id, 'cancel'), { f: 'active', s: 'cancelled', v: lease.rev + 1 });

      const c = added((await store.add(sc, [job({ maxAttempts: 1 })]))[0]);
      const l2 = await claimOne(sc);
      await store.fail(sc, { id: c.id, token: l2.token, error: '"x"', deadLetter: {} });
      const out = await store.redrive(sc, { ids: [c.id], limit: 1 });
      expect(out[0]?.status).toBe('redriven');
      await stored(sc, await h.take(c.id, 'redrive'), { f: 'failed', s: 'waiting', a: 0 });
    });
  });

  it('setProgress and setPaused', async () => {
    await heard(async (sc, h) => {
      const a = added((await store.add(sc, [job()]))[0]);
      const lease = await claimOne(sc);
      await h.take(a.id, 'add');
      await h.take(a.id, 'claim');
      expect((await store.setProgress(sc, { id: a.id, token: lease.token, progress: '"quiet"', publish: false })).ok).toBe(true);
      expect((await store.setProgress(sc, { id: a.id, token: lease.token, progress: '{"n":1}' })).ok).toBe(true);
      await stored(sc, await h.take(a.id, 'setProgress'), { f: 'active', s: 'active', w: 'w1', g: '{"n":1}', v: lease.rev + 2, a: 1 });
      expect((await store.setProgress(sc, { id: a.id, token: lease.token, progress: new TextEncoder().encode('7') })).ok).toBe(true);
      await stored(sc, await h.take(a.id, 'setProgress'), { g: '7', v: lease.rev + 3 });
      // the quiet write published nothing: once a later record of the job is heard, an earlier one would be too
      expect((await store.complete(sc, { id: a.id, token: lease.token, result: null })).ok).toBe(true);
      await h.take(a.id, 'complete');
      expect(h.events.filter((e) => e['j'] === a.id)).toEqual([]);

      expect(await store.setPaused(sc, true)).toEqual({ changed: true });
      const p = await h.take(null, 'setPaused');
      expect(p).toMatchObject({ t: 'ev', q: sc.queue, p: 'A', r: 'paused' });
      expect(Number.isInteger(p['v'])).toBe(true);
      expect(await store.setPaused(sc, true)).toEqual({ changed: false });
      expect(await store.setPaused(sc, false)).toEqual({ changed: true });
      const r = await h.take(null, 'setPaused');
      expect(r).toMatchObject({ r: 'resumed' });
      expect(r['v']).toBe(Number(p['v']) + 1);
      await sleep(100);
      expect(h.events.filter((e) => e['o'] === 'setPaused')).toEqual([]);
    });
  });
});

describe('pg events', () => {
  it('pg events: a rolled-back atomic add publishes nothing', async () => {
    await heard(async (sc, h) => {
      const holder = added((await store.add(sc, [job()]))[0]);
      await h.take(holder.id, 'add');
      const [x, z] = [job(), job()];
      const out = await store.add(sc, [x, job({ id: holder.id, onDuplicate: 'reject' }), z], { atomic: true });
      expect(out.map((o) => o.status)).toEqual(['not-applied', 'duplicate', 'not-applied']);
      // a later committed write of each job: any record of the refused batch would have arrived first
      for (const j of [x, z]) {
        added((await store.add(sc, [j]))[0]);
        await h.take(j.id, 'add');
      }
      expect((await store.cancel(sc, { id: holder.id })).ok).toBe(true);
      await h.take(holder.id, 'cancel');
      expect(h.events).toEqual([]);
    });
  });

  it('pg events: oversize progress is reduced and still delivered', async () => {
    await heard(async (sc, h) => {
      const a = added((await store.add(sc, [job()]))[0]);
      const lease = await claimOne(sc);
      expect((await store.setProgress(sc, { id: a.id, token: lease.token, progress: JSON.stringify('x'.repeat(9000)) })).ok).toBe(true);
      const e = await h.take(a.id, 'setProgress');
      await stored(sc, e, { s: 'active', w: 'w1' });
      expect(e).not.toHaveProperty('g');
      // a progress that cannot be text in Postgres is left out the same way
      expect((await store.setProgress(sc, { id: a.id, token: lease.token, progress: Uint8Array.of(0x41, 0, 0x42) })).ok).toBe(true);
      expect(await h.take(a.id, 'setProgress')).not.toHaveProperty('g');
    });
  });

  it('pg events: publish false sends no event notification but still wakes', async () => {
    await heard(async (sc, h) => {
      const a = added((await silent.add(sc, [job()]))[0]);
      expect((await silent.claim(sc, { workerId: 'w1', limit: 1, leaseMs: LEASE, claimId: randomUUID() })).jobs).toHaveLength(1);
      await silent.setPaused(sc, true);
      // a publishing write of the same job: once heard, the silent writes' records would have arrived first
      await store.cancel(sc, { id: a.id });
      await h.take(a.id, 'cancel');
      expect(h.events).toEqual([]);
      expect(h.wakes()).toBeGreaterThan(0);
    });
  });

  it('pg events: completing a job that keep 0 deletes still publishes completed', async () => {
    await heard(async (sc, h) => {
      const a = added((await store.add(sc, [job()]))[0]);
      const lease = await claimOne(sc);
      expect((await store.complete(sc, { id: a.id, token: lease.token, result: null, retention: { discard: true } })).ok).toBe(true);
      expect(await store.get(sc, a.id)).toBeNull();
      const e = await h.take(a.id, 'complete');
      expect(e).toMatchObject({ t: 'ev', q: sc.queue, p: 'A', f: 'active', s: 'completed', w: 'w1', v: lease.rev + 1, a: 1 });
    });
  });

  it('pg events: open refuses a podId over 200 UTF-8 bytes', async () => {
    const other = new PostgresStore({ pool, schema, listen: false });
    try {
      await expect(other.open({ publish: true, podId: 'p'.repeat(201) })).rejects.toBeInstanceOf(StoreRequestError);
      // 101 two-byte characters: 202 bytes
      await expect(other.open({ publish: true, podId: '\u00e9'.repeat(101) })).rejects.toBeInstanceOf(StoreRequestError);
      await expect(other.open({ publish: true, podId: 42 as unknown as string })).rejects.toBeInstanceOf(StoreRequestError);
      await other.open({ publish: true, podId: 'p'.repeat(200) });
    } finally {
      await other.close();
    }
  });

  it('pg events: open refuses a publish that is not a boolean', async () => {
    const other = new PostgresStore({ pool, schema, listen: false });
    try {
      for (const publish of ['yes', 1, 0, null]) {
        await expect(other.open({ publish: publish as unknown as boolean }), String(publish)).rejects.toBeInstanceOf(StoreRequestError);
      }
      await other.open({ publish: false });
    } finally {
      await other.close();
    }
  });

  it('pg events: a later open applies its options and the podId defaults to the applicationName', async () => {
    const other = new PostgresStore({ pool, schema, listen: false, applicationName: 'app-b' });
    try {
      await other.open();
      await heard(async (sc, h) => {
        const quiet = added((await other.add(sc, [job()]))[0]);
        await other.open({ publish: true });
        const loud = added((await other.add(sc, [job()]))[0]);
        expect(await h.take(loud.id, 'add')).toMatchObject({ p: 'app-b' });
        expect(h.events.filter((e) => e['j'] === quiet.id)).toEqual([]);
        await other.open({ publish: false });
        await other.cancel(sc, { id: loud.id });
        await store.cancel(sc, { id: quiet.id });
        await h.take(quiet.id, 'cancel');
        expect(h.events).toEqual([]);
      });
    } finally {
      await other.close();
    }
  });
});
