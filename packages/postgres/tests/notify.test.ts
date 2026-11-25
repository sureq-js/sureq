import { randomBytes, randomUUID } from 'node:crypto';
import { createConnection, createServer, type Server, type Socket } from 'node:net';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue, StoreError, StoreRequestError, StoreUnavailableError } from '@sureq/core';
import type { ClaimRequest, NewJob, Scope, StoreEvent } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { END_GRACE_MS } from '../src/connection.js';
import { channelName } from '../src/sql/ident.js';
import { PostgresStore, type PostgresStoreOptions } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { recordSql } from './helpers/record.js';

let url: string;
let pool: pg.Pool;
let schema: string;
const made: string[] = [];
const stores: PostgresStore[] = [];

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 6 });
  schema = freshSchema('notify');
  made.push(schema);
  await migrate({ pool, schema });
});

afterAll(async () => {
  try {
    await Promise.all(stores.map((s) => s.close()));
    for (const s of made) await dropSchema(url, s);
  } finally {
    await pool.end();
  }
});

const scope = (queue = 'q'): Scope => ({ namespace: `ns-${randomUUID()}`, queue });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3, ...over });
const app = (): string => `sq-notify-${randomBytes(4).toString('hex')}`;
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function eventually(check: () => boolean | Promise<boolean>, ms = 5000): Promise<boolean> {
  const end = Date.now() + ms;
  for (;;) {
    if (await check()) return true;
    if (Date.now() > end) return false;
    await sleep(10);
  }
}

async function open(over: Partial<PostgresStoreOptions> = {}): Promise<PostgresStore> {
  const where = over.pool ? {} : { connectionString: url };
  const store = new PostgresStore({ ...where, schema, ...over } as PostgresStoreOptions);
  stores.push(store);
  await store.open();
  return store;
}

/** A raw listener on one queue's channel; `times` holds the arrival of each notification. */
async function rawListen(sc: Scope, onNote: () => void = () => {}): Promise<{ times: number[]; end: () => Promise<void> }> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  const times: number[] = [];
  client.on('notification', () => {
    times.push(Date.now());
    onNote();
  });
  await client.query(`LISTEN "${channelName(sc.namespace, sc.queue)}"`);
  return { times, end: () => client.end() };
}

const waitingCount = async (sc: Scope): Promise<number> =>
  Number(
    (await pool.query(`SELECT count(*)::int AS n FROM "${schema}".jobs WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]))
      .rows[0].n,
  );

async function listenerPid(applicationName: string): Promise<number | undefined> {
  const { rows } = await pool.query(
    `SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND query LIKE 'LISTEN%'`,
    [applicationName],
  );
  return rows[0]?.pid as number | undefined;
}

/**
 * A TCP proxy in front of the test server: `cut` drops every connection and stops accepting new ones; `freeze` keeps
 * them open but passes nothing on, either way, like a peer that has gone silent.
 */
async function proxy(): Promise<{ url: string; accepted: () => number; cut: () => Promise<void>; freeze: () => void; reopen: () => Promise<void>; end: () => Promise<void> }> {
  const target = new URL(url);
  const sockets = new Set<Socket>();
  const pairs: [Socket, Socket][] = [];
  let accepted = 0;
  let server: Server;
  let port = 0;
  const start = (): Promise<void> =>
    new Promise((resolve) => {
      server = createServer((inbound) => {
        accepted++;
        const outbound = createConnection(Number(target.port || 5432), target.hostname);
        sockets.add(inbound);
        sockets.add(outbound);
        inbound.on('error', () => {});
        outbound.on('error', () => {});
        inbound.on('close', () => outbound.destroy());
        outbound.on('close', () => inbound.destroy());
        inbound.pipe(outbound).pipe(inbound);
        pairs.push([inbound, outbound]);
      });
      server.listen(port, '127.0.0.1', () => {
        port = (server.address() as { port: number }).port;
        resolve();
      });
    });
  await start();
  const stop = (): Promise<void> =>
    new Promise((resolve) => {
      for (const s of sockets) s.destroy();
      sockets.clear();
      server.close(() => resolve());
    });
  const via = new URL(url);
  via.hostname = '127.0.0.1';
  via.port = String(port);
  const freeze = (): void => {
    for (const [inbound, outbound] of pairs) {
      inbound.unpipe(outbound);
      outbound.unpipe(inbound);
      inbound.pause();
      outbound.pause();
    }
  };
  return { url: via.toString(), accepted: () => accepted, cut: stop, freeze, reopen: start, end: stop };
}

describe('notify', () => {
  it('pg: wake NOTIFY is delivered only after commit; a burst of 1000 adds sends far fewer than 1000 notifies and loses none', async () => {
    // after commit: each notification already sees the job it announces, on the fast and the slow path
    const plain = await open({ wakeCoalesceMs: 0 });
    const a = scope();
    const seen: Promise<number>[] = [];
    const raw = await rawListen(a, () => seen.push(waitingCount(a)));
    try {
      await plain.add(a, [job({ id: 'one' })]);
      expect(await eventually(() => seen.length >= 1)).toBe(true);
      expect(await seen[0]).toBe(1);
      // a replace goes through the transaction of the slow path
      await plain.add(a, [job({ id: 'one', onDuplicate: 'replace' }), job({ id: 'two' })]);
      expect(await eventually(() => seen.length >= 2)).toBe(true);
      expect(await seen[1]).toBe(2);
    } finally {
      await raw.end();
    }

    // a burst: leading and trailing notifies only, and the last one follows every commit
    const store = await open();
    const b = scope();
    const counts: Promise<number>[] = [];
    const burst = await rawListen(b, () => counts.push(waitingCount(b)));
    try {
      await Promise.all(Array.from({ length: 1000 }, () => store.add(b, [job()])));
      await sleep(300);
      expect(burst.times.length).toBeGreaterThan(0);
      expect(burst.times.length).toBeLessThan(200);
      expect(Math.max(...(await Promise.all(counts)))).toBe(1000);
    } finally {
      await burst.end();
    }

    // a store subscriber hears the burst too
    const c = scope();
    let wakes = 0;
    const off = await store.subscribe(c, () => void wakes++);
    await Promise.all(Array.from({ length: 50 }, () => store.add(c, [job()])));
    expect(await eventually(() => wakes > 0)).toBe(true);
    await off();
  });

  it('pg: an immediate retry, a release and sweep to waiting, a redrive and a resume each wake; other writes do not', async () => {
    let time = 1_700_000_000_000;
    const store = await open({ wakeCoalesceMs: 0, clock: () => time });
    const sc = scope();
    const raw = await rawListen(sc);
    const req = (): ClaimRequest => ({ workerId: 'w', limit: 1, leaseMs: 1000, claimId: randomUUID() });
    const claimOne = async () => (await store.claim(sc, req())).jobs[0]!;
    /** The notifications `run` caused, once they have had time to arrive. */
    const wakesOf = async (run: () => Promise<unknown>): Promise<number> => {
      const before = raw.times.length;
      await run();
      await sleep(150);
      return raw.times.length - before;
    };
    try {
      expect(await wakesOf(() => store.add(sc, [job({ maxAttempts: 9 })]))).toBe(1);
      let j = await claimOne();
      expect(await wakesOf(() => store.fail(sc, { id: j.id, token: j.token, error: 'e', retryInMs: 0 }))).toBe(1);
      j = await claimOne();
      expect(await wakesOf(() => store.fail(sc, { id: j.id, token: j.token, error: 'e', retryInMs: 5000 }))).toBe(0);
      time += 6000;
      j = await claimOne();
      expect(await wakesOf(() => store.release(sc, { id: j.id, token: j.token, refundAttempt: false, handlerStarted: true }))).toBe(1);
      j = await claimOne();
      expect(await wakesOf(() => store.release(sc, { id: j.id, token: j.token, refundAttempt: false, handlerStarted: true, delayMs: 5000 }))).toBe(0);
      time += 6000;
      j = await claimOne();
      time += 2000;
      expect(await wakesOf(() => store.sweep(sc, { limit: 10, maxCrashes: 9, failError: 'stalled', poisonError: 'poison' }))).toBe(1);
      expect(await wakesOf(() => store.sweep(sc, { limit: 10, maxCrashes: 9, failError: 'stalled', poisonError: 'poison' }))).toBe(0);
      j = await claimOne();
      expect(await wakesOf(() => store.complete(sc, { id: j.id, token: j.token, result: null }))).toBe(0);
      expect(await wakesOf(() => store.add(sc, [job({ id: 'f', maxAttempts: 1 })]))).toBe(1);
      j = await claimOne();
      await store.fail(sc, { id: j.id, token: j.token, error: 'e' });
      expect(await wakesOf(() => store.redrive(sc, { ids: ['f'], limit: 1 }))).toBe(1);
      expect(await wakesOf(() => store.setPaused(sc, true))).toBe(0);
      expect(await wakesOf(() => store.setPaused(sc, false))).toBe(1);
      expect(await wakesOf(() => store.setPaused(sc, false))).toBe(0);
    } finally {
      await raw.end();
    }
  });

  it('pg: listener reconnects after connection kill and triggers a resync', async () => {
    const name = app();
    const store = await open({ applicationName: name });
    const sc = scope();
    let wakes = 0;
    const off = await store.subscribe(sc, () => void wakes++);
    const pid = await listenerPid(name);
    expect(pid).toBeTypeOf('number');
    await pool.query('SELECT pg_terminate_backend($1)', [pid]);
    // the re-check after the reconnect, with no add at all
    expect(await eventually(() => wakes >= 1)).toBe(true);
    let next: number | undefined;
    expect(await eventually(async () => (next = await listenerPid(name)) !== undefined && next !== pid)).toBe(true);
    const before = wakes;
    await store.add(sc, [job()]);
    expect(await eventually(() => wakes > before)).toBe(true);
    await off();
  });

  it('pg: per-queue channel does not wake a pod serving other queues', async () => {
    const store = await open();
    const a = scope('a');
    const b = { namespace: a.namespace, queue: 'b' };
    expect(channelName(a.namespace, 'a')).toMatch(/^sureq_[0-9a-f]{24}$/);
    expect(channelName(a.namespace, 'a')).not.toBe(channelName(a.namespace, 'b'));
    let wakes = 0;
    const off = await store.subscribe(a, () => void wakes++);
    await store.add(b, [job()]);
    await sleep(300);
    expect(wakes).toBe(0);
    await store.add(a, [job()]);
    expect(await eventually(() => wakes > 0)).toBe(true);
    await off();
    // unsubscribe stops the wakes, and a second subscriber of a channel keeps it alive when the first leaves
    let other = 0;
    const one = await store.subscribe(a, () => void wakes++);
    const two = await store.subscribe(a, () => void other++);
    await one();
    const was = wakes;
    await store.add(a, [job()]);
    expect(await eventually(() => other > 0)).toBe(true);
    await sleep(100);
    expect(wakes).toBe(was);
    await two();
  });

  it('pg: nothing holds a transaction open while a handler runs', async () => {
    const name = app();
    const store = await open({ applicationName: name });
    const sc = scope();
    const queue = new Queue(sc.queue, { store, namespace: sc.namespace, logger: false });
    const open_: number[] = [];
    let done = 0;
    const worker = queue.process(
      async () => {
        await sleep(50);
        const { rows } = await pool.query(
          `SELECT count(*)::int AS n FROM pg_stat_activity WHERE application_name = $1 AND state LIKE 'idle in transaction%'`,
          [name],
        );
        open_.push(rows[0].n as number);
      },
      { concurrency: 3 },
    );
    worker.on('completed', () => void done++);
    try {
      await queue.addBulk(Array.from({ length: 6 }, () => ({ data: {} })));
      expect(await eventually(() => done === 6, 20_000)).toBe(true);
      expect(open_).toEqual([0, 0, 0, 0, 0, 0]);
    } finally {
      await queue.close();
    }
  });

  it('pg: idle workers issue <= 1 query per pollIntervalMs', async () => {
    const store = await open();
    const sc = scope();
    // the worker alone: no scheduler loop
    const queue = new Queue(sc.queue, { store, namespace: sc.namespace, logger: false, scheduler: { enabled: false } });
    const poll = 200;
    const worker = queue.process(async () => {}, {
      pollMin: poll, pollMax: poll, pollJitter: 0, sweepInterval: '1d', heartbeatInterval: '1d',
    });
    try {
      await sleep(500);
      const window = 2000;
      const { sql } = await recordSql(() => sleep(window));
      expect(sql.length).toBeLessThanOrEqual(window / poll + 1);
      expect(worker.state).toBe('running');
    } finally {
      await queue.close();
    }
  });

  it('pg: a pool of two connections runs concurrency 10 to completion', async () => {
    const small = new pg.Pool({ connectionString: url, max: 2 });
    try {
      const store = await open({ pool: small });
      const sc = scope();
      const queue = new Queue(sc.queue, { store, namespace: sc.namespace, logger: false });
      // the listener is a connection of its own, made from a copy of the pool's settings
      let wakes = 0;
      const off = await store.subscribe(sc, () => void wakes++);
      let done = 0;
      const worker = queue.process(async () => sleep(10), { concurrency: 10 });
      worker.on('completed', () => void done++);
      try {
        await queue.addBulk(Array.from({ length: 40 }, () => ({ data: {} })));
        expect(await eventually(() => done === 40, 30_000)).toBe(true);
        expect(small.totalCount).toBeLessThanOrEqual(2);
        expect(wakes).toBeGreaterThan(0);
        expect(small.options.max).toBe(2);
      } finally {
        await off();
        await queue.close();
        await store.close();
      }
    } finally {
      await small.end();
    }
  });

  it('pg: close during in-flight claims and listener backoff leaves no open handle', async () => {
    const rejections: unknown[] = [];
    const onRejection = (e: unknown): void => void rejections.push(e);
    process.on('unhandledRejection', onRejection);
    const via = await proxy();
    try {
      const name = app();
      const store = new PostgresStore({ connectionString: url, schema, applicationName: name, listen: { connectionString: via.url } });
      await store.open();
      const sc = scope();
      await store.add(sc, Array.from({ length: 20 }, () => job()));
      await store.subscribe(sc, () => {});
      expect(via.accepted()).toBe(1);
      // the listener loses its connection and cannot reach the server: it waits to reconnect
      await via.cut();
      await sleep(250);
      const req = (): ClaimRequest => ({ workerId: 'w', limit: 2, leaseMs: 30_000, claimId: randomUUID() });
      const claims = Array.from({ length: 8 }, () => store.claim(sc, req()));
      await store.close();
      await Promise.allSettled(claims);
      // nothing tries to reconnect once closed
      await via.reopen();
      const after = via.accepted();
      await sleep(800);
      expect(via.accepted()).toBe(after);
      const { rows } = await pool.query(`SELECT count(*)::int AS n FROM pg_stat_activity WHERE application_name = $1`, [name]);
      expect(rows[0].n).toBe(0);
      await sleep(20);
      expect(rejections).toEqual([]);
    } finally {
      process.off('unhandledRejection', onRejection);
      await via.end();
    }
  });

  it('pg: close returns within the grace period when the server behind the listener has gone silent', async () => {
    const via = await proxy();
    try {
      const store = new PostgresStore({ connectionString: url, schema, listen: { connectionString: via.url } });
      await store.open();
      await store.subscribe(scope(), () => {});
      expect(via.accepted()).toBe(1);
      // the server never sees the listener's goodbye, and never answers it: end() alone would wait for the OS
      via.freeze();
      const started = Date.now();
      await store.close();
      expect(Date.now() - started).toBeLessThan(END_GRACE_MS + 1_500);
    } finally {
      await via.end();
    }
  });

  it('pg: a subscriber that throws or returns a rejected promise neither stops the others nor leaves an unhandled rejection', async () => {
    const rejections: unknown[] = [];
    const onRejection = (e: unknown): void => void rejections.push(e);
    process.on('unhandledRejection', onRejection);
    try {
      const store = await open({ wakeCoalesceMs: 0 });
      const sc = scope();
      let calm = 0;
      const offs = [
        await store.subscribe(sc, () => {
          throw new Error('sync');
        }),
        await store.subscribe(sc, (async () => {
          throw new Error('async');
        }) as () => void),
        await store.subscribe(sc, () => void calm++),
      ];
      await store.add(sc, [job()]);
      expect(await eventually(() => calm > 0)).toBe(true);
      await sleep(50);
      expect(rejections).toEqual([]);
      for (const off of offs) await off();
    } finally {
      process.off('unhandledRejection', onRejection);
    }
  });

  it('pg: errors never contain SQL text or payload', async () => {
    const own = freshSchema('nerr');
    made.push(own);
    await migrate({ pool, schema: own });
    await pool.query(`ALTER TABLE "${own}".jobs ADD CONSTRAINT sq_no_boom CHECK (name IS DISTINCT FROM 'boom')`);
    const marker = `MARKER-${randomBytes(6).toString('hex')}`;
    const leaks = (e: unknown): string[] => {
      const text = `${(e as Error).message} ${String(e)}`;
      return [marker, 'SELECT', 'INSERT', 'WITH ', '$1'].filter((s) => text.includes(s));
    };
    const name = app();
    const store = await open({ schema: own, applicationName: name });
    const sc = scope();
    const constraint = await store.add(sc, [job({ name: 'boom', data: JSON.stringify(marker) })]).catch((e: unknown) => e);
    expect(constraint).toBeInstanceOf(StoreError);
    expect(leaks(constraint)).toEqual([]);

    // a connection lost in the middle of a statement
    await store.add(sc, [job()]);
    const holder = await pool.connect();
    try {
      await holder.query('BEGIN');
      await holder.query(`SELECT 1 FROM "${own}".queues WHERE namespace = $1 AND queue = $2 FOR UPDATE`, [sc.namespace, sc.queue]);
      const pending = store.add(sc, [job({ data: JSON.stringify(marker) })]).catch((e: unknown) => e);
      let pid: number | undefined;
      expect(
        await eventually(async () => {
          const { rows } = await pool.query(
            `SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock'`,
            [name],
          );
          pid = rows[0]?.pid as number | undefined;
          return pid !== undefined;
        }),
      ).toBe(true);
      await pool.query('SELECT pg_terminate_backend($1)', [pid]);
      const lost = await pending;
      expect(lost).toBeInstanceOf(StoreUnavailableError);
      expect(leaks(lost)).toEqual([]);
    } finally {
      await holder.query('ROLLBACK').catch(() => {});
      holder.release();
    }
  });
});

const START = { connected: true, gap: false };

/** Subscribe `store` to the records of `sc`; the records and statuses it hears, in arrival order. */
async function hear(store: PostgresStore, sc: Scope): Promise<{ events: StoreEvent[]; statuses: { connected: boolean; gap: boolean }[]; off: () => Promise<void> }> {
  const events: StoreEvent[] = [];
  const statuses: { connected: boolean; gap: boolean }[] = [];
  const off = await store.subscribeEvents(sc, { onEvent: (e) => void events.push(e), onStatus: (s) => void statuses.push(s) });
  return { events, statuses, off };
}

describe('pg events', () => {
  it('pg events: a record from store A reaches a subscriber on store B', async () => {
    const b = await open();
    await b.open({ publish: true, podId: 'B' });
    const a = await open();
    await a.open({ publish: true, podId: 'A' });
    const sc = scope();
    const heard = await hear(b, sc);
    expect(heard.statuses).toEqual([START]);
    const since = await a.now();
    const [out] = await a.add(sc, [job()]);
    const added = (out as { job: { id: string; rev: number } }).job;
    expect(await eventually(() => heard.events.length > 0)).toBe(true);
    const [e] = heard.events;
    expect(e).toEqual({ queue: sc.queue, jobId: added.id, op: 'add', to: 'waiting', rev: added.rev, attempt: 0, at: e!.at, podId: 'A' });
    expect(e!.at).toBeGreaterThanOrEqual(since);
    expect(heard.statuses).toEqual([START]);
    await heard.off();
    // unsubscribed: nothing more arrives
    await a.add(sc, [job()]);
    await sleep(200);
    expect(heard.events).toHaveLength(1);
  });

  it('pg events: wake and event payloads reach only their own subscribers', async () => {
    const store = await open();
    const sc = scope();
    const channel = channelName(sc.namespace, sc.queue);
    let wakes = 0;
    const offWake = await store.subscribe(sc, () => void wakes++);
    const heard = await hear(store, sc);
    const notify = (payload: string): Promise<unknown> => pool.query('SELECT pg_notify($1, $2)', [channel, payload]);
    const record = (j: string): string => JSON.stringify({ t: 'ev', q: sc.queue, j, o: 'add', s: 'waiting', v: 1, a: 0, at: 5, p: 'X' });

    await notify('{"t":"wake"}');
    expect(await eventually(() => wakes === 1)).toBe(true);
    // undecodable payloads, then one record: one connection delivers in order, so the others arrived before it
    for (const bad of ['not json', '[]', 'null', '{"t":"ev"}', '{"t":"ev","q":"q","o":"add","v":"1","at":5,"p":"X"}', '{"t":"other"}']) await notify(bad);
    await notify(record('one'));
    expect(await eventually(() => heard.events.length > 0)).toBe(true);
    expect(heard.events).toEqual([{ queue: sc.queue, jobId: 'one', op: 'add', to: 'waiting', rev: 1, attempt: 0, at: 5, podId: 'X' }]);
    expect(wakes).toBe(1);

    // the channel stays listened while the event subscriber needs it
    await offWake();
    await notify(record('two'));
    expect(await eventually(() => heard.events.length === 2)).toBe(true);
    // and wakes keep their own subscribers once the event subscriber leaves
    const offAgain = await store.subscribe(sc, () => void wakes++);
    await heard.off();
    await notify(record('three'));
    await notify('{"t":"wake"}');
    expect(await eventually(() => wakes === 2)).toBe(true);
    expect(heard.events.map((e) => e.jobId)).toEqual(['one', 'two']);
    await offAgain();
  });

  it('pg events: a killed listener reports a gap and reconnects', async () => {
    const name = app();
    const store = await open({ applicationName: name });
    await store.open({ publish: true, podId: 'A' });
    const sc = scope();
    const heard = await hear(store, sc);
    const pid = await listenerPid(name);
    expect(pid).toBeTypeOf('number');
    await pool.query('SELECT pg_terminate_backend($1)', [pid]);
    expect(await eventually(() => heard.statuses.length >= 3)).toBe(true);
    expect(heard.statuses).toEqual([START, { connected: false, gap: true }, { connected: true, gap: true }]);
    const [out] = await store.add(sc, [job()]);
    const id = (out as { job: { id: string } }).job.id;
    expect(await eventually(() => heard.events.some((e) => e.jobId === id && e.op === 'add'))).toBe(true);
    expect(heard.statuses).toHaveLength(3);
    await heard.off();
  });

  it('pg events: listen false declares no events', async () => {
    const listening = new PostgresStore({ pool, schema });
    expect(listening.capabilities).toMatchObject({ notify: true, events: true });
    const quiet = await open({ pool, listen: false });
    expect(quiet.capabilities).toMatchObject({ notify: false, events: false });
    const refused = await quiet.subscribeEvents(scope(), { onEvent: () => {}, onStatus: () => {} }).catch((e: unknown) => e);
    expect(refused).toBeInstanceOf(StoreRequestError);
  });
});
