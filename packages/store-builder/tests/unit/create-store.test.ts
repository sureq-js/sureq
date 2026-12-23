import { MemoryStore, STORE_CONTRACT_VERSION, StoreRequestError, type NewJob, type NewSchedule, type Scope, type Store } from '@sureq/core';
import { describe, expect, it } from 'vitest';
import { createStore, type StoreBackend } from '../../src/index.js';
import { MapBackend, newMapData } from '../helpers/map-backend.js';

const METHODS = [
  'open', 'close', 'now', 'add', 'claim', 'renew', 'complete', 'fail', 'release', 'sweep', 'cancel', 'remove', 'update', 'get', 'list', 'counts',
  'setPaused', 'isPaused', 'stats', 'getAttempts', 'clean', 'obliterate', 'redrive', 'setProgress', 'registerWorker', 'heartbeatWorker',
  'unregisterWorker', 'listWorkers', 'purgeWorkers', 'ensureNamespaceMeta', 'getNamespaceMeta', 'putSchedule', 'getSchedule',
  'listSchedules', 'deleteSchedule', 'listDueSchedules', 'fireSchedule',
] as const satisfies readonly (keyof Store)[];
// Fails to compile when the contract gains a method this list does not have; the optional channels are left out, as in the kit.
type Unlisted = Exclude<keyof Store, 'contractVersion' | 'capabilities' | 'subscribe' | 'subscribeEvents' | 'changedSince' | (typeof METHODS)[number]>;
const _complete: [Unlisted] extends [never] ? true : false = true;
void _complete;

const s: Scope = { namespace: 'ns', queue: 'q' };
const job = (id: string, over: Partial<NewJob> = {}): NewJob => ({ id, data: '1', formatVersion: 1, maxAttempts: 1, ...over });
const ZERO = { waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0, cancelled: 0, blocked: 0 };

async function opened(backend: StoreBackend): Promise<Store> {
  const store = createStore(backend);
  await store.open();
  return store;
}

describe('createStore', () => {
  it('builder: a store from createStore has all 37 contract methods and contract version 1', () => {
    const store = createStore(new MapBackend()) as unknown as Record<string, unknown>;
    expect(METHODS).toHaveLength(37);
    for (const name of METHODS) expect(typeof store[name], name).toBe('function');
    expect(store['contractVersion']).toBe(STORE_CONTRACT_VERSION);
    expect(STORE_CONTRACT_VERSION).toBe(1);
  });

  it('builder: capabilities set transactions true, notify only with both subscribe and notify, and pass durable, shared and limits through', () => {
    const plain = createStore(new MapBackend());
    expect(Object.isFrozen(plain.capabilities)).toBe(true);
    expect(plain.capabilities).toMatchObject({ transactions: true, notify: false, skipLocked: false, durable: false, shared: false });
    expect(plain.subscribe).toBeUndefined();

    const full = createStore(new MapBackend({ notify: true, capabilities: { durable: true, shared: true, skipLocked: true, limits: { maxIdBytes: 100, maxClaimLimit: 50 } } }));
    expect(full.capabilities).toMatchObject({ transactions: true, notify: true, skipLocked: true, durable: true, shared: true, limits: { maxIdBytes: 100, maxClaimLimit: 50 } });
    expect(typeof full.subscribe).toBe('function');

    const half = new MapBackend({ notify: true });
    delete half.subscribe;
    expect(createStore(half).capabilities.notify).toBe(false);
    expect(createStore(half).subscribe).toBeUndefined();
  });

  it('builder: counts and stats use countJobs when the backend has it, and answer the same as by scanning', async () => {
    const answers = [];
    for (const count of [false, true]) {
      const store = await opened(new MapBackend({ count, clock: () => 1000 }));
      await store.add(s, [job('dead'), job('gone')]);
      for (const { id, token } of (await store.claim(s, { workerId: 'w', claimId: 'c', limit: 2, leaseMs: 1000 })).jobs) await store.fail(s, { id, token, error: '{}' });
      // a re-added id moves its dead letter to history, where it still counts as one
      await store.add(s, [job('dead'), job('later', { delayMs: 50 })]);
      answers.push([{ ...(await store.counts(s)) }, await store.stats(s, {})]);
    }
    expect(answers[1]).toEqual(answers[0]);
    expect(answers[1]![0]).toMatchObject({ waiting: 1, delayed: 1, failed: 1 });
    expect(answers[1]![1]).toMatchObject({ deadLetters: 2 });
  });

  it('builder: a count also keeps only the newest superseded records of reused ids, apart from the live jobs', async () => {
    for (const count of [false, true]) {
      const store = await opened(new MapBackend({ count, clock: () => 1000 }));
      const seqs: number[] = [];
      for (const id of ['r', 'r', 'r', 'r', 'r', 'other']) {
        await store.add(s, [job(id)]);
        const [rec] = (await store.claim(s, { workerId: 'w', claimId: `c${seqs.length}`, limit: 1, leaseMs: 30_000, history: { max: 10 } })).jobs;
        await store.complete(s, { id, token: rec!.token, result: 'r' });
        seqs.push(rec!.seq);
      }
      // r and other are live; r#1 to r#4 are superseded
      const kept = async (): Promise<number[]> => (await Promise.all(seqs.map(async (seq) => ((await store.getAttempts(s, { id: `r#${seq}` })).attempts.length > 0 ? seq : 0)))).filter((seq) => seq > 0);
      expect(await kept()).toEqual(seqs.slice(0, 4));
      expect(await store.clean(s, { state: 'completed', keepLast: 2, olderThanMs: 60_000, limit: 10 })).toEqual({ removed: 0, remaining: false });
      expect(await store.clean(s, { state: 'completed', keepLast: 2, name: 'x', limit: 10 })).toEqual({ removed: 0, remaining: false });
      expect(await store.clean(s, { state: 'completed', keepLast: 2, limit: 1 })).toEqual({ removed: 1, remaining: true });
      expect(await kept()).toEqual(seqs.slice(1, 4));
      expect(await store.clean(s, { state: 'completed', keepLast: 2, limit: 10 })).toEqual({ removed: 1, remaining: false });
      expect(await kept()).toEqual(seqs.slice(2, 4));
      expect(await store.counts(s)).toMatchObject({ completed: 2 });
    }
  });

  it('builder: a backlog of due delayed jobs is moved a batch at a time, and every read and claim still sees all of it', async () => {
    for (const count of [false, true]) {
      let t = 1000;
      const backend = new MapBackend({ count, clock: () => t });
      const store = await opened(backend);
      const n = 4000;
      await store.add(s, Array.from({ length: n }, (_, i) => job(`d${i}`, { runAt: 2000 + i, priority: i === n - 1 ? 5 : 0, name: i === n - 2 ? 'rare' : null })));
      await store.add(s, [job('now'), job('later', { runAt: 9000 })]);
      t = 7000;
      const stored = (state: string): number => [...backend.data.jobs.get('ns|q')!.values()].filter((r) => r.state === state).length;
      const page = async (state: 'waiting' | 'delayed', over: object = {}): Promise<string[]> =>
        (await store.list(s, { state, offset: 0, limit: 3, order: 'asc', ...over })).map((r) => r.id);
      // one call, one bounded batch
      expect(await store.get(s, `d${n - 1}`)).toMatchObject({ state: 'waiting', rev: 1 });
      expect(stored('delayed')).toBeGreaterThan(n / 2);
      expect(await store.counts(s)).toMatchObject({ waiting: n + 1, delayed: 1 });
      expect(await store.stats(s, {})).toMatchObject({ counts: { waiting: n + 1, delayed: 1 }, oldestWaitingRunAt: 1000 });
      expect(await page('delayed')).toEqual(['later']);
      expect(await page('delayed', { orderBy: 'runAt' })).toEqual(['later']);
      expect(await page('delayed', { orderBy: 'runAt', order: 'desc' })).toEqual(['later']);
      expect(await page('waiting', { order: 'desc' })).toEqual(['now', `d${n - 1}`, `d${n - 2}`]);
      expect(await page('waiting', { offset: n - 1 })).toEqual([`d${n - 1}`, 'now']);
      expect(await store.cancel(s, { id: `d${n - 3}` })).toEqual({ ok: true, previousState: 'waiting' });
      // claim: by name, then by priority, from the part not moved yet
      const claim = async (claimId: string, over: object = {}) => store.claim(s, { workerId: 'w', claimId, limit: 1, leaseMs: 1000, ...over });
      const rare = await claim('c1', { names: ['rare'] });
      expect(rare.jobs.map((r) => r.id)).toEqual([`d${n - 2}`]);
      expect(rare.nextRunAt).toBe(9000);
      expect((await claim('c2', { limit: 2 })).jobs.map((r) => r.id)).toEqual([`d${n - 1}`, 'd0']);
      expect(stored('delayed')).toBeGreaterThan(1);
      // the calls so far and these drain it
      for (let i = 0; i < 20; i++) await store.isPaused(s);
      expect(stored('delayed')).toBe(1);
      expect(await store.counts(s)).toMatchObject({ waiting: n - 3, delayed: 1, active: 3, cancelled: 1 });
    }
  });

  it('builder: during a backlog, delayed pages leave out the due jobs in every order, also when more jobs are not due', async () => {
    for (const future of [3, 900]) {
      let t = 1000;
      const store = await opened(new MapBackend({ count: true, clock: () => t }));
      await store.add(s, Array.from({ length: 800 }, (_, i) => job(`d${i}`, { runAt: 2000 })));
      await store.add(s, Array.from({ length: future }, (_, i) => job(`f${i}`, { runAt: 9000 - i })));
      t = 5000;
      const page = async (over: object): Promise<string[]> => (await store.list(s, { state: 'delayed', offset: 1, limit: 2, order: 'asc', ...over })).map((r) => r.id);
      expect(await page({})).toEqual(['f1', 'f2']);
      expect(await page({ order: 'desc' })).toEqual([`f${future - 2}`, `f${future - 3}`]);
      expect(await page({ orderBy: 'runAt' })).toEqual([`f${future - 2}`, `f${future - 3}`]);
    }
  });

  it('builder: with a read function, the read calls use it, write nothing and answer as they do through transact', async () => {
    let t = 1000;
    const data = newMapData();
    const plain = new MapBackend({ data, clock: () => t });
    const locks: string[] = [];
    let reads = 0;
    const refuse = (): never => {
      throw new Error('a read wrote');
    };
    const readable: StoreBackend = {
      open: () => plain.open(), close: () => plain.close(),
      transact: (lock, fn) => (locks.push(lock.queue ?? ''), plain.transact(lock, fn)),
      read: (lock, fn) => (reads++, plain.transact(lock, (tx) => fn({ ...tx, putJob: refuse, deleteJob: refuse, nextCounter: refuse, putRecord: refuse, deleteRecord: refuse }))),
    };
    const store = await opened(readable);
    await store.add(s, [job('a'), job('due', { runAt: 2000 }), job('later', { runAt: 9000 })]);
    t = 3000;
    locks.length = 0;
    const calls = (on: Store): Array<Promise<unknown>> => [
      on.get(s, 'due'), on.counts(s), on.stats(s, {}), on.isPaused(s), on.getAttempts(s, { id: 'a' }), on.getSchedule(s, { key: 'k' }),
      on.listSchedules(s, { limit: 5 }), on.listDueSchedules(s, { limit: 5 }),
      ...(['waiting', 'delayed'] as const).map((state) => on.list(s, { state, offset: 0, limit: 5, order: 'asc' })),
    ];
    const answers = await Promise.all(calls(store));
    expect(answers[0]).toMatchObject({ state: 'waiting', rev: 1 });
    expect(answers[1]).toMatchObject({ waiting: 2, delayed: 1 });
    expect([reads, locks]).toEqual([answers.length, []]);
    expect(await Promise.all(calls(await opened(new MapBackend({ data, clock: () => t }))))).toEqual(answers);
  });

  it('builder: a call that throws after writing leaves no write behind and rethrows the store error', async () => {
    const store = await opened(new MapBackend());
    const outcomes = await store.add(s, [job('a'), job('a', { onDuplicate: 'reject' })], { atomic: true });
    expect(outcomes.map((o) => o.status)).toEqual(['not-applied', 'duplicate']);
    expect(await store.get(s, 'a')).toBeNull();
    expect({ ...(await store.counts(s)) }).toEqual(ZERO);
    // The second job's runAt passes the safe integer range: the check throws inside the transaction, after `a` was written.
    const err = await store.add(s, [job('a'), job('b', { delayMs: Number.MAX_SAFE_INTEGER })]).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreRequestError);
    expect(err).toMatchObject({ code: 'STORE_BAD_REQUEST', operation: 'add' });
    expect(await store.get(s, 'a')).toBeNull();
    expect({ ...(await store.counts(s)) }).toEqual(ZERO);
  });

  it('builder: a backend that returns its stored objects unchanged does not see edits made by a call that later throws', async () => {
    const store = await opened(new MapBackend({ live: true }));
    await store.add(s, [job('a'), job('a', { onDuplicate: 'reject' })], { atomic: true });
    expect(await store.get(s, 'a')).toBeNull();
    await store.add(s, [job('a')]);
    expect((await store.get(s, 'a'))?.rev).toBe(1);
    // a replace edits the record it read, then the call throws: the stored record must not change
    const err = await store.add(s, [job('a', { onDuplicate: 'replace', data: '2', priority: 5 }), job('b', { delayMs: Number.MAX_SAFE_INTEGER })]).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreRequestError);
    expect(await store.get(s, 'a')).toMatchObject({ rev: 1, data: '1', priority: 0 });
  });

  it('builder: a delayed job past its runAt reads as waiting from get, list, counts and stats without a claim', async () => {
    let t = 1000;
    const store = await opened(new MapBackend({ clock: () => t }));
    await store.add(s, [job('a', { delayMs: 100 })]);
    expect((await store.get(s, 'a'))?.state).toBe('delayed');
    t += 200;
    expect((await store.get(s, 'a'))?.state).toBe('waiting');
    expect((await store.list(s, { state: 'waiting', offset: 0, limit: 10, order: 'asc' })).map((r) => r.id)).toEqual(['a']);
    expect(await store.counts(s)).toMatchObject({ waiting: 1, delayed: 0 });
    expect(await store.stats(s, {})).toMatchObject({ counts: { waiting: 1, delayed: 0 }, oldestWaitingRunAt: 1100, now: 1200 });
  });

  it('builder: notify is called once after an add that adds a job and not after one that is ignored as a duplicate', async () => {
    const backend = new MapBackend({ notify: true });
    const store = await opened(backend);
    let wakes = 0;
    const off = await store.subscribe!(s, () => void wakes++);
    await store.add(s, [job('a')]);
    expect(backend.calls.notify).toEqual([s]);
    await store.add(s, [job('a')]);
    expect(backend.calls.notify).toHaveLength(1);
    await new Promise((resolve) => setImmediate(resolve));
    expect(wakes).toBe(1);
    await off();
  });

  it('builder: a rejected notify does not fail the call that triggered it', async () => {
    const backend = new MapBackend({ notify: true });
    backend.notify = () => Promise.reject(new Error('down'));
    const store = await opened(backend);
    expect((await store.add(s, [job('a')]))[0]?.status).toBe('added');
    const throwing = new MapBackend({ notify: true });
    throwing.notify = () => {
      throw new Error('down');
    };
    const other = await opened(throwing);
    expect((await other.add(s, [job('a')]))[0]?.status).toBe('added');
  });

  it('builder: a backend that runs every transaction twice gives the same jobs, seq and token values as one that runs it once', async () => {
    const rerun = new MapBackend({ clock: () => 1_000_000, rerun: true });
    let runs = 0;
    // The rerun backend really runs fn twice and resolves with the second run's result.
    expect(await rerun.transact({ namespace: 'ns', queue: 'q' }, async () => ++runs)).toBe(2);
    const onceStore = await opened(new MapBackend({ clock: () => 1_000_000 }));
    const rerunStore = await opened(rerun);
    for (const store of [onceStore, rerunStore]) {
      await store.add(s, [job('a'), job('b'), job('c')]);
      const [a, b] = (await store.claim(s, { workerId: 'w', claimId: 'c', limit: 2, leaseMs: 60_000 })).jobs;
      await store.complete(s, { id: a!.id, token: a!.token, result: 'done' });
      await store.fail(s, { id: b!.id, token: b!.token, error: 'boom' });
    }
    for (const id of ['a', 'b', 'c']) expect(await rerunStore.get(s, id), id).toEqual(await onceStore.get(s, id));
  });

  it('builder: a backend that runs every transaction twice calls notify once per add that leaves a job waiting', async () => {
    const backend = new MapBackend({ notify: true, rerun: true });
    const store = await opened(backend);
    await store.add(s, [job('a')]);
    expect(backend.calls.notify).toEqual([s]);
    await store.add(s, [job('a')]);
    expect(backend.calls.notify).toHaveLength(1);
  });

  it('builder: a rerun backend rethrows an error from the first run and does not run fn again', async () => {
    const backend = new MapBackend({ rerun: true });
    const boom = new Error('boom');
    let runs = 0;
    const call = backend.transact({ namespace: 'ns', queue: 'q' }, async () => {
      runs++;
      throw boom;
    });
    await expect(call).rejects.toBe(boom);
    expect(runs).toBe(1);
  });

  it('builder: fireSchedule does not wake when only a thrown-away run added the job and the committing run saw a duplicate', async () => {
    const clock = (): number => 1_000_000;
    const schedule: NewSchedule = {
      formatVersion: 1, key: 'k', kind: 'every', everyMs: 60_000, anchorAt: 0, template: { name: null, data: '1', opts: {} }, overlap: 'queue', maxQueued: 5,
      paused: false, nextRunAt: 960_000, lastFiredFor: null, lastJobId: null, queuedTicks: [], runCount: 0, definitionHash: 'h', definitionVersion: 1,
    };
    // Two databases with the same schedule; only the real one already holds the tick's job.
    const scratch = new MapBackend({ clock });
    const real = new MapBackend({ clock, notify: true });
    for (const backend of [scratch, real]) {
      const store = await opened(backend);
      expect(await store.putSchedule(s, { schedule, expectedRev: null })).toMatchObject({ ok: true });
    }
    await (await opened(new MapBackend({ clock, data: real.data }))).add(s, [job('sched:k:960000')]);
    // Each transaction runs first on the scratch data, where the job is new, then for real, where it is a duplicate.
    const retrying: StoreBackend = {
      open: async () => undefined, close: async () => undefined, subscribe: real.subscribe!, notify: real.notify!,
      transact: async (lock, fn) => {
        await scratch.transact(lock, fn);
        return real.transact(lock, fn);
      },
    };
    const store = createStore(retrying);
    await store.open();
    const rev = (await store.getSchedule(s, { key: 'k' }))!.rev;
    const fired = await store.fireSchedule(s, { key: 'k', expectedRev: rev, mode: 'tick', nextRunAt: 1_020_000, job: job('sched:k:960000') });
    expect(fired).toMatchObject({ outcome: 'fired', jobId: 'sched:k:960000' });
    expect(real.calls.notify).toEqual([]);
  });

  it('builder: clean deletes expired tombstones and keeps live ones', async () => {
    let t = 1_000_000;
    const data = newMapData();
    const store = await opened(new MapBackend({ clock: () => t, data }));
    await store.add(s, [job('old'), job('new')]);
    const [a, b] = (await store.claim(s, { workerId: 'w', claimId: 'c', limit: 2, leaseMs: 3_600_000 })).jobs;
    await store.complete(s, { id: 'old', token: a!.token, result: null });
    await store.remove(s, { id: 'old' });
    t += 300_000;
    await store.complete(s, { id: 'new', token: b!.token, result: null });
    await store.remove(s, { id: 'new' });
    const tombstones = (): string[] => [...(data.records.get('tombstone|ns|q')?.keys() ?? [])].sort();
    expect(tombstones()).toEqual(['new', 'old']);
    t += 300_000; // the first tombstone has now expired, the second has 300 s left
    expect(await store.clean(s, { state: 'completed', limit: 10 })).toEqual({ removed: 0, remaining: false });
    expect(tombstones()).toEqual(['new']);
    expect(await store.complete(s, { id: 'new', token: b!.token, result: null })).toMatchObject({ ok: true, repeated: true });
  });

  it('builder: open and close call the backend once each, close twice is harmless, and a call after close is refused', async () => {
    const backend = new MapBackend();
    const store = createStore(backend);
    await expect(store.get(s, 'a')).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    await store.open();
    await store.open();
    expect(backend.calls.open).toBe(1);
    const pending = store.add(s, [job('a')]);
    await store.close();
    await store.close();
    expect(backend.calls.close).toBe(1);
    await expect(pending).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    await expect(store.now()).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
  });

  it('builder: a replace merges a stored timeout only when it is an object of integer fields', async () => {
    const store = await opened(new MapBackend());
    const replaced = async (id: string, stored: string, given: string) => {
      await store.add(s, [job(id, { timeout: stored })]);
      await store.add(s, [job(id, { data: '2', timeout: given, onDuplicate: 'replace' })]);
      return (await store.get(s, id))?.timeout;
    };
    expect(await replaced('obj', '{"ms":1,"graceMs":2}', '{"ms":5}')).toBe('{"ms":5,"graceMs":2}');
    expect(await replaced('arr', '[1,2]', '{"ms":5}')).toBe('{"ms":5}');
    expect(await replaced('frac', '{"ms":1.5}', '{"graceMs":3}')).toBe('{"graceMs":3}');
    expect(await replaced('str', '"x"', '{"ms":5}')).toBe('{"ms":5}');
    expect(await replaced('bad', 'not json', '{"ms":5}')).toBe('{"ms":5}');
  });

  it('builder: a schedule with a queued tick in the future is listed as due, as MemoryStore lists it', async () => {
    const schedule: NewSchedule = {
      formatVersion: 1, key: 'k', kind: 'every', everyMs: 60_000, anchorAt: 0, template: { name: null, data: '1', opts: {} }, overlap: 'queue', maxQueued: 5,
      paused: false, nextRunAt: 9_000_000_000_000, lastFiredFor: null, lastJobId: null, queuedTicks: [8_000_000_000_000], runCount: 0, definitionHash: 'h',
      definitionVersion: 1,
    };
    const due = async (store: Store): Promise<string[]> => {
      await store.open();
      expect(await store.putSchedule(s, { schedule, expectedRev: null })).toMatchObject({ ok: true });
      return (await store.listDueSchedules(s, { limit: 10 })).due.map((d) => d.key);
    };
    expect(await due(new MemoryStore())).toEqual(['k']);
    expect(await due(createStore(new MapBackend()))).toEqual(['k']);
  });

  it('builder: two open calls at once open the backend once, and a failed open is retried by the next', async () => {
    const backend = new MapBackend();
    let fail = true;
    const open = backend.open.bind(backend);
    backend.open = async () => {
      await open();
      if (fail) throw new StoreRequestError('connect failed', { operation: 'open' });
    };
    const store = createStore(backend);
    await expect(Promise.all([store.open(), store.open()])).rejects.toThrow('connect failed');
    expect(backend.calls.open).toBe(1);
    fail = false;
    await Promise.all([store.open(), store.open()]);
    expect(backend.calls.open).toBe(2);
    await store.open();
    expect(backend.calls.open).toBe(2);
    expect(await store.get(s, 'a')).toBeNull();
  });

  it('builder: a backend open that throws synchronously can be retried by the next open', async () => {
    const backend = new MapBackend();
    let fail = true;
    const open = backend.open.bind(backend);
    backend.open = () => {
      if (fail) throw new StoreRequestError('connect failed', { operation: 'open' });
      return open();
    };
    const store = createStore(backend);
    await expect(store.open()).rejects.toThrow('connect failed');
    fail = false;
    await store.open();
    expect(backend.calls.open).toBe(1);
    expect(await store.get(s, 'a')).toBeNull();
  });

  it('builder: a subscribe that resolves after close is unsubscribed and refused', async () => {
    const backend = new MapBackend({ notify: true });
    const subscribe = backend.subscribe!;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    backend.subscribe = async (scope, onWake) => {
      await gate;
      return subscribe(scope, onWake);
    };
    const store = createStore(backend);
    await store.open();
    const pending = store.subscribe!(s, () => undefined);
    await store.close();
    release();
    await expect(pending).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST', operation: 'subscribe' });
    expect(backend.data.subscribers.get('ns|q')?.size ?? 0).toBe(0);
  });

  it('builder: subscribe checks the store is open and its arguments, and close drops its subscriptions', async () => {
    const backend = new MapBackend({ notify: true });
    const store = createStore(backend);
    await expect(store.subscribe!(s, () => undefined)).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST', operation: 'subscribe' });
    await store.open();
    await expect(store.subscribe!(s, 'x' as unknown as () => void)).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    await expect(store.subscribe!({ namespace: '', queue: 'q' }, () => undefined)).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    let wakes = 0;
    await store.subscribe!(s, () => {
      wakes++;
      throw new Error('a broken subscriber');
    });
    await store.add(s, [job('a')]);
    await new Promise((resolve) => setImmediate(resolve));
    expect(wakes).toBe(1);
    await store.close();
    expect(backend.data.subscribers.get('ns|q')?.size).toBe(0);
  });

  it('builder: U+0000 in a schedule key or a job name is refused before anything is written', async () => {
    const store = await opened(new MapBackend());
    const schedule: NewSchedule = {
      formatVersion: 1, key: 'a\0b', kind: 'every', everyMs: 60_000, anchorAt: 0, template: { name: null, data: '1', opts: {} }, overlap: 'queue', maxQueued: 5,
      paused: false, nextRunAt: 0, lastFiredFor: null, lastJobId: null, queuedTicks: [], runCount: 0, definitionHash: 'h', definitionVersion: 1,
    };
    await expect(store.putSchedule(s, { schedule, expectedRev: null })).rejects.toThrow(StoreRequestError);
    await expect(store.add(s, [job('j', { name: 'x\0' })])).rejects.toThrow(StoreRequestError);
    expect((await store.listSchedules(s, { limit: 10 })).schedules).toEqual([]);
    expect(await store.get(s, 'j')).toBeNull();
  });

  it('builder: the ext limit counts UTF-8 bytes of JSON, not characters', async () => {
    const store = await opened(new MapBackend());
    // {"k":"..."} is 8 bytes around the string; each é is 2 bytes, so 8188 of them make exactly 16_384 bytes.
    const fit = { k: 'é'.repeat(8188) };
    expect(new TextEncoder().encode(JSON.stringify(fit)).length).toBe(16_384);
    expect((await store.add(s, [job('fit', { ext: fit })]))[0]).toMatchObject({ status: 'added' });
    expect((await store.get(s, 'fit'))?.ext).toEqual(fit);
    await expect(store.add(s, [job('over', { ext: { k: 'é'.repeat(8188) + 'x' } })])).rejects.toThrow(StoreRequestError);
  });

  it('builder: a fire whose second job fails to write inserts no job and leaves the schedule as it was', async () => {
    const clock = (): number => 1_000_000;
    const real = new MapBackend({ clock });
    const schedule: NewSchedule = {
      formatVersion: 1, key: 'k', kind: 'every', everyMs: 60_000, anchorAt: 0, template: { name: null, data: '1', opts: {} }, overlap: 'allow', maxQueued: 5,
      paused: false, nextRunAt: 960_000, lastFiredFor: null, lastJobId: null, queuedTicks: [], runCount: 0, definitionHash: 'h', definitionVersion: 1,
    };
    const before = await (await opened(real)).putSchedule(s, { schedule, expectedRev: null });
    if (!before.ok) throw new Error('schedule not created');
    // The same data, but the backend refuses to write the job y2, as a full disk would.
    const failing: StoreBackend = new Proxy(real, {
      get: (target, prop, receiver) => prop !== 'transact' ? Reflect.get(target, prop, receiver) : (lock: Parameters<StoreBackend['transact']>[0], fn: Parameters<StoreBackend['transact']>[1]) =>
        target.transact(lock, (stx) => fn(new Proxy(stx, {
          get: (t, p, r) => p !== 'putJob' ? Reflect.get(t, p, r) : (scope: Scope, rec: { id: string }) => rec.id === 'y2' ? Promise.reject(new Error('disk full')) : t.putJob(scope, rec as never),
        }))),
    });
    const store = await opened(failing);
    await expect(store.fireSchedule(s, { key: 'k', expectedRev: before.schedule.rev, mode: 'tick', nextRunAt: 1_020_000, jobs: [job('y1'), job('y2')] })).rejects.toThrow('disk full');
    const check = await opened(new MapBackend({ clock, data: real.data }));
    expect(await check.get(s, 'y1')).toBeNull();
    expect(await check.getSchedule(s, { key: 'k' })).toEqual(before.schedule);
  });

  it('builder: a replace that sends a reserved field as undefined clears it, as MemoryStore does', async () => {
    const tagsAfter = async (store: Store): Promise<unknown> => {
      await store.open();
      await store.add(s, [job('r', { tags: ['a'], meta: '{"m":1}' })]);
      // A plain-JavaScript caller can send the keys as undefined; the types forbid it.
      await store.add(s, [job('r', { data: '2', tags: undefined, meta: undefined, onDuplicate: 'replace' } as unknown as Partial<NewJob>)]);
      const rec = await store.get(s, 'r');
      return { tags: rec?.tags, meta: rec?.meta };
    };
    const want = await tagsAfter(new MemoryStore());
    expect(want).toEqual({ tags: null, meta: null });
    expect(await tagsAfter(createStore(new MapBackend()))).toEqual(want);
  });

  it('builder: a schedule job whose runAt passes the safe integer range is refused before anything is written, as MemoryStore refuses it', async () => {
    const schedule: NewSchedule = {
      formatVersion: 1, key: 'k', kind: 'every', everyMs: 60_000, anchorAt: 0, template: { name: null, data: '1', opts: {} }, overlap: 'allow', maxQueued: 5,
      paused: false, nextRunAt: 1, lastFiredFor: null, lastJobId: null, queuedTicks: [], runCount: 0, definitionHash: 'h', definitionVersion: 1,
    };
    const far = job('far', { delayMs: Number.MAX_SAFE_INTEGER });
    const refused = async (store: Store): Promise<unknown[]> => {
      await store.open();
      const first = await store.putSchedule(s, { schedule, expectedRev: null, firstJob: far }).catch((e: unknown) => e);
      const made = await store.putSchedule(s, { schedule, expectedRev: null });
      if (!made.ok) throw new Error('schedule not created');
      const fired = await store.fireSchedule(s, { key: 'k', expectedRev: made.schedule.rev, mode: 'tick', nextRunAt: 60_001, job: far }).catch((e: unknown) => e);
      expect(await store.get(s, 'far')).toBeNull();
      expect((await store.getSchedule(s, { key: 'k' }))?.rev).toBe(made.schedule.rev);
      return [first, fired].map((e) => e instanceof StoreRequestError && /beyond the safe integer range/.test(e.message));
    };
    expect(await refused(new MemoryStore())).toEqual([true, true]);
    expect(await refused(createStore(new MapBackend()))).toEqual([true, true]);
  });
});
