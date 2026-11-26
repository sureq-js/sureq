import { afterEach, describe, expect, it, vi } from 'vitest';
import type { SureQError } from '../../src/errors/base.js';
import {
  DeserializationError, FinishedTimeoutError, InvalidOptionError, JobCancelledError, JobFailedError, JobNotFoundError, QueueClosedError,
} from '../../src/errors/catalog.js';
import { ClusterHub } from '../../src/events/cluster-hub.js';
import { FORMAT_SUPPORT } from '../../src/format/support.js';
import { FinishedWaiters, type WaiterDeps } from '../../src/job/waiters.js';
import { MAX_TIMER_MS, platform } from '../../src/platform/index.js';
import { serializeError } from '../../src/serialize/error.js';
import { StoreClient } from '../../src/store/client.js';
import type { JobRecord, Payload, Store } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { useFakeTime } from '../helpers/fake-time.js';
import { outageStore } from '../helpers/outage.js';
import { spyStore } from '../helpers/spy-store.js';
import { SCOPE, added, claimJobs, newJob } from '../helpers/store.js';

const open: FinishedWaiters[] = [];
afterEach(() => {
  for (const w of open.splice(0)) w.close();
  vi.useRealTimers();
});

/** A few macrotask turns: deferred reads, store answers and hub deliveries land. */
const turns = async (n = 5) => {
  for (let i = 0; i < n; i++) await vi.advanceTimersByTimeAsync(1);
};

/** How a promise settled so far, without awaiting it. */
function track<T>(p: Promise<T>) {
  const t: { settled: boolean; value?: T; error?: unknown } = { settled: false };
  p.then((v) => Object.assign(t, { settled: true, value: v }), (e: unknown) => Object.assign(t, { settled: true, error: e }));
  return t;
}

/** `p` once it settled, advancing fake time a millisecond at a time (at most `maxMs`); throws while still pending. */
async function settled<T>(p: Promise<T>, maxMs = 50): Promise<T> {
  const t = track(p);
  for (let i = 0; i < maxMs && !t.settled; i++) await vi.advanceTimersByTimeAsync(1);
  if (!t.settled) throw new Error(`still pending after ${maxMs} ms`);
  return p;
}

interface Setup {
  /** `false`: no hub (the queue does not subscribe); `'deaf'`: a hub whose events never reach the registry. */
  hub?: boolean | 'deaf';
  pollMs?: number | null;
  over?: Parameters<typeof spyStore>[1];
  /** Wraps the memory store before the spy (an outage, say). */
  wrap?: (mem: MemoryStore) => Store;
  deserialize?: (s: string) => unknown;
  /** The memory store to use; a new one by default. */
  mem?: MemoryStore;
  /** Which ids this object is still finishing itself; none by default. */
  settling?: (id: string) => boolean;
}

/** A registry over a memory store, its own client and hub, with fake time. */
async function setup(o: Setup = {}) {
  useFakeTime();
  const mem = o.mem ?? new MemoryStore();
  const { store, calls } = spyStore(o.wrap ? o.wrap(mem) : mem, o.over);
  const client = new StoreClient(store);
  await client.checkFormat(SCOPE.namespace);
  const hub = new ClusterHub(client, SCOPE);
  const retain = vi.spyOn(hub, 'retain');
  const release = vi.spyOn(hub, 'release');
  const deaf = { retain: () => hub.retain(), release: () => hub.release(), status: () => hub.status(), onEvent: () => () => {} } as unknown as ClusterHub;
  const reports: Array<{ e: SureQError; op: string }> = [];
  const deps: WaiterDeps = {
    client, scope: SCOPE,
    hub: o.hub === false ? null : o.hub === 'deaf' ? deaf : hub,
    pollMs: o.pollMs === undefined ? null : o.pollMs,
    random: () => 0.5,
    deserialize: o.deserialize ?? ((s) => JSON.parse(s) as unknown),
    format: FORMAT_SUPPORT,
    reportStore: (e, op) => void reports.push({ e, op }),
    closedError: () => new QueueClosedError('queue is closed'),
    settling: o.settling ?? (() => false),
  };
  const w = new FinishedWaiters(deps);
  open.push(w);
  const lists = () => calls.filter((c) => c.op === 'list');
  return { mem, calls, lists, client, hub, retain, release, reports, w };
}

const addJob = async (mem: MemoryStore, id: string): Promise<JobRecord> => added(await mem.add(SCOPE, [newJob({ id })]))[0]!;
const tokens = new WeakMap<MemoryStore, Map<string, number>>();
/** The fencing token of `id`, claiming every waiting job (their tokens are kept for later calls). */
async function tokenOf(mem: MemoryStore, id: string): Promise<number> {
  let held = tokens.get(mem);
  if (!held) tokens.set(mem, (held = new Map()));
  for (const j of await claimJobs(mem, SCOPE, { limit: 1000 })) held.set(j.id, j.token);
  const token = held.get(id)!;
  held.delete(id);
  return token;
}
const complete = async (mem: MemoryStore, id: string, result: Payload | null, discard = false) => {
  const token = await tokenOf(mem, id);
  await mem.complete(SCOPE, { id, token, result, ...(discard ? { retention: { discard: true } } : {}) });
};
const boom = () => JSON.stringify(serializeError(new TypeError('boom', { cause: new RangeError('inner') }), { maxErrorBytes: 16_384, storeStacks: false }));

describe('finished waiters', () => {
  it('finished: resolves with result when job completes', async () => {
    const { mem, w } = await setup();
    const job = await addJob(mem, 'a');
    const p = track(w.wait('a', job.seq));
    await turns();
    expect(p.settled).toBe(false);
    await complete(mem, 'a', '{"ok":1}');
    await turns();
    expect(p).toMatchObject({ settled: true, value: { ok: 1 } });
    expect(w.size).toBe(0);
  });

  it('finished: rejects JobFailedError with restored cause', async () => {
    const { mem, w } = await setup();
    const job = await addJob(mem, 'a');
    const p = w.wait('a', job.seq);
    await turns();
    await mem.fail(SCOPE, { id: 'a', token: await tokenOf(mem, 'a'), error: boom() });
    const e = await settled(p).catch((x: unknown) => x);
    expect(e).toBeInstanceOf(JobFailedError);
    expect((e as JobFailedError).jobId).toBe('a');
    expect((e as JobFailedError).error.message).toBe('boom');
    expect((e as Error).cause).toBeInstanceOf(Error);
    expect(((e as Error).cause as Error).name).toBe('TypeError');
    expect((((e as Error).cause as Error).cause as Error).message).toBe('inner');
  });

  it('finished: dead-lettered job rejects JobFailedError', async () => {
    const { mem, w } = await setup();
    const job = await addJob(mem, 'a');
    const p = w.wait('a', job.seq);
    await turns();
    await mem.fail(SCOPE, { id: 'a', token: await tokenOf(mem, 'a'), error: boom(), deadLetter: { reason: 'exhausted' } });
    const rec = await mem.get(SCOPE, 'a');
    expect(rec?.state).toBe('failed');
    expect(rec?.deadLetter).toBeTruthy();
    await expect(settled(p)).rejects.toBeInstanceOf(JobFailedError);
  });

  it('finished: cancelled job rejects JobCancelledError', async () => {
    const { mem, w } = await setup();
    const job = await addJob(mem, 'a');
    const p = w.wait('a', job.seq);
    await turns();
    await mem.cancel(SCOPE, { id: 'a' });
    await expect(settled(p)).rejects.toEqual(expect.objectContaining({ code: 'JOB_CANCELLED', jobId: 'a' }));
    await expect(settled(p)).rejects.toBeInstanceOf(JobCancelledError);
  });

  it('finished: missing job rejects JobNotFoundError', async () => {
    const { w } = await setup();
    const p = w.wait('nope', 1);
    await expect(settled(p)).rejects.toBeInstanceOf(JobNotFoundError);
    await expect(settled(p)).rejects.toMatchObject({ jobId: 'nope' });
    expect(w.size).toBe(0);
  });

  it('finished: retry between attempts does not settle the waiter', async () => {
    const { mem, w } = await setup();
    const job = await addJob(mem, 'a');
    const p = track(w.wait('a', job.seq));
    await turns();
    await mem.fail(SCOPE, { id: 'a', token: await tokenOf(mem, 'a'), error: boom(), retryInMs: 2000 });
    await turns();
    expect((await mem.get(SCOPE, 'a'))?.state).toBe('delayed');
    await vi.advanceTimersByTimeAsync(2500);
    expect(p.settled).toBe(false);
    await complete(mem, 'a', '7');
    await turns();
    expect(p).toMatchObject({ settled: true, value: 7 });
  });

  it('finished: already finished job resolves with one read', async () => {
    const { mem, w, lists } = await setup();
    const job = await addJob(mem, 'a');
    await complete(mem, 'a', '"done"');
    await expect(settled(w.wait('a', job.seq))).resolves.toBe('done');
    expect(lists()).toHaveLength(1);
    expect(lists()[0]!.args[1]).toEqual({ ids: ['a'] });
  });

  it('finished: subscribe happens before read, so completion in between is not missed', async () => {
    const order: string[] = [];
    const mem = new MemoryStore();
    const s = await setup({
      mem,
      over: {
        list: async (scope, req) => {
          order.push('list');
          const recs = await mem.list(scope, req);
          // The job completes after the store answered: the read is stale, only the event can tell.
          if (order.filter((x) => x === 'list').length === 1) await complete(mem, 'a', '"late"');
          return recs;
        },
      },
    });
    s.retain.mockImplementation(function (this: ClusterHub) {
      order.push('retain');
      return ClusterHub.prototype.retain.call(this);
    });
    const job = await addJob(mem, 'a');
    const p = track(s.w.wait('a', job.seq));
    await turns(20);
    expect(order.slice(0, 2)).toEqual(['retain', 'list']);
    // Settled by the event-driven re-read, well before the first poll (at least 800 ms).
    expect(p).toMatchObject({ settled: true, value: 'late' });
    expect(s.lists()).toHaveLength(2);
  });

  it('finished: correct with all notifications dropped (safety poll)', async () => {
    const { mem, w, hub } = await setup({ hub: 'deaf' });
    const job = await addJob(mem, 'a');
    const p = track(w.wait('a', job.seq));
    // The first poll is scheduled before the feed is up (1 s); from then on the hub is connected in notify mode.
    await vi.advanceTimersByTimeAsync(1100);
    expect(hub.status()).toMatchObject({ mode: 'notify', connected: true });
    await complete(mem, 'a', '"polled"');
    const start = performance.now();
    await vi.advanceTimersByTimeAsync(7000);
    expect(p.settled).toBe(false);
    while (!p.settled && performance.now() - start < 13_000) await vi.advanceTimersByTimeAsync(100);
    expect(p).toMatchObject({ settled: true, value: 'polled' });
    expect(performance.now() - start).toBeLessThanOrEqual(12_000);
  });

  it('finished: timeout rejects FinishedTimeoutError and does not cancel the job', async () => {
    const { mem, w } = await setup();
    const job = await addJob(mem, 'a');
    const p = track(w.wait('a', job.seq, { timeoutMs: 500 }));
    await vi.advanceTimersByTimeAsync(499);
    expect(p.settled).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(p.error).toBeInstanceOf(FinishedTimeoutError);
    expect(p.error).toMatchObject({ jobId: 'a', timeoutMs: 500, state: 'waiting' });
    expect((await mem.get(SCOPE, 'a'))?.state).toBe('waiting');
    expect(w.size).toBe(0);
  });

  it('finished: abort signal rejects and removes waiter', async () => {
    const { mem, w, release } = await setup();
    const job = await addJob(mem, 'a');
    const ac = new AbortController();
    const p = track(w.wait('a', job.seq, { signal: ac.signal }));
    await turns();
    const reason = new Error('stop');
    ac.abort(reason);
    await turns(1);
    expect(p.error).toBe(reason);
    expect(w.size).toBe(0);
    expect(release).toHaveBeenCalledTimes(1);
  });

  it('finished: 10000 waiters share one subscription and one batched read', async () => {
    const { mem, w, retain, lists } = await setup({ pollMs: 1000 });
    const ids = Array.from({ length: 10_000 }, (_, i) => `j-${i}`);
    const seqs = new Map<string, number>();
    for (let i = 0; i < ids.length; i += 1000) {
      for (const rec of added(await mem.add(SCOPE, ids.slice(i, i + 1000).map((id) => newJob({ id }))))) seqs.set(rec.id, rec.seq);
    }
    const ps = ids.map((id) => track(w.wait(id, seqs.get(id)!)));
    await turns(30);
    expect(retain).toHaveBeenCalledTimes(1);
    expect(w.size).toBe(10_000);
    expect(lists()).toHaveLength(10);
    await vi.advanceTimersByTimeAsync(1000);
    await turns(30);
    const poll = lists().slice(10);
    expect(poll).toHaveLength(10);
    expect(poll.every((c) => (c.args[1] as { ids: string[] }).ids.length === 1000)).toBe(true);
    expect(new Set(poll.flatMap((c) => (c.args[1] as { ids: string[] }).ids)).size).toBe(10_000);
    expect(ps.some((p) => p.settled)).toBe(false);
  });

  it('finished: waiter registry and subscription are released when empty', async () => {
    const { mem, w, retain, release } = await setup();
    const job = await addJob(mem, 'a');
    const ac = new AbortController();
    const timed = track(w.wait('a', job.seq, { timeoutMs: 300 }));
    const aborted = track(w.wait('a', job.seq, { signal: ac.signal }));
    const other = track(w.wait('b', 1));
    await turns();
    expect(other.error).toBeInstanceOf(JobNotFoundError);
    expect(w.size).toBe(1);
    await vi.advanceTimersByTimeAsync(300);
    expect(timed.error).toBeInstanceOf(FinishedTimeoutError);
    expect(w.size).toBe(1);
    ac.abort();
    await turns();
    expect(aborted.settled).toBe(true);
    expect(w.size).toBe(0);
    expect(retain).toHaveBeenCalledTimes(1);
    expect(release).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('finished: removed-by-retention job rejects JobNotFoundError', async () => {
    const { mem, w } = await setup();
    const job = await addJob(mem, 'a');
    const p = w.wait('a', job.seq);
    void p.catch(() => {});
    await turns();
    await complete(mem, 'a', '1', true);
    expect(await mem.get(SCOPE, 'a')).toBeNull();
    await vi.advanceTimersByTimeAsync(1200);
    await expect(settled(p)).rejects.toBeInstanceOf(JobNotFoundError);
  });

  it('finished: pending waiters reject on queue close', async () => {
    const { mem, w, release } = await setup();
    const job = await addJob(mem, 'a');
    const p1 = track(w.wait('a', job.seq));
    const p2 = track(w.wait('a', job.seq, { timeoutMs: 10_000 }));
    // Closed before the first read is sent: no read goes out.
    w.close();
    await turns();
    expect(p1.error).toBeInstanceOf(QueueClosedError);
    expect(p2.error).toBeInstanceOf(QueueClosedError);
    expect(w.size).toBe(0);
    expect(release).toHaveBeenCalledTimes(1);
    await expect(settled(w.wait('a', job.seq))).rejects.toBeInstanceOf(QueueClosedError);
    await turns();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('finished: timeoutMs that is not an integer from 1 to MAX_TIMER_MS throws InvalidOptionError', async () => {
    const { w, retain, lists } = await setup();
    for (const timeoutMs of [0, -1, 1.5, MAX_TIMER_MS + 1, Number.NaN, Number.POSITIVE_INFINITY, '100' as unknown as number]) {
      let p!: Promise<unknown>;
      expect(() => (p = w.wait('a', 1, { timeoutMs }))).not.toThrow();
      const e = await p.catch((x: unknown) => x);
      expect(e).toBeInstanceOf(InvalidOptionError);
      expect((e as InvalidOptionError).issues.map((i) => i.path)).toEqual(['timeoutMs']);
    }
    await turns();
    expect(retain).not.toHaveBeenCalled();
    expect(lists()).toHaveLength(0);
    expect(w.size).toBe(0);
  });

  it('finished: a signal that is not an AbortSignal rejects InvalidOptionError at signal and holds nothing', async () => {
    const { w, retain, lists } = await setup();
    const noRemove = { aborted: false, addEventListener: () => {} };
    for (const signal of [{}, true, 'abort', null, noRemove] as unknown as AbortSignal[]) {
      let p!: Promise<unknown>;
      expect(() => (p = w.wait('a', 1, { signal, timeoutMs: 1000 }))).not.toThrow();
      const e = await p.catch((x: unknown) => x);
      expect(e).toBeInstanceOf(InvalidOptionError);
      expect((e as InvalidOptionError).issues.map((i) => i.path)).toEqual(['signal']);
    }
    await turns();
    expect(retain).not.toHaveBeenCalled();
    expect(lists()).toHaveLength(0);
    expect(w.size).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
  });
});

/** A setup whose first `list` reads the store, then holds its answer until `answer()`. */
async function held(o: Setup = {}) {
  let release: (() => void) | undefined;
  let first = true;
  const mem = new MemoryStore();
  const s = await setup({
    ...o,
    mem,
    over: {
      list: async (scope, req) => {
        const recs = await mem.list(scope, req);
        if (first) {
          first = false;
          await new Promise<void>((r) => (release = r));
        }
        return recs;
      },
    },
  });
  return { ...s, answer: () => release!() };
}

describe('finished waiters: ordering', () => {
  it('finished: a read sent before a waiter registered does not settle it', async () => {
    const s = await held({ hub: false });
    const early = track(s.w.wait('x', 0));
    await turns();
    expect(s.lists()).toHaveLength(1);
    // The read in flight saw no job "x"; the job is added and waited for before it answers.
    const job = await addJob(s.mem, 'x');
    const late = track(s.w.wait('x', job.seq));
    s.answer();
    await turns();
    expect(early.error).toBeInstanceOf(JobNotFoundError);
    expect(late.settled).toBe(false);
    expect(s.lists()).toHaveLength(2);
    await complete(s.mem, 'x', '"mine"');
    await vi.advanceTimersByTimeAsync(1200);
    expect(late).toMatchObject({ settled: true, value: 'mine' });
  });

  it('finished: leaving or closing while a read is in flight holds nothing and settles nothing', async () => {
    const s = await held();
    const job = await addJob(s.mem, 'a');
    await complete(s.mem, 'a', '1');
    const ac = new AbortController();
    const first = track(s.w.wait('a', job.seq, { signal: ac.signal }));
    await turns();
    ac.abort();
    await turns();
    expect(first.settled).toBe(true);
    expect(s.w.size).toBe(0);
    expect(s.hub.release).toHaveBeenCalledTimes(1);
    // A new waiter while the read is still held: it waits for its own read, and close rejects it.
    const second = track(s.w.wait('a', job.seq));
    expect(s.retain).toHaveBeenCalledTimes(2);
    s.w.close();
    s.answer();
    await turns();
    expect(second.error).toBeInstanceOf(QueueClosedError);
    expect(s.lists()).toHaveLength(1);
    expect(s.hub.release).toHaveBeenCalledTimes(2);
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe('finished waiters: local events', () => {
  it('finished: a local terminal event settles from the event only when the store already deleted the job', async () => {
    const { mem, w, lists } = await setup({ hub: false });
    const kept = await addJob(mem, 'kept');
    const gone = await addJob(mem, 'gone');
    const pKept = track(w.wait('kept', kept.seq));
    const pGone = track(w.wait('gone', gone.seq));
    await turns();
    const reads = lists().length;
    // Not deleted: the event only triggers a re-read, and the stored record decides.
    w.local({ id: 'kept', seq: kept.seq, outcome: 'completed', result: 'from event', removed: false });
    await turns();
    expect(lists().length).toBe(reads + 1);
    expect(pKept.settled).toBe(false);
    await complete(mem, 'gone', null, true);
    w.local({ id: 'gone', seq: gone.seq, outcome: 'completed', result: { n: 1 }, removed: true });
    expect(pGone).toMatchObject({ settled: false });
    await turns(1);
    expect(pGone).toMatchObject({ settled: true, value: { n: 1 } });
    await complete(mem, 'kept', '"stored"');
    w.local({ id: 'kept', seq: kept.seq, outcome: 'completed', result: 'from event', removed: false });
    await turns();
    expect(pKept).toMatchObject({ settled: true, value: 'stored' });
  });

  it('finished: a not-found answer waits while this object is still finishing the job, then the local event settles it', async () => {
    const finishing = new Set<string>();
    const { mem, w, lists } = await setup({ hub: false, settling: (id) => finishing.has(id) });
    const job = await addJob(mem, 'a');
    const p = track(w.wait('a', job.seq));
    await turns();
    finishing.add('a');
    await complete(mem, 'a', '"done"', true);
    // A read lands after the delete and before the local event: it must not reject.
    w.reconnected();
    await turns();
    expect(lists().length).toBe(2);
    expect(p.settled).toBe(false);
    w.local({ id: 'a', seq: job.seq, outcome: 'completed', result: 'done', removed: true });
    finishing.delete('a');
    await turns(1);
    expect(p).toMatchObject({ settled: true, value: 'done' });
  });

  it('finished: once this object stopped finishing without a local event, the next read rejects JobNotFoundError', async () => {
    const finishing = new Set<string>(['a']);
    const { mem, w } = await setup({ hub: false, settling: (id) => finishing.has(id) });
    const job = await addJob(mem, 'a');
    await complete(mem, 'a', '"done"', true);
    const p = track(w.wait('a', job.seq));
    await turns();
    expect(p.settled).toBe(false);
    finishing.clear();
    w.reconnected();
    await turns();
    expect(p.error).toBeInstanceOf(JobNotFoundError);
  });
});

describe('finished waiters: timers', () => {
  it('finished: a pending waiter\'s poll and timeout timers hold the process open', async () => {
    const { mem, w } = await setup({ hub: false });
    const setTimer = vi.spyOn(platform, 'setTimer');
    const job = await addJob(mem, 'a');
    const p = track(w.wait('a', job.seq, { timeoutMs: 5000 }));
    await turns();
    const waits = setTimer.mock.calls.filter(([, ms]) => ms === 5000 || (ms >= 800 && ms <= 1200));
    expect(waits.length).toBeGreaterThanOrEqual(2);
    for (const [, , opts] of waits) expect(opts).toEqual({ ref: true });
    setTimer.mockRestore();
    expect(p.settled).toBe(false);
  });
});

describe('finished waiters: review focus', () => {
  it('finished: a reused id rejects JobNotFoundError, not the newer job\'s result', async () => {
    const { mem, w } = await setup();
    const old = await addJob(mem, 'sync-42');
    const pending = w.wait('sync-42', old.seq);
    void pending.catch(() => {});
    await turns();
    // The old job leaves without a terminal event; a new job takes its id and completes.
    await mem.remove(SCOPE, { id: 'sync-42' });
    const fresh = await addJob(mem, 'sync-42');
    expect(fresh.seq).not.toBe(old.seq);
    await complete(mem, 'sync-42', '"newer"');
    await expect(settled(pending, 1500)).rejects.toBeInstanceOf(JobNotFoundError);
    // A handle made after the id was reused, for the old seq, is not found either.
    await expect(settled(w.wait('sync-42', old.seq))).rejects.toBeInstanceOf(JobNotFoundError);
    await expect(settled(w.wait('sync-42', fresh.seq))).resolves.toBe('newer');
  });

  it('finished: an unreachable store keeps the waiter pending, the timeout still fires, and a reconnect re-reads at once', async () => {
    let ctl!: ReturnType<typeof outageStore>['ctl'];
    const { mem, w, reports, lists } = await setup({
      hub: false,
      wrap: (m) => {
        const o = outageStore(m);
        ctl = o.ctl;
        return o.store;
      },
    });
    const job = await addJob(mem, 'a');
    ctl.down = true;
    const waiting = track(w.wait('a', job.seq));
    const timed = track(w.wait('b', 1, { timeoutMs: 2000 }));
    await turns();
    expect(reports).toHaveLength(1);
    expect(reports[0]!.op).toBe('list');
    expect(reports[0]!.e.code).toBe('STORE_UNAVAILABLE');
    await vi.advanceTimersByTimeAsync(1995);
    expect(timed.error).toBeInstanceOf(FinishedTimeoutError);
    expect(timed.error).toMatchObject({ jobId: 'b', timeoutMs: 2000, state: null });
    await vi.advanceTimersByTimeAsync(3000);
    expect(lists().length).toBeGreaterThan(3);
    expect(reports).toHaveLength(1);
    expect(waiting.settled).toBe(false);
    // Just after a poll: the next one is about a second away.
    await vi.advanceTimersByTimeAsync(1000 - (performance.now() % 1000) + 10);
    ctl.down = false;
    await complete(mem, 'a', '"back"');
    w.reconnected();
    await turns();
    expect(waiting).toMatchObject({ settled: true, value: 'back' });
    // A later failure streak is reported again.
    ctl.down = true;
    const again = track(w.wait('a', job.seq));
    await turns();
    expect(reports).toHaveLength(2);
    expect(again.settled).toBe(false);
  });

  it('finished: a failure streak that ends with no waiter left is reported again by the next waiter', async () => {
    let ctl!: ReturnType<typeof outageStore>['ctl'];
    const { mem, w, reports } = await setup({
      hub: false,
      wrap: (m) => {
        const o = outageStore(m);
        ctl = o.ctl;
        return o.store;
      },
    });
    const job = await addJob(mem, 'a');
    ctl.down = true;
    const ac = new AbortController();
    const first = track(w.wait('a', job.seq, { signal: ac.signal }));
    await turns();
    expect(reports).toHaveLength(1);
    ac.abort();
    await turns();
    expect(first.settled).toBe(true);
    expect(w.size).toBe(0);
    // Still down, but nobody waited through it: a new waiter meeting the outage reports it.
    const again = track(w.wait('a', job.seq));
    await turns();
    expect(reports).toHaveLength(2);
    expect(again.settled).toBe(false);
  });

  it('finished: 100 waiters on one id make one read per trigger and settle alike', async () => {
    const { mem, w, lists } = await setup();
    const job = await addJob(mem, 'a');
    const ps = Array.from({ length: 100 }, () => track(w.wait('a', job.seq)));
    await turns();
    expect(lists()).toHaveLength(1);
    expect(w.size).toBe(1);
    await complete(mem, 'a', '{"n":5}');
    await turns();
    expect(lists()).toHaveLength(2);
    expect(ps.every((p) => p.settled)).toBe(true);
    expect(new Set(ps.map((p) => p.value)).size).toBe(1);
    expect(ps[0]!.value).toEqual({ n: 5 });
    await expect(settled(w.wait('a', job.seq))).resolves.toEqual({ n: 5 });
    expect(lists()).toHaveLength(3);
  });

  it('finished: undefined and null results resolve as stored; an unreadable result rejects DeserializationError', async () => {
    const { mem, w } = await setup();
    const none = await addJob(mem, 'none');
    const nul = await addJob(mem, 'nul');
    const bad = await addJob(mem, 'bad');
    const pNone = w.wait('none', none.seq);
    const pNul = w.wait('nul', nul.seq);
    const pBad = w.wait('bad', bad.seq);
    void pBad.catch(() => {});
    await turns();
    const tokens = new Map((await claimJobs(mem, SCOPE, { limit: 10 })).map((j) => [j.id, j.token]));
    await mem.complete(SCOPE, { id: 'none', token: tokens.get('none')!, result: null });
    await mem.complete(SCOPE, { id: 'nul', token: tokens.get('nul')!, result: 'null' });
    await mem.complete(SCOPE, { id: 'bad', token: tokens.get('bad')!, result: '{not json' });
    await expect(settled(pNone)).resolves.toBeUndefined();
    await expect(settled(pNul)).resolves.toBeNull();
    const e = await settled(pBad).catch((x: unknown) => x);
    expect(e).toBeInstanceOf(DeserializationError);
    expect((e as DeserializationError).message).not.toContain('{not json');
    expect(w.size).toBe(0);
  });

  it('finished: an aborted signal rejects at once with no read, retain or timer', async () => {
    const { mem, w, retain, calls } = await setup();
    const job = await addJob(mem, 'a');
    const before = calls.length;
    const reason = new Error('already');
    const p = w.wait('a', job.seq, { signal: AbortSignal.abort(reason), timeoutMs: 1000 });
    expect(w.size).toBe(0);
    await expect(p).rejects.toBe(reason);
    await turns();
    expect(calls.length).toBe(before);
    expect(retain).not.toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);
  });
});
