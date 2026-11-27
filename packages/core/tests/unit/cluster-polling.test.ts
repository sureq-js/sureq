import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ClusterEvent } from '../../src/events/cluster-types.js';
import type { ErrorEvent } from '../../src/events/types.js';
import { Queue } from '../../src/queue/queue.js';
import type { QueueOptions } from '../../src/queue/options.js';
import type { ChangedSinceRequest, ChangedSinceResult, JobChange, Store, StoreEventHandlers } from '../../src/store/contract.js';
import { defineCapabilities } from '../../src/store/capabilities.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { useFakeTime } from '../helpers/fake-time.js';
import { silent } from '../helpers/harness.js';
import { live } from '../helpers/pods.js';
import { spyStore } from '../helpers/spy-store.js';

const closers: Queue[] = [];
afterEach(async () => {
  vi.useRealTimers();
  await Promise.all(closers.splice(0).map((q) => q.close({ timeoutMs: 100 })));
});

/** A view of `store` without `events`: core can only poll its change feed. */
function feedOnly(store: Store): Store {
  return Object.create(spyStore(store).store, { capabilities: { value: defineCapabilities({ ...store.capabilities, events: false }) } }) as Store;
}

/** A Queue named `ev` over `store`, closed after the test. */
function queueOn(store: Store, opts: QueueOptions = {}): Queue {
  const q = new Queue('ev', { logger: silent, ...opts, store });
  closers.push(q);
  return q;
}

/** A store without `events` whose change feed answers each request from `answer`; the requests are kept. */
function scripted(answer: (req: ChangedSinceRequest, n: number) => ChangedSinceResult | Promise<ChangedSinceResult>) {
  const reqs: ChangedSinceRequest[] = [];
  const { store } = spyStore(new MemoryStore(), {
    changedSince: async (_scope, req) => {
      reqs.push(req);
      return answer(req, reqs.length);
    },
  });
  return { store: feedOnly(store), reqs };
}

/** Deliver what a round just took in: fake timers put a turn queued from inside a timer 1 ms later. */
const turns = () => vi.advanceTimersByTimeAsync(1);

const change = (o: Partial<JobChange> = {}): JobChange => ({ jobId: 'j1', state: 'completed', attempt: 1, rev: 3, updatedAt: 10_000, ...o });
const page = (changes: JobChange[], cursor: string, more = false): ChangedSinceResult => ({ expired: false, changes, cursor, more });

describe('cluster polling', () => {
  it('events: polling fallback reports completed/failed/active observations', async () => {
    const q = queueOn(feedOnly(new MemoryStore()), { events: { pollIntervalMs: 250 } });
    const got: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void got.push(e));
    let hold!: () => void;
    const held = new Promise<void>((r) => (hold = r));
    q.process(async (job) => {
      if (job.data === 'fail') throw new Error('boom');
      if (job.data === 'hold') await held;
      return 1;
    }, live);
    const { job: ok } = await q.add('ok');
    const { job: bad } = await q.add('fail', { maxAttempts: 1 });
    const { job: busy } = await q.add('hold');
    const seen = (id: string) => got.filter((e) => e.jobId === id).map((e) => e.event);
    await vi.waitFor(() => {
      expect(seen(ok.id)).toContain('completed');
      expect(seen(bad.id)).toContain('failed');
      expect(seen(busy.id)).toContain('active');
    }, { timeout: 5000 });
    hold();
    const completed = got.find((e) => e.jobId === ok.id && e.event === 'completed')!;
    expect(completed).toEqual({
      eventId: expect.stringMatching(new RegExp(`^default:ev:${ok.id}:\\d+:\\d+:completed$`)),
      event: 'completed', queue: 'ev', jobId: ok.id, state: 'completed', attempt: 1, at: expect.any(Number), origin: { podId: '' },
    });
    expect(got.find((e) => e.jobId === bad.id && e.event === 'failed')).toMatchObject({ state: 'failed', origin: { podId: '' } });
    expect(got.find((e) => e.jobId === busy.id && e.event === 'active')).toMatchObject({ state: 'active', origin: { podId: '' } });
    expect(q.cluster.status()).toMatchObject({ mode: 'polling', connected: true });
  });

  it('events: polling fallback dedupes lookback overlaps', async () => {
    useFakeTime();
    const a = change({ jobId: 'a', rev: 1 });
    const b = change({ jobId: 'b', rev: 1 });
    const c = change({ jobId: 'c', rev: 1 });
    const { store, reqs } = scripted((_req, n) => {
      if (n === 1) return page([a], 'k1', true);
      if (n === 2) return page([b], 'k2');
      // The next round looks back 5 s and sees b again.
      return page(n === 3 ? [b, c] : [], 'k3');
    });
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    const got: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void got.push(e));
    await vi.advanceTimersByTimeAsync(0);
    expect(reqs).toEqual([{ cursor: null, limit: 500, lookbackMs: 5000 }, { cursor: 'k1', limit: 500, lookbackMs: 0 }]);
    await vi.advanceTimersByTimeAsync(1000);
    expect(reqs[2]).toEqual({ cursor: 'k2', limit: 500, lookbackMs: 5000 });
    await vi.advanceTimersByTimeAsync(1000);
    expect(got.map((e) => e.jobId)).toEqual(['a', 'b', 'c']);
    expect(new Set(got.map((e) => e.eventId)).size).toBe(3);
  });

  it('events: polling starts after pollIntervalMs without a connection and stops when it returns', async () => {
    useFakeTime();
    const inner = new MemoryStore();
    const handlers: StoreEventHandlers[] = [];
    const { store, calls } = spyStore(inner, {
      subscribeEvents: async (_scope, h) => {
        handlers.push(h);
        return async () => {};
      },
    });
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    const got: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void got.push(e));
    const polls = () => calls.filter((c) => c.op === 'changedSince').length;
    await vi.advanceTimersByTimeAsync(0);
    expect(handlers).toHaveLength(1);
    handlers[0]!.onStatus({ connected: true, gap: false });
    await vi.advanceTimersByTimeAsync(5000);
    expect(polls()).toBe(0);
    handlers[0]!.onStatus({ connected: false, gap: true });
    await vi.advanceTimersByTimeAsync(999);
    expect(polls()).toBe(0);
    expect(q.cluster.status()).toEqual({ mode: 'notify', connected: false });
    await vi.advanceTimersByTimeAsync(1);
    expect(polls()).toBe(1);
    expect(q.cluster.status()).toEqual({ mode: 'polling', connected: true });
    const { job } = await q.add(1);
    await vi.advanceTimersByTimeAsync(1000);
    expect(polls()).toBe(2);
    await turns();
    expect(got.map((e) => [e.event, e.jobId, e.origin.podId])).toEqual([['added', job.id, '']]);
    handlers[0]!.onStatus({ connected: true, gap: true });
    expect(q.cluster.status()).toEqual({ mode: 'notify', connected: true, lastEventAt: got[0]!.at });
    await vi.advanceTimersByTimeAsync(5000);
    expect(polls()).toBe(2);
    expect(got.map((e) => e.event)).toEqual(['added', 'resync']);
  });

  it('events: a polling round reads at most 20 pages and the next round goes on from its cursor', async () => {
    useFakeTime();
    // A feed that always has more: a round never ends by itself.
    const { store, reqs } = scripted((_req, n) => page([change({ jobId: `j${n}` })], `k${n}`, true));
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    q.cluster.on('*', () => {});
    await turns();
    expect(reqs).toHaveLength(20);
    expect(reqs[19]).toEqual({ cursor: 'k19', limit: 500, lookbackMs: 0 });
    await vi.advanceTimersByTimeAsync(500);
    expect(reqs).toHaveLength(20);
    await vi.advanceTimersByTimeAsync(500);
    expect(reqs).toHaveLength(40);
    // Cut short, so no lookback: looking back again would read the same pages over.
    expect(reqs[20]).toEqual({ cursor: 'k20', limit: 500, lookbackMs: 0 });
    expect(q.cluster.status()).toMatchObject({ mode: 'polling', connected: true });
  });

  it('events: a polling round ends when the cursor does not advance', async () => {
    useFakeTime();
    // Says there is more but never moves its cursor.
    const { store, reqs } = scripted(() => page([], 'k1', true));
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    q.cluster.on('*', () => {});
    await turns();
    expect(reqs.map((r) => r.cursor)).toEqual([null, 'k1']);
    await vi.advanceTimersByTimeAsync(1000);
    // The lookback page may end where it began; only the page after it, asked without lookback, proves the cursor stuck.
    expect(reqs.map((r) => r.cursor)).toEqual([null, 'k1', 'k1', 'k1']);
    expect(reqs[2]).toEqual({ cursor: 'k1', limit: 500, lookbackMs: 5000 });
    expect(reqs[3]).toEqual({ cursor: 'k1', limit: 500, lookbackMs: 0 });
  });

  it('events: a full lookback page that ends on the cursor goes on to the next page', async () => {
    useFakeTime();
    // 500 changes inside the lookback window: the page ends on the row the cursor already stands on.
    const recent = Array.from({ length: 500 }, (_, i) => change({ jobId: `old${i}` }));
    const { store, reqs } = scripted((req) => {
      if (req.cursor === null) return page([], 'k1');
      if (req.lookbackMs > 0) return page(recent, 'k1', true);
      return page([change({ jobId: 'new' })], 'k2');
    });
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    const got: string[] = [];
    q.cluster.on('*', (e) => void got.push(e.jobId ?? ''));
    await turns();
    await vi.advanceTimersByTimeAsync(1000);
    expect(reqs[1]).toEqual({ cursor: 'k1', limit: 500, lookbackMs: 5000 });
    expect(reqs[2]).toEqual({ cursor: 'k1', limit: 500, lookbackMs: 0 });
    expect(got).toContain('new');
    await vi.advanceTimersByTimeAsync(1000);
    // The next round starts from where the last page left off.
    expect(reqs[3]).toEqual({ cursor: 'k2', limit: 500, lookbackMs: 5000 });
  });

  it('events: an expired cursor raises resync and restarts', async () => {
    useFakeTime();
    const { store, reqs } = scripted((_req, n) => {
      if (n === 1) return page([change({ jobId: 'a' })], 'k1');
      if (n === 2) return { expired: true };
      return page([change({ jobId: 'b' })], 'k2');
    });
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    const star: ClusterEvent[] = [];
    const resync: ClusterEvent[] = [];
    const completed: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void star.push(e));
    q.cluster.on('resync', (e) => void resync.push(e));
    q.cluster.on('completed', (e) => void completed.push(e));
    await vi.advanceTimersByTimeAsync(2000);
    await turns();
    expect(reqs.map((r) => r.cursor)).toEqual([null, 'k1', null]);
    expect(reqs[2]).toEqual({ cursor: null, limit: 500, lookbackMs: 5000 });
    expect(star.map((e) => e.event)).toEqual(['completed', 'resync', 'completed']);
    expect(resync).toEqual([star[1]]);
    expect(completed.map((e) => e.jobId)).toEqual(['a', 'b']);
    expect(star[1]).toMatchObject({ event: 'resync', queue: 'ev', origin: { podId: q.internals.client.podId } });
  });

  it('events: polling never delivers progress or duplicate', async () => {
    const q = queueOn(feedOnly(new MemoryStore()), { events: { pollIntervalMs: 250 } });
    const got: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void got.push(e));
    await q.add(1, { id: 'x' });
    await q.add(1, { id: 'x' });
    let done = false;
    q.process(async (_job, ctx) => {
      await ctx.progress(10);
      await ctx.progress(20);
      done = true;
    }, live);
    await vi.waitFor(() => expect(done).toBe(true));
    await vi.waitFor(() => expect(got.map((e) => e.event)).toContain('completed'), { timeout: 5000 });
    await new Promise((r) => setTimeout(r, 300));
    const events = got.map((e) => e.event);
    expect(events).not.toContain('progress');
    expect(events).not.toContain('duplicate');
    expect(events).toEqual(expect.arrayContaining(['added', 'active', 'completed']));
  });

  it('events: polling reports a row committed by a transaction shorter than the lookback', async () => {
    useFakeTime();
    const { store, reqs } = scripted((_req, n) => {
      if (n === 1) return page([change({ jobId: 'a', updatedAt: 10_000 })], 'k1');
      // Committed late: stamped 3 s before where the cursor stood, so only the lookback finds it.
      if (n === 2) return page([change({ jobId: 'late', updatedAt: 7_000 })], 'k2');
      return page([], 'k2');
    });
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    const got: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void got.push(e));
    await vi.advanceTimersByTimeAsync(1000);
    await turns();
    expect(reqs[1]).toEqual({ cursor: 'k1', limit: 500, lookbackMs: 5000 });
    expect(got.map((e) => [e.jobId, e.at])).toEqual([['a', 10_000], ['late', 7_000]]);
    expect(q.cluster.status().lastEventAt).toBe(10_000);
  });

  it('events: a failing poll is reported once per failure streak and polling goes on', async () => {
    useFakeTime();
    const { store, reqs } = scripted((_req, n) => {
      if (n === 2 || n === 3) throw new Error('feed down');
      if (n === 5) throw new Error('feed down again');
      return page([change({ jobId: `j${n}` })], `k${n}`);
    });
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    const errors: ErrorEvent[] = [];
    q.on('error', (e) => void errors.push(e));
    const got: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void got.push(e));
    await vi.advanceTimersByTimeAsync(0);
    expect(q.cluster.status()).toEqual({ mode: 'polling', connected: true, lastEventAt: 10_000 });
    await vi.advanceTimersByTimeAsync(2000);
    expect(reqs).toHaveLength(3);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ source: 'store', context: { operation: 'changedSince' } });
    expect(q.cluster.status()).toMatchObject({ mode: 'polling', connected: false });
    await vi.advanceTimersByTimeAsync(1000);
    expect(reqs[3]).toEqual({ cursor: 'k1', limit: 500, lookbackMs: 5000 });
    expect(q.cluster.status()).toMatchObject({ mode: 'polling', connected: true });
    await vi.advanceTimersByTimeAsync(1000);
    expect(errors).toHaveLength(2);
    expect(got.map((e) => e.jobId)).toEqual(['j1', 'j4']);
  });

  it('events: polling stops when the last listener leaves and on close', async () => {
    useFakeTime();
    const { store, reqs } = scripted(() => page([], 'k'));
    const q = queueOn(store, { events: { pollIntervalMs: 1000 } });
    const off = q.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(1500);
    expect(reqs).toHaveLength(2);
    off();
    await vi.advanceTimersByTimeAsync(5000);
    expect(reqs).toHaveLength(2);
    // A store without live events only ever polls.
    expect(q.cluster.status()).toEqual({ mode: 'polling', connected: false });
    q.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(0);
    expect(reqs).toHaveLength(3);
    // A fresh start: the cursor of the earlier polling is not resumed.
    expect(reqs[2]!.cursor).toBeNull();
    await q.close();
    await vi.advanceTimersByTimeAsync(5000);
    expect(reqs).toHaveLength(3);
  });

  it('events: a queue opened after every queue on the store closed polls at its own pollIntervalMs', async () => {
    useFakeTime();
    const { store, reqs } = scripted(() => page([], 'k'));
    const first = queueOn(store, { events: { pollIntervalMs: 1000 } });
    first.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(2500);
    expect(reqs).toHaveLength(3);
    await first.close();
    reqs.length = 0;
    const second = queueOn(store, { events: { pollIntervalMs: 5000 } });
    second.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(0);
    expect(reqs).toHaveLength(1);
    // At the first queue's 1 s there would be four more polls by now.
    await vi.advanceTimersByTimeAsync(4500);
    expect(reqs).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1000);
    expect(reqs).toHaveLength(2);
  });
});
