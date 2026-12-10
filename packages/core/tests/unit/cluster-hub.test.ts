import { afterEach, describe, expect, it, vi } from 'vitest';
import { ClusterHub, DEDUPE_CAP, DEDUPE_WINDOW_MS, hubFor } from '../../src/events/cluster-hub.js';
import type { ClusterEvent } from '../../src/events/cluster-types.js';
import type { StoreClient } from '../../src/store/client.js';
import type { ErrorEvent } from '../../src/events/types.js';
import { Queue } from '../../src/queue/queue.js';
import type { QueueOptions } from '../../src/queue/options.js';
import type { StoreEvent, StoreEventHandlers } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { useFakeTime } from '../helpers/fake-time.js';
import { silent } from '../helpers/harness.js';
import { spyStore } from '../helpers/spy-store.js';

const closers: Queue[] = [];
afterEach(async () => {
  vi.useRealTimers();
  await Promise.all(closers.splice(0).map((q) => q.close({ timeoutMs: 100 })));
});

const tick = () => new Promise<void>((r) => setImmediate(r));
const settle = async (n = 5) => {
  for (let i = 0; i < n; i++) await tick();
};

/** A queue `ev` whose store hands the test the event handlers instead of publishing: the test drives them. */
function driven(opts: QueueOptions = {}, subscribe?: (n: number) => Promise<void>) {
  const inner = new MemoryStore();
  const handlers: StoreEventHandlers[] = [];
  let n = 0;
  const { store, calls } = spyStore(inner, {
    subscribeEvents: async (_scope, h) => {
      await subscribe?.(++n);
      handlers.push(h);
      return async () => {};
    },
  });
  const q = new Queue('ev', { logger: silent, ...opts, store });
  closers.push(q);
  const last = () => handlers[handlers.length - 1]!;
  return {
    q, calls, handlers,
    push: (...records: StoreEvent[]) => records.forEach((r) => last().onEvent(r)),
    status: (s: { connected: boolean; gap: boolean }) => last().onStatus(s),
  };
}

const rec = (o: Partial<StoreEvent> = {}): StoreEvent => ({
  queue: 'ev', jobId: 'j1', op: 'complete', from: 'active', to: 'completed', rev: 3, attempt: 1, at: 1000, podId: 'pod-x', ...o,
});

/** Listen on `'*'` and wait until the driven subscription is open. */
async function listening(d: ReturnType<typeof driven>): Promise<ClusterEvent[]> {
  const got: ClusterEvent[] = [];
  d.q.cluster.on('*', (e) => void got.push(e));
  await vi.waitFor(() => expect(d.handlers).toHaveLength(1));
  d.status({ connected: true, gap: false });
  return got;
}

describe('cluster hub', () => {
  it('events: duplicates dropped by eventId', async () => {
    const d = driven();
    const got = await listening(d);
    d.push(rec(), rec(), rec({ rev: 4, op: 'claim', from: 'waiting', to: 'active' }), rec());
    await settle();
    expect(got.map((e) => e.event)).toEqual(['completed', 'active']);
    expect(new Set(got.map((e) => e.eventId)).size).toBe(2);
  });

  it('events: repeated progress events of one attempt have distinct eventIds and all are delivered', async () => {
    const d = driven();
    const got = await listening(d);
    const progress = (rev: number, value: number) => rec({ op: 'setProgress', from: 'active', to: 'active', rev, progress: JSON.stringify(value) });
    d.push(progress(3, 10), progress(4, 20), progress(5, 30));
    await settle();
    expect(got.map((e) => e.event)).toEqual(['progress', 'progress', 'progress']);
    expect(new Set(got.map((e) => e.eventId)).size).toBe(3);
    expect(got.every((e) => e.attempt === 1)).toBe(true);
  });

  it('events: queue ignores events of other queues', async () => {
    const d = driven();
    const got = await listening(d);
    d.push(rec({ queue: 'other' }), rec({ jobId: 'j2' }));
    await settle();
    expect(got.map((e) => [e.queue, e.jobId])).toEqual([['ev', 'j2']]);

    // Through a real store: a queue of another name on the same store object is never heard.
    const store = new MemoryStore();
    const ev = new Queue('ev', { logger: silent, store });
    const other = new Queue('other', { logger: silent, store });
    closers.push(ev, other);
    const heard: ClusterEvent[] = [];
    ev.cluster.on('*', (e) => void heard.push(e));
    await vi.waitFor(() => expect(ev.cluster.status().connected).toBe(true));
    await other.add(1);
    const { job } = await ev.add(2);
    await vi.waitFor(() => expect(heard).toHaveLength(1));
    await settle();
    expect(heard.map((e) => [e.queue, e.jobId])).toEqual([['ev', job.id]]);
  });

  it('events: the dedupe set keeps at most 100000 ids and evicts the oldest first', async () => {
    // accept() needs nothing of the client: the hub is never retained here.
    const hub = new ClusterHub({} as StoreClient, { namespace: 'ns', queue: 'q' });
    const got: string[] = [];
    hub.onEvent((e) => void got.push(e.eventId));
    const at = (i: number): ClusterEvent => ({ eventId: `id-${i}`, event: 'added', queue: 'q', at: 1, origin: { podId: 'p' } });
    expect(DEDUPE_CAP).toBe(100_000);
    // In chunks below the backlog cap, so nothing is dropped from delivery.
    for (let i = 0; i < DEDUPE_CAP + 10; i++) {
      hub.accept(at(i));
      if (i % 5000 === 0) await hub.settle();
    }
    await hub.settle();
    expect(hub.dedupeSize).toBe(DEDUPE_CAP);
    expect(got).toHaveLength(DEDUPE_CAP + 10);
    got.length = 0;
    // id-0 was evicted, so it is new again; the newest id is still a repeat.
    hub.accept(at(0));
    hub.accept(at(DEDUPE_CAP + 9));
    await hub.settle();
    expect(got).toEqual(['id-0']);
    expect(hub.dedupeSize).toBe(DEDUPE_CAP);
  });

  it('events: the last release forgets the ids dedupe remembers', async () => {
    // the hub of a scope lives as long as its store client: a queue name used once must not keep its ids
    const d = driven();
    const got: ClusterEvent[] = [];
    const stop = d.q.cluster.on('*', (e) => void got.push(e));
    await vi.waitFor(() => expect(d.handlers).toHaveLength(1));
    d.status({ connected: true, gap: false });
    d.push(rec({ jobId: 'a' }), rec({ jobId: 'b' }));
    await vi.waitFor(() => expect(got).toHaveLength(2));
    const hub = hubFor(d.q.internals.client, { namespace: 'default', queue: 'ev' });
    expect(hub.dedupeSize).toBe(2);
    stop();
    await settle();
    expect(hub.dedupeSize).toBe(0);
  });

  it('events: an id seen longer than the dedupe window ago is delivered again', async () => {
    useFakeTime();
    const hub = new ClusterHub({} as StoreClient, { namespace: 'ns', queue: 'q' });
    const got: string[] = [];
    hub.onEvent((e) => void got.push(e.eventId));
    const e: ClusterEvent = { eventId: 'one', event: 'added', queue: 'q', at: 1, origin: { podId: 'p' } };
    hub.accept(e);
    await vi.advanceTimersByTimeAsync(DEDUPE_WINDOW_MS - 1);
    hub.accept(e);
    await vi.advanceTimersByTimeAsync(1);
    hub.accept(e);
    await hub.settle();
    expect(got).toEqual(['one', 'one']);
    expect(hub.dedupeSize).toBe(1);
  });

  it('events: backlog over 10000 drops oldest and raises resync', async () => {
    const d = driven();
    const got = await listening(d);
    const records = Array.from({ length: 10_005 }, (_, i) => rec({ jobId: `j${i + 1}`, rev: i + 1 }));
    // One burst before any listener can run.
    d.push(...records);
    await vi.waitFor(() => expect(got.filter((e) => e.event !== 'resync')).toHaveLength(10_000), { timeout: 5000 });
    await settle();
    const resyncs = got.filter((e) => e.event === 'resync');
    expect(resyncs).toHaveLength(1);
    expect(got[0]!.event).toBe('resync');
    const delivered = got.filter((e) => e.event !== 'resync');
    expect(delivered[0]!.jobId).toBe('j6');
    expect(delivered[delivered.length - 1]!.jobId).toBe('j10005');
  });

  it('events: listener reconnect emits resync to star and resync listeners only', async () => {
    const d = driven();
    const star = await listening(d);
    const resync: ClusterEvent[] = [];
    const completed: ClusterEvent[] = [];
    d.q.cluster.on('resync', (e) => void resync.push(e));
    d.q.cluster.on('completed', (e) => void completed.push(e));
    await settle();
    expect(star).toEqual([]);
    d.status({ connected: false, gap: true });
    expect(d.q.cluster.status()).toEqual({ mode: 'notify', connected: false });
    d.status({ connected: true, gap: true });
    expect(d.q.cluster.status().connected).toBe(true);
    await settle();
    expect(star).toHaveLength(1);
    expect(resync).toEqual(star);
    expect(completed).toEqual([]);
    expect(star[0]).toEqual({ event: 'resync', eventId: 'resync:1', queue: 'ev', at: expect.any(Number), origin: { podId: d.q.internals.client.podId } });
  });

  it('events: a failing subscribe retries with backoff', async () => {
    useFakeTime();
    const d = driven({ reconnect: { initialDelay: 100, maxDelay: 1000, factor: 2, jitter: 0 } }, async (n) => {
      if (n <= 2) throw new Error('listener down');
    });
    const errors: ErrorEvent[] = [];
    d.q.on('error', (e) => void errors.push(e));
    const attempts = () => d.calls.filter((c) => c.op === 'subscribeEvents').length;
    const star: ClusterEvent[] = [];
    d.q.cluster.on('*', (e) => void star.push(e));
    await vi.advanceTimersByTimeAsync(0);
    expect(attempts()).toBe(1);
    expect(d.q.cluster.status()).toEqual({ mode: 'notify', connected: false });
    await vi.advanceTimersByTimeAsync(99);
    expect(attempts()).toBe(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(attempts()).toBe(2);
    await vi.advanceTimersByTimeAsync(199);
    expect(attempts()).toBe(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(attempts()).toBe(3);
    expect(d.handlers).toHaveLength(1);
    d.status({ connected: true, gap: false });
    expect(d.q.cluster.status().connected).toBe(true);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ source: 'store', context: { operation: 'subscribeEvents' } });
    // Listeners existed while it was down: the first status after the failures raises one resync.
    await vi.advanceTimersByTimeAsync(0);
    expect(star.map((e) => e.event)).toEqual(['resync']);
  });

  it('events: a subscribe recovered on a store that reports its start status before answering raises resync', async () => {
    useFakeTime();
    const inner = new MemoryStore();
    let n = 0;
    const { store } = spyStore(inner, {
      subscribeEvents: async (scope, h) => {
        if (++n <= 2) throw new Error('listener down');
        // The memory store queues its start status in a microtask, before this call's answer reaches core.
        return inner.subscribeEvents(scope, h);
      },
    });
    const q = new Queue('ev', { logger: silent, store, reconnect: { initialDelay: 100, maxDelay: 1000, factor: 2, jitter: 0 } });
    closers.push(q);
    const star: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void star.push(e));
    await vi.advanceTimersByTimeAsync(400);
    expect(n).toBe(3);
    expect(q.cluster.status().connected).toBe(true);
    expect(star.map((e) => e.event)).toEqual(['resync']);
  });

  it('events: a hung unsubscribe never holds a later close past the call deadline', async () => {
    useFakeTime();
    const inner = new MemoryStore();
    const { store } = spyStore(inner, {
      subscribeEvents: async (scope, h) => {
        await inner.subscribeEvents(scope, h);
        return () => new Promise<void>(() => {});
      },
    });
    const opts = { logger: silent, store, storeCallTimeout: 500, shutdownAbortGrace: 0, shutdownTimeout: 60_000 };
    const first = new Queue('ev', opts);
    const second = new Queue('ev', opts);
    first.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(10);
    expect(first.cluster.status().connected).toBe(true);
    void first.close();
    second.cluster.on('*', () => {});
    let closed = false;
    void second.close().then(() => (closed = true));
    // Close itself would give up only after shutdownTimeout plus a second; the unsubscribe has the call deadline.
    await vi.advanceTimersByTimeAsync(600);
    expect(closed).toBe(true);
  });

  it('events: a subscribe that never answers times out and retries', async () => {
    useFakeTime();
    const d = driven({ storeCallTimeout: 500, reconnect: { initialDelay: 100, maxDelay: 1000, factor: 2, jitter: 0 } }, async (n) => {
      if (n === 1) await new Promise(() => {});
    });
    const errors: ErrorEvent[] = [];
    d.q.on('error', (e) => void errors.push(e));
    const attempts = () => d.calls.filter((c) => c.op === 'subscribeEvents').length;
    d.q.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(499);
    expect(attempts()).toBe(1);
    expect(errors).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ source: 'store', context: { operation: 'subscribeEvents' } });
    await vi.advanceTimersByTimeAsync(100);
    expect(attempts()).toBe(2);
    d.status({ connected: true, gap: false });
    expect(d.q.cluster.status().connected).toBe(true);
  });

  it('events: a hung subscribe never blocks close or leaks listeners', async () => {
    useFakeTime();
    const inner = new MemoryStore();
    const handlers: StoreEventHandlers[] = [];
    const { store, calls } = spyStore(inner, {
      subscribeEvents: (_scope, h) => {
        handlers.push(h);
        return new Promise(() => {});
      },
    });
    const opts = { logger: silent, store, shutdownAbortGrace: 0 };
    const first = new Queue('ev', opts);
    const heard: ClusterEvent[] = [];
    first.cluster.on('*', (e) => void heard.push(e));
    await vi.advanceTimersByTimeAsync(0);
    expect(calls.filter((c) => c.op === 'subscribeEvents')).toHaveLength(1);
    let firstClosed = false;
    void first.close({ timeoutMs: 0 }).then(() => (firstClosed = true));
    await vi.advanceTimersByTimeAsync(10);
    expect(firstClosed).toBe(true);
    // A record arriving later on the hung channel reaches no listener of the closed queue.
    const errors: ErrorEvent[] = [];
    first.on('error', (e) => void errors.push(e));
    handlers[0]!.onEvent(rec());
    await vi.advanceTimersByTimeAsync(10);
    expect(heard).toEqual([]);
    // Nor does the hung call's timeout reach the closed queue as an error.
    await vi.advanceTimersByTimeAsync(31_000);
    expect(errors).toEqual([]);

    // A second queue object on the same client (and hub) listens and closes just as promptly.
    const second = new Queue('ev', opts);
    second.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(0);
    let secondClosed = false;
    void second.close({ timeoutMs: 0 }).then(() => (secondClosed = true));
    await vi.advanceTimersByTimeAsync(10);
    expect(secondClosed).toBe(true);
  });

  it('events: close while a subscribe is in flight releases it once it lands', async () => {
    const inner = new MemoryStore();
    let land!: () => void;
    const landed = new Promise<void>((r) => (land = r));
    let unsubscribed = 0;
    const { store } = spyStore(inner, {
      subscribeEvents: async (scope, h) => {
        await landed;
        const off = await inner.subscribeEvents(scope, h);
        return async () => {
          unsubscribed++;
          await off();
        };
      },
    });
    const q = new Queue('ev', { logger: silent, store });
    const heard: ClusterEvent[] = [];
    q.cluster.on('*', (e) => void heard.push(e));
    await settle();
    const started = Date.now();
    await q.close({ timeoutMs: 100 });
    // Not held until the store-call deadline of close (about 3 s here) by the subscribe in flight.
    expect(Date.now() - started).toBeLessThan(500);
    expect(unsubscribed).toBe(0);
    land();
    await vi.waitFor(() => expect(unsubscribed).toBe(1));
    expect(q.cluster.status().connected).toBe(false);
    expect(heard).toEqual([]);
  });

  it('events: two queue objects share a hub; one closing leaves the other subscribed and receiving', async () => {
    const inner = new MemoryStore();
    let unsubscribed = 0;
    const { store, calls } = spyStore(inner, {
      subscribeEvents: async (scope, h) => {
        const off = await inner.subscribeEvents(scope, h);
        return async () => {
          unsubscribed++;
          await off();
        };
      },
    });
    const first = new Queue('ev', { logger: silent, store });
    const second = new Queue('ev', { logger: silent, store });
    closers.push(second);
    const heardFirst: ClusterEvent[] = [];
    const heardSecond: ClusterEvent[] = [];
    first.cluster.on('*', (e) => void heardFirst.push(e));
    second.cluster.on('*', (e) => void heardSecond.push(e));
    await vi.waitFor(() => expect(second.cluster.status().connected).toBe(true));
    await first.close();
    expect(unsubscribed).toBe(0);
    expect(second.cluster.status().connected).toBe(true);
    const { job } = await second.add(1);
    await vi.waitFor(() => expect(heardSecond.map((e) => e.jobId)).toEqual([job.id]));
    expect(heardFirst).toEqual([]);
    expect(calls.filter((c) => c.op === 'subscribeEvents')).toHaveLength(1);
  });

  it('events: a fired once listener releases an auto subscription', async () => {
    const inner = new MemoryStore();
    let unsubscribed = 0;
    const { store } = spyStore(inner, {
      subscribeEvents: async (scope, h) => {
        const off = await inner.subscribeEvents(scope, h);
        return async () => {
          unsubscribed++;
          await off();
        };
      },
    });
    const q = new Queue('ev', { logger: silent, store });
    closers.push(q);
    const heard: ClusterEvent[] = [];
    q.cluster.once('added', (e) => void heard.push(e));
    await vi.waitFor(() => expect(q.cluster.status().connected).toBe(true));
    await q.add(1);
    await vi.waitFor(() => expect(heard).toHaveLength(1));
    await vi.waitFor(() => expect(unsubscribed).toBe(1));
    expect(q.cluster.status().connected).toBe(false);
    await q.add(2);
    await settle();
    expect(heard).toHaveLength(1);
  });
});
