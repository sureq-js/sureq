import { afterEach, describe, expect, it, vi } from 'vitest';
import { ListenerError } from '../../src/errors/catalog.js';
import type { ClusterEvent } from '../../src/events/cluster-types.js';
import type { ErrorEvent } from '../../src/events/types.js';
import { Queue } from '../../src/queue/queue.js';
import type { QueueOptions } from '../../src/queue/options.js';
import { defineCapabilities } from '../../src/store/capabilities.js';
import type { Store } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { silent } from '../helpers/harness.js';
import { live, podView } from '../helpers/pods.js';
import { spyStore } from '../helpers/spy-store.js';

const closers: Queue[] = [];
afterEach(async () => {
  await Promise.all(closers.splice(0).map((q) => q.close({ timeoutMs: 100 })));
});

const tick = () => new Promise<void>((r) => setImmediate(r));
const settle = async () => {
  for (let i = 0; i < 5; i++) await tick();
};

/** A Queue named `ev` over `store`, closed after the test. */
function queueOn(store: Store, opts: QueueOptions = {}, name = 'ev'): Queue {
  const q = new Queue(name, { logger: silent, ...opts, store });
  closers.push(q);
  return q;
}

/** Two pods: each a Queue on its own client over one shared MemoryStore. */
function pods(opts: { a?: QueueOptions; b?: QueueOptions } = {}) {
  const store = new MemoryStore();
  return { store, a: queueOn(podView(store), opts.a), b: queueOn(podView(store), opts.b) };
}

const connected = (q: Queue) => vi.waitFor(() => expect(q.cluster.status()).toMatchObject({ mode: 'notify', connected: true }));
const podOf = (q: Queue) => q.internals.client.podId;

describe('cluster events', () => {
  it('events: completed on pod A received by pod B', async () => {
    const { a, b } = pods();
    const got: ClusterEvent[] = [];
    b.cluster.on('completed', (e) => void got.push(e));
    await connected(b);
    a.process(async () => 1, live);
    const { job } = await a.add(1);
    await vi.waitFor(() => expect(got).toHaveLength(1));
    expect(got[0]).toMatchObject({ event: 'completed', queue: 'ev', jobId: job.id, state: 'completed', attempt: 1, origin: { podId: podOf(a) } });
    expect(got[0]!.origin.workerId).toEqual(expect.any(String));
    expect(podOf(a)).not.toBe(podOf(b));
    expect(b.cluster.status()).toEqual({ mode: 'notify', connected: true, lastEventAt: got[0]!.at });
  });

  it('events: a job id removed and added again within the dedupe window is delivered again on another pod', async () => {
    const { a, b } = pods();
    const got: ClusterEvent[] = [];
    b.cluster.on('*', (e) => void got.push(e));
    await connected(b);
    a.process(async () => 1, live);
    const run = async () => {
      const done = new Promise<void>((r) => a.once('completed', () => r()));
      await a.add(1, { id: 'again' });
      await done;
    };
    await run();
    expect(await a.remove('again')).toBe(true);
    // Store time moves on, so the second life of the id is told apart from the first.
    await new Promise((r) => setTimeout(r, 5));
    await run();
    const events = () => got.filter((e) => e.jobId === 'again').map((e) => e.event);
    await vi.waitFor(() => expect(events()).toEqual(['added', 'active', 'completed', 'added', 'active', 'completed']));
  });

  it('events: own event delivered once through cluster path', async () => {
    const store = new MemoryStore();
    const view = podView(store);
    const a = queueOn(view);
    const twin = queueOn(view);
    const mine: ClusterEvent[] = [];
    const twins: ClusterEvent[] = [];
    a.cluster.on('*', (e) => void mine.push(e));
    twin.cluster.on('*', (e) => void twins.push(e));
    await connected(a);
    a.process(async () => 1, live);
    const { job } = await a.add(1);
    await vi.waitFor(() => expect(mine.map((e) => e.event)).toContain('completed'));
    await settle();
    expect(mine.map((e) => e.event)).toEqual(['added', 'active', 'completed']);
    expect(mine.every((e) => e.jobId === job.id && e.origin.podId === podOf(a))).toBe(true);
    expect(twins).toEqual(mine);
  });

  it('events: publish false suppresses cluster delivery but not local events', async () => {
    const { a, b } = pods({ a: { events: { publish: false } } });
    const seenByB: ClusterEvent[] = [];
    const seenByA: ClusterEvent[] = [];
    const localA: string[] = [];
    b.cluster.on('*', (e) => void seenByB.push(e));
    a.cluster.on('*', (e) => void seenByA.push(e));
    a.on('completed', ({ job }) => void localA.push(job.id));
    await connected(b);
    await connected(a);
    a.process(async () => 1, live);
    const first = await a.add(1);
    const second = await b.add(2);
    await vi.waitFor(() => expect(localA).toEqual([first.job.id, second.job.id]));
    await settle();
    // Only B's own write publishes; every write by A is silent, also to A itself.
    expect(seenByB.map((e) => [e.event, e.jobId, e.origin.podId])).toEqual([['added', second.job.id, podOf(b)]]);
    expect(seenByA).toEqual(seenByB);
  });

  it('events: subscribe false receives nothing', async () => {
    const store = new MemoryStore();
    const a = queueOn(podView(store));
    const spied = spyStore(podView(store));
    const b = queueOn(spied.store, { events: { subscribe: false } });
    const got: ClusterEvent[] = [];
    b.cluster.on('*', (e) => void got.push(e));
    const done: string[] = [];
    a.on('completed', ({ job }) => void done.push(job.id));
    a.process(async () => 1, live);
    await a.add(1);
    await b.add(2);
    await vi.waitFor(() => expect(done).toHaveLength(2));
    await settle();
    expect(got).toEqual([]);
    expect(b.cluster.status()).toEqual({ mode: 'off', connected: false });
    expect(spied.calls.filter((c) => c.op === 'subscribeEvents')).toEqual([]);
  });

  it('events: auto subscription opens and closes listeners', async () => {
    const store = new MemoryStore();
    let unsubscribed = 0;
    const spy = (inner: Store) => spyStore(inner, {
      subscribeEvents: async (scope, h) => {
        const off = await inner.subscribeEvents!(scope, h);
        return async () => {
          unsubscribed++;
          await off();
        };
      },
    });
    const auto = spy(podView(store));
    const q = queueOn(auto.store);
    const subscribes = () => auto.calls.filter((c) => c.op === 'subscribeEvents').length;
    await q.ready();
    await settle();
    expect(subscribes()).toBe(0);
    expect(q.cluster.status()).toEqual({ mode: 'notify', connected: false });
    const fn = () => {};
    const offCompleted = q.cluster.on('completed', fn);
    q.cluster.on('*', fn);
    await connected(q);
    expect(subscribes()).toBe(1);
    offCompleted();
    await settle();
    expect(unsubscribed).toBe(0);
    q.cluster.off('*', fn);
    await vi.waitFor(() => expect(unsubscribed).toBe(1));
    expect(q.cluster.status().connected).toBe(false);
    q.cluster.once('*', fn);
    await connected(q);
    expect(subscribes()).toBe(2);

    // subscribe: true listens from the start to close, without a listener.
    const always = spy(podView(store));
    const t = new Queue('ev', { logger: silent, store: always.store, events: { subscribe: true } });
    await vi.waitFor(() => expect(t.cluster.status().connected).toBe(true));
    expect(always.calls.filter((c) => c.op === 'subscribeEvents')).toHaveLength(1);
    const before = unsubscribed;
    await t.close();
    expect(unsubscribed).toBe(before + 1);
  });

  it('events: throwing cluster listener emits error and others still run', async () => {
    const { a } = pods();
    const errors: ErrorEvent[] = [];
    a.on('error', (e) => void errors.push(e));
    const ran: string[] = [];
    a.cluster.on('completed', () => {
      throw new Error('boom');
    });
    a.cluster.on('completed', async () => {
      throw new Error('rejected');
    });
    a.cluster.on('completed', (e) => void ran.push(e.jobId!));
    await connected(a);
    a.process(async () => 1, live);
    const { job } = await a.add(1);
    await vi.waitFor(() => expect(errors).toHaveLength(2));
    expect(ran).toEqual([job.id]);
    for (const e of errors) {
      expect(e.source).toBe('listener');
      expect(e.error).toBeInstanceOf(ListenerError);
      expect(e.context).toMatchObject({ queue: 'ev', event: 'cluster.completed' });
    }
    expect(errors.map((e) => (e.error.cause as Error).message).sort()).toEqual(['boom', 'rejected']);
  });

  it('events: pause on pod A emits paused on pod B', async () => {
    const { a, b } = pods();
    const got: ClusterEvent[] = [];
    b.cluster.on('paused', (e) => void got.push(e));
    b.cluster.on('resumed', (e) => void got.push(e));
    await connected(b);
    await a.pause();
    await a.resume();
    await vi.waitFor(() => expect(got).toHaveLength(2));
    expect(got.map((e) => [e.event, e.queue, e.origin.podId])).toEqual([['paused', 'ev', podOf(a)], ['resumed', 'ev', podOf(a)]]);
    expect(got[0]!.jobId).toBeUndefined();
  });

  it('events: closing pod reports the final events of its active jobs', async () => {
    const { a, b } = pods();
    const seenByA: ClusterEvent[] = [];
    const seenByB: ClusterEvent[] = [];
    a.cluster.on('*', (e) => void seenByA.push(e));
    b.cluster.on('*', (e) => void seenByB.push(e));
    await connected(a);
    await connected(b);
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let started = false;
    a.process(async () => {
      started = true;
      await gate;
      return 1;
    }, live);
    const { job } = await a.add(1);
    await vi.waitFor(() => expect(started).toBe(true));
    const closing = a.close({ timeoutMs: 5000 });
    await settle();
    release();
    await closing;
    const final = (list: ClusterEvent[]) => list.filter((e) => e.jobId === job.id && e.event === 'completed');
    expect(final(seenByA)).toHaveLength(1);
    expect(a.cluster.status().connected).toBe(false);
    await vi.waitFor(() => expect(final(seenByB)).toHaveLength(1));
  });

  it('events: ready() waits for the subscription of a queue that listens, and not without one', async () => {
    const caps = { transactions: true, skipLocked: true, notify: true, ttl: false, durable: false, shared: false } as const;
    const listening = queueOn(new MemoryStore());
    listening.cluster.on('*', () => {});
    await listening.ready();
    expect(listening.cluster.status()).toMatchObject({ mode: 'notify', connected: true });
    // Neither events nor a change feed, a change feed only, no listener, and listening turned off: nothing to wait for.
    const none = queueOn(Object.create(spyStore(new MemoryStore()).store, { capabilities: { value: defineCapabilities(caps) } }) as Store);
    const feed = queueOn(Object.create(spyStore(new MemoryStore()).store, { capabilities: { value: defineCapabilities({ ...caps, changeFeed: true }) } }) as Store);
    const hung = { subscribeEvents: () => new Promise<never>(() => {}) };
    const quiet = queueOn(spyStore(new MemoryStore(), hung).store);
    const off = queueOn(spyStore(new MemoryStore(), hung).store, { events: { subscribe: false } });
    for (const q of [none, feed, off]) q.cluster.on('*', () => {});
    // a ready() that waited for a subscription here would reject StoreNotReadyError at its timeout
    await Promise.all([none, feed, quiet, off].map((q) => q.ready({ timeoutMs: 1000 })));
  });

  it('events: ready() rejects StoreNotReadyError when the subscription is not up within timeoutMs', async () => {
    const caps = defineCapabilities({ transactions: true, skipLocked: true, notify: true, events: true, ttl: false, durable: false, shared: false });
    const store = Object.create(spyStore(new MemoryStore(), { subscribeEvents: () => new Promise<never>(() => {}) }).store, { capabilities: { value: caps } }) as Store;
    const q = queueOn(store);
    q.cluster.on('*', () => {});
    await expect(q.ready({ timeoutMs: 100 })).rejects.toMatchObject({ code: 'STORE_NOT_READY', details: { timeoutMs: 100 } });
  });

  it('events: a changeFeed flag without a changedSince method counts as no change feed', async () => {
    const inner = new MemoryStore();
    const caps = defineCapabilities({ transactions: true, skipLocked: true, notify: true, ttl: false, durable: false, shared: false, changeFeed: true });
    // The flag is set, but the method is not there.
    const store = Object.create(spyStore(inner).store, { capabilities: { value: caps }, changedSince: { value: undefined } }) as Store;
    expect(store.changedSince).toBeUndefined();
    const warn = vi.fn();
    const q = new Queue('ev', { store, logger: { ...silent, warn } });
    closers.push(q);
    const coded = () => warn.mock.calls.filter((c) => (c[1] as { code?: string } | undefined)?.code === 'CLUSTER_EVENTS_UNAVAILABLE');
    q.cluster.on('*', () => {});
    expect(coded()).toHaveLength(1);
    expect(q.cluster.status()).toEqual({ mode: 'off', connected: false });
    expect(q.internals.client.capabilities.changeFeed).toBe(false);
  });

  it('events: no events and no changeFeed warns once and reports mode off', async () => {
    const inner = new MemoryStore();
    const store = Object.create(spyStore(inner).store, {
      capabilities: { value: defineCapabilities({ transactions: true, skipLocked: true, notify: true, ttl: false, durable: false, shared: false }) },
    }) as Store;
    const warn = vi.fn();
    const q = new Queue('ev', { store, logger: { ...silent, warn } });
    closers.push(q);
    const coded = () => warn.mock.calls.filter((c) => (c[1] as { code?: string } | undefined)?.code === 'CLUSTER_EVENTS_UNAVAILABLE');
    expect(coded()).toHaveLength(0);
    q.cluster.on('completed', () => {});
    q.cluster.on('*', () => {});
    expect(coded()).toHaveLength(1);
    expect(q.cluster.status()).toEqual({ mode: 'off', connected: false });
    expect((await q.health()).warnings.map((w) => w.code)).toContain('CLUSTER_EVENTS_UNAVAILABLE');
  });
});
