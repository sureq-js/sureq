import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ErrorEvent } from '../../src/events/types.js';
import { JobCancelledError, JobFailedError, JobNotFoundError, QueueClosedError } from '../../src/errors/catalog.js';
import type { JobEvent } from '../../src/job/watchers.js';
import { Producer } from '../../src/producer.js';
import type { QueueOptions } from '../../src/queue/options.js';
import { Queue } from '../../src/queue/queue.js';
import { defineCapabilities } from '../../src/store/capabilities.js';
import type { Store } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { useFakeTime } from '../helpers/fake-time.js';
import { silent } from '../helpers/harness.js';
import { live, podView } from '../helpers/pods.js';
import { spyStore } from '../helpers/spy-store.js';

const closers: Array<{ close(o?: { timeoutMs?: number }): Promise<void> }> = [];
afterEach(async () => {
  vi.useRealTimers();
  await Promise.all(closers.splice(0).map((q) => q.close({ timeoutMs: 100 })));
});

const NAME = 'fp';

/** One pod: a Queue over its own view of the shared memory store. */
function pod(store: MemoryStore | Store, opts: QueueOptions = {}): Queue {
  const q = new Queue(NAME, { logger: silent, ...opts, store: store instanceof MemoryStore ? podView(store) : store });
  closers.push(q);
  return q;
}

/** A view of `store` without live events: the hub polls the change feed. */
function feedOnly(store: MemoryStore): Store {
  const view = podView(store);
  return Object.create(spyStore(view).store, { capabilities: { value: defineCapabilities({ ...store.capabilities, events: false }) } }) as Store;
}

/** How a promise settled so far, without awaiting it. */
function track<T>(p: Promise<T>) {
  const t: { settled: boolean; value?: T; error?: unknown } = { settled: false };
  p.then((v) => Object.assign(t, { settled: true, value: v }), (e: unknown) => Object.assign(t, { settled: true, error: e }));
  return t;
}

/** `p` once it settled, advancing fake time 10 ms at a time (at most `maxMs`); throws while still pending. */
async function settled<T>(p: Promise<T>, maxMs = 1000): Promise<T> {
  const t = track(p);
  for (let i = 0; i < maxMs / 10 && !t.settled; i++) await vi.advanceTimersByTimeAsync(10);
  if (!t.settled) throw new Error(`still pending after ${maxMs} ms`);
  return p;
}

describe('job.finished() across pods', () => {
  it('finished: resolves with result when job completes on another pod', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = pod(store);
    const b = pod(store);
    b.process((job) => ({ doubled: (job.data as number) * 2 }), live);
    const { job } = await a.add(21);
    await expect(settled(job.finished(), 500)).resolves.toEqual({ doubled: 42 });
  });

  it('finished: correct in polling mode', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = pod(feedOnly(store), { events: { pollIntervalMs: 250 } });
    const b = pod(store);
    b.process(() => 'done', live);
    const { job } = await a.add(1);
    expect(a.cluster.status().mode).toBe('polling');
    await expect(settled(job.finished(), 3000)).resolves.toBe('done');
  });

  it('finished: waiter pod restart can re-attach with getJob(id).finished()', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = pod(store);
    const { job } = await a.add(1);
    const first = track(job.finished());
    await a.close();
    await vi.advanceTimersByTimeAsync(10);
    expect(first.error).toBeInstanceOf(QueueClosedError);
    const restarted = pod(store);
    const handle = (await restarted.getJob(job.id))!;
    const p = handle.finished();
    pod(store).process(() => 'after restart', live);
    await expect(settled(p)).resolves.toBe('after restart');
  });

  it('finished: result handle survives a pod move', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = pod(store);
    const { job } = await a.add({ n: 1 });
    await a.close();
    const c = pod(store);
    const handle = (await c.getJob(job.id))!;
    expect(handle.attempt).toBe(0);
    const p = handle.finished();
    let runs = 0;
    pod(store).process(() => ({ ran: ++runs }), live);
    await expect(settled(p)).resolves.toEqual({ ran: 1 });
    expect(runs).toBe(1);
    expect((await c.getJob(job.id))!).toMatchObject({ state: 'completed', attempt: 1, seq: job.seq });
  });

  it('finished: keep 0 with the default resultGrace still resolves on another pod', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = pod(store);
    const b = pod(store, { retention: { completed: 0 } });
    b.process(() => 'kept for the grace', live);
    const { job } = await a.add(1);
    await expect(settled(job.finished())).resolves.toBe('kept for the grace');
  });

  it('finished: keep 0 with resultGrace 0 resolves on the running pod from the local event and rejects JobNotFoundError elsewhere', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = pod(store);
    const b = pod(store, { retention: { completed: 0, resultGrace: 0 } });
    const { job } = await a.add(1);
    const here = (await b.getJob(job.id))!.finished();
    const elsewhere = job.finished();
    elsewhere.catch(() => {});
    b.process(() => 'gone at once', live);
    await expect(settled(here)).resolves.toBe('gone at once');
    await expect(settled(elsewhere)).rejects.toBeInstanceOf(JobNotFoundError);
    expect(await store.get(a.internals.scope, job.id)).toBeNull();
  });

  it('finished: the running pod resolves a removed job with the result as a store read gives it', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const b = pod(store, { retention: { completed: 0, resultGrace: 0 } });
    // Its own store, so its worker never runs the jobs of b.
    const kept = pod(new MemoryStore());
    const handler = (job: { data: unknown }) => (job.data === 'none' ? undefined : { at: new Date(0), skip: undefined, n: 1 });
    const removed = await b.add('date');
    const none = await b.add('none');
    const p1 = removed.job.finished();
    const p2 = none.job.finished();
    b.process(handler, live);
    // The value the store path gives for the same handler result.
    const k = await kept.add('date');
    const stored = (await kept.getJob(k.job.id))!.finished();
    kept.process(handler, live);
    const expected = { at: '1970-01-01T00:00:00.000Z', n: 1 };
    await expect(settled(stored)).resolves.toEqual(expected);
    const v1 = await settled(p1);
    expect(v1).toEqual(expected);
    expect(Object.keys(v1 as object)).toEqual(['at', 'n']);
    await expect(settled(p2)).resolves.toBeUndefined();
  });

  it('finished: a not-found read between the delete and the local event waits for the local outcome', async () => {
    useFakeTime();
    const store = new MemoryStore();
    let deletedAt = -1;
    const listsAfterDelete: unknown[][] = [];
    let listAnswered = () => {};
    const view = podView(store);
    const { store: spied } = spyStore(view, {
      list: async (scope, req) => {
        const res = await view.list(scope, req);
        if (deletedAt >= 0) {
          listsAfterDelete.push(res);
          listAnswered();
        }
        return res;
      },
      complete: async (scope, req) => {
        const res = await view.complete(scope, req);
        deletedAt = Date.now();
        // Hold the answer until this pod's waiter has read the deleted job, so the read lands before the local event.
        const read = new Promise<void>((r) => (listAnswered = r));
        await Promise.race([read, new Promise((r) => setTimeout(r, 2000))]);
        await new Promise((r) => setTimeout(r, 50));
        return res;
      },
    });
    const q = pod(spied, { retention: { completed: 0, resultGrace: 0 } });
    const { job } = await q.add(1);
    const p = job.finished();
    q.process(() => 'local outcome', live);
    await expect(settled(p, 3000)).resolves.toBe('local outcome');
    // The read went out and answered "no record" before the worker announced the outcome.
    expect(listsAfterDelete.length).toBeGreaterThan(0);
    expect(listsAfterDelete[0]).toEqual([]);
  });

  it('finished: a job this object cancels and the store deletes rejects JobCancelledError here, JobNotFoundError elsewhere', async () => {
    useFakeTime();
    const store = new MemoryStore();
    let cancelled = false;
    let readAfter = 0;
    const view = podView(store);
    const { store: spied } = spyStore(view, {
      list: async (scope, req) => {
        const res = await view.list(scope, req);
        if (cancelled) readAfter++;
        return res;
      },
      cancel: async (scope, req) => {
        const res = await view.cancel(scope, req);
        cancelled = true;
        // Answer only after this pod's waiter read the deleted job.
        await new Promise((r) => setTimeout(r, 500));
        return res;
      },
    });
    const q = pod(spied, { retention: { cancelled: 0, resultGrace: 0 } });
    const other = pod(store);
    const { job } = await q.add(1, { delay: 60_000 });
    const here = job.finished();
    here.catch(() => {});
    const elsewhere = (await other.getJob(job.id))!.finished();
    elsewhere.catch(() => {});
    const cancelling = q.cancel(job.id);
    await expect(settled(here)).rejects.toBeInstanceOf(JobCancelledError);
    expect(readAfter).toBeGreaterThan(0);
    await expect(settled(elsewhere)).rejects.toBeInstanceOf(JobNotFoundError);
    await expect(cancelling).resolves.toMatchObject({ cancelled: true });
  });

  it('finished: a producer adds and waits while a queue on another pod runs the job', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const producer = new Producer(NAME, { logger: silent, store: podView(store) });
    closers.push(producer);
    pod(store).process((job) => `ran ${String(job.data)}`, live);
    const { job } = await producer.add('x');
    await expect(settled(job.finished())).resolves.toBe('ran x');
    // A handle read later through the producer waits the same way.
    const second = await producer.add('y');
    await expect(settled((await producer.getJob(second.job.id))!.finished())).resolves.toBe('ran y');
  });

  it('finished: a failed job rejects JobFailedError on another pod', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = pod(store);
    pod(store).process(() => {
      throw new Error('broken');
    }, live);
    const { job } = await a.add(1, { maxAttempts: 1 });
    const e = await settled(job.finished()).catch((err: unknown) => err);
    expect(e).toBeInstanceOf(JobFailedError);
    expect((e as JobFailedError).error).toMatchObject({ message: 'broken' });
  });

  it('finished: subscribe false still settles by the safety poll', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const subscribes = vi.spyOn(store, 'subscribeEvents');
    const a = pod(store, { events: { subscribe: false }, random: () => 0.5 });
    pod(store).process(async () => {
      await new Promise((r) => setTimeout(r, 400));
      return 'polled';
    }, live);
    const { job } = await a.add(1);
    const p = track(job.finished());
    // Done at 400 ms; no event reaches this queue object, so the 1 s poll settles it.
    await vi.advanceTimersByTimeAsync(900);
    expect((await store.get(a.internals.scope, job.id))?.state).toBe('completed');
    expect(p.settled).toBe(false);
    await vi.advanceTimersByTimeAsync(200);
    expect(p).toMatchObject({ settled: true, value: 'polled' });
    expect(subscribes).not.toHaveBeenCalled();
  });

  it('finished: a failed read is reported as a store error and the waiter keeps waiting', async () => {
    useFakeTime();
    const store = new MemoryStore();
    let failing = true;
    const view = podView(store);
    const { store: spied } = spyStore(view, {
      list: async (scope, req) => {
        if (failing) throw new Error('list down');
        return view.list(scope, req);
      },
    });
    const a = pod(spied);
    const errors: ErrorEvent[] = [];
    a.on('error', (e) => void errors.push(e));
    const { job } = await a.add(1);
    const p = track(job.finished());
    await vi.advanceTimersByTimeAsync(100);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ source: 'store', context: { operation: 'list' } });
    expect(p.settled).toBe(false);
    failing = false;
    pod(store).process(() => 'recovered', live);
    await vi.advanceTimersByTimeAsync(2000);
    expect(p).toMatchObject({ settled: true, value: 'recovered' });
  });

  it('finished: this object\'s own remove(id) re-reads at once and rejects JobNotFoundError', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const q = pod(store);
    const { job } = await q.add(1);
    const p = track(job.finished());
    await vi.advanceTimersByTimeAsync(50);
    expect(p.settled).toBe(false);
    expect(await q.remove(job.id)).toBe(true);
    // Well before the next poll (10 s with live events).
    await vi.advanceTimersByTimeAsync(50);
    expect(p.error).toBeInstanceOf(JobNotFoundError);
  });

  it('jobevents: job.on receives progress, active, completed, failed from another pod', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = pod(store, { events: { progressThrottleMs: 0 } });
    const b = pod(store);
    const ok = (await b.add('ok')).job;
    const bad = (await b.add('bad', { maxAttempts: 1 })).job;
    const seen: JobEvent[] = [];
    const record = (e: JobEvent) => void seen.push(e);
    const onceSeen: JobEvent[] = [];
    for (const ev of ['active', 'progress', 'completed', 'failed'] as const) {
      ok.on(ev, record);
      bad.on(ev, record);
    }
    ok.once('progress', (e) => void onceSeen.push(e));
    const removed = (e: JobEvent) => void seen.push({ ...e, event: 'removed' as never });
    ok.on('active', removed);
    ok.off('active', removed);
    a.process(async (job, ctx) => {
      if (job.data === 'bad') throw new Error('bad job');
      await ctx.progress(1, 2);
      await new Promise((r) => setTimeout(r, 100));
      await ctx.progress(2, 2);
      return 1;
    }, { ...live, concurrency: 1, progressInterval: 0 });
    await vi.advanceTimersByTimeAsync(2000);
    const of = (id: string) => seen.filter((e) => e.jobId === id).map((e) => e.event);
    expect(of(ok.id)).toEqual(['active', 'progress', 'progress', 'completed']);
    expect(of(bad.id)).toEqual(['active', 'failed']);
    expect(seen.find((e) => e.event === 'progress')).toMatchObject({ jobId: ok.id, attempt: 1, progress: { n: 1, total: 2 } });
    expect(onceSeen).toHaveLength(1);
  });

  it('finished: finished() and on() on a closed queue reject QueueClosedError', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const q = pod(store);
    const producer = new Producer(NAME, { logger: silent, store: podView(store) });
    closers.push(producer);
    const { job } = await q.add(1);
    const pjob = (await producer.getJob(job.id))!;
    const pending = track(job.finished());
    const ppending = track(pjob.finished());
    const fn = vi.fn();
    job.on('completed', fn);
    const closing = q.close();
    const pclosing = producer.close();
    // Pending waits are rejected when close begins.
    await vi.advanceTimersByTimeAsync(0);
    expect(pending.error).toBeInstanceOf(QueueClosedError);
    expect(ppending.error).toBeInstanceOf(QueueClosedError);
    await expect(job.finished()).rejects.toBeInstanceOf(QueueClosedError);
    expect(() => job.on('completed', fn)).toThrow(QueueClosedError);
    expect(() => job.once('active', fn)).toThrow(QueueClosedError);
    await expect(pjob.finished()).rejects.toBeInstanceOf(QueueClosedError);
    expect(() => pjob.on('completed', fn)).toThrow(QueueClosedError);
    await closing;
    await pclosing;
    expect(fn).not.toHaveBeenCalled();
  });
});

describe('producer and the hub poll interval', () => {
  /** One store view without live events, shared by both objects (one client, one hub), counting change-feed reads. */
  function feedView() {
    const { store, calls } = spyStore(podView(new MemoryStore()));
    const view = Object.create(store, { capabilities: { value: defineCapabilities({ ...store.capabilities, events: false }) } }) as Store;
    return { view, feeds: () => calls.filter((c) => c.op === 'changedSince').length };
  }

  it('finished: a producer without pollIntervalMs leaves the hub interval to a later queue', async () => {
    useFakeTime();
    const { view, feeds } = feedView();
    const producer = new Producer(NAME, { logger: silent, store: view });
    closers.push(producer);
    const q = pod(view, { events: { pollIntervalMs: 500 } });
    q.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(100);
    const before = feeds();
    await vi.advanceTimersByTimeAsync(2000);
    // Every 500 ms, not the 2 s default the producer would have set.
    expect(feeds() - before).toBeGreaterThanOrEqual(3);
  });

  it('finished: a producer that passes pollIntervalMs sets the hub interval when it is first', async () => {
    useFakeTime();
    const { view, feeds } = feedView();
    const producer = new Producer(NAME, { logger: silent, store: view, events: { pollIntervalMs: 500 } });
    closers.push(producer);
    const q = pod(view);
    q.cluster.on('*', () => {});
    await vi.advanceTimersByTimeAsync(100);
    const before = feeds();
    await vi.advanceTimersByTimeAsync(2000);
    expect(feeds() - before).toBeGreaterThanOrEqual(3);
  });
});
