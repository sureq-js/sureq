import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ClusterEvent } from '../../src/events/cluster-types.js';
import { Queue } from '../../src/queue/queue.js';
import type { QueueOptions } from '../../src/queue/options.js';
import type { Store } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { useFakeTime } from '../helpers/fake-time.js';
import { silent } from '../helpers/harness.js';
import { live, podView } from '../helpers/pods.js';
import { spyStore } from '../helpers/spy-store.js';
import type { SetProgressResult } from '../../src/store/contract.js';
import { ProgressChannel } from '../../src/worker/progress.js';

const closers: Queue[] = [];
afterEach(async () => {
  vi.useRealTimers();
  await Promise.all(closers.splice(0).map((q) => q.close({ timeoutMs: 100 })));
});

function queueOn(store: Store, opts: QueueOptions = {}): Queue {
  const q = new Queue('pp', { logger: silent, ...opts, store });
  closers.push(q);
  return q;
}

describe('events: progress publishing', () => {
  it('events: progress throttled and final value always delivered', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const a = queueOn(podView(store));
    const b = queueOn(podView(store));
    const seen: ClusterEvent[] = [];
    b.cluster.on('progress', (e) => void seen.push(e));
    await vi.waitFor(() => expect(b.cluster.status()).toMatchObject({ connected: true }));
    a.process(async (_job, ctx) => {
      for (let i = 1; i <= 10; i++) {
        void ctx.progress(i, 10);
        await new Promise((r) => setTimeout(r, 150));
      }
      return 1;
    }, { ...live, progressInterval: 250 });
    const { job } = await a.add(1);
    await vi.advanceTimersByTimeAsync(3000);
    expect(await store.get(a.internals.scope, job.id)).toMatchObject({ state: 'completed' });
    expect(seen.length).toBeGreaterThanOrEqual(2);
    expect(seen.length).toBeLessThanOrEqual(3);
    expect(seen.at(-1)).toMatchObject({ event: 'progress', jobId: job.id, progress: { n: 10, total: 10 } });
  });
});

describe('events: progress request from a worker', () => {
  it('events: a batch progress write publishes no progress event', async () => {
    useFakeTime();
    const store = new MemoryStore();
    const spy = spyStore(podView(store), {});
    const a = queueOn(spy.store);
    const b = queueOn(podView(store));
    const seen: ClusterEvent[] = [];
    b.cluster.on('progress', (e) => void seen.push(e));
    await vi.waitFor(() => expect(b.cluster.status()).toMatchObject({ connected: true }));
    a.processBatch(async (_batch, ctx) => {
      await ctx.batchProgress(1, 2);
      await new Promise((r) => setTimeout(r, 1500));
      await ctx.batchProgress(2, 2);
    }, { ...live, batchSize: 2, batchDelay: 0, progressInterval: 0 });
    await a.add(1);
    await vi.advanceTimersByTimeAsync(3000);
    const writes = spy.calls.filter((c) => c.op === 'setProgress').map((c) => c.args[1] as Record<string, unknown>);
    expect(writes.length).toBeGreaterThanOrEqual(2);
    // The store declares events: every batch write says so, and none publishes.
    for (const w of writes) expect(w).toMatchObject({ field: 'batchProgress', publish: false });
    expect(seen).toEqual([]);
  });

  it('events: the publish key is omitted when events.publish is off', async () => {
    useFakeTime();
    const spy = spyStore(new MemoryStore(), {});
    const q = queueOn(spy.store, { events: { publish: false } });
    q.process(async (_j, ctx) => {
      await ctx.progress(1, 2);
      return 1;
    }, live);
    await q.add(1);
    await vi.advanceTimersByTimeAsync(1000);
    const writes = spy.calls.filter((c) => c.op === 'setProgress');
    expect(writes.length).toBeGreaterThan(0);
    for (const w of writes) expect(w.args[1]).not.toHaveProperty('publish');
  });
});

describe('events: progress channel publish flags', () => {
  const ok: SetProgressResult = { ok: true, now: 1 };
  function channel(publishEveryMs: number | undefined, fail: (n: number) => boolean = () => false) {
    useFakeTime();
    const writes: Array<[string, boolean | undefined]> = [];
    const written: string[] = [];
    const ch = new ProgressChannel({
      intervalMs: 250,
      now: () => performance.now(),
      publishEveryMs,
      write: async (p, publish) => {
        writes.push([p, publish]);
        if (fail(writes.length)) throw new Error('down');
        return ok;
      },
      onWritten: (p) => void written.push(p),
      onRejected: async () => new TypeError('x'),
      onError: () => {},
    });
    return { ch, writes, written };
  }

  it('events: a last value written unpublished is sent again once with publish and announced once', async () => {
    const { ch, writes, written } = channel(1000);
    void ch.push('a');
    void ch.push('b');
    await vi.advanceTimersByTimeAsync(250);
    expect(writes).toEqual([['a', true], ['b', false]]);
    await ch.flush(Infinity);
    expect(writes).toEqual([['a', true], ['b', false], ['b', true]]);
    expect(written).toEqual(['a', 'b']);
  });

  it('events: a last value already published gets no extra write at flush', async () => {
    const { ch, writes } = channel(1000);
    void ch.push('a');
    await vi.advanceTimersByTimeAsync(0);
    await ch.flush(Infinity);
    expect(writes).toEqual([['a', true]]);
  });

  it('events: the publish key is omitted when the channel has no publish interval', async () => {
    const { ch, writes } = channel(undefined);
    void ch.push('a');
    void ch.push('b');
    await vi.advanceTimersByTimeAsync(250);
    await ch.flush(Infinity);
    expect(writes).toEqual([['a', undefined], ['b', undefined]]);
  });

  it('events: a flush with no lease left does not call a written but unannounced value dropped', async () => {
    const { ch, writes } = channel(1000);
    void ch.push('a');
    void ch.push('b');
    await vi.advanceTimersByTimeAsync(250);
    expect(writes).toEqual([['a', true], ['b', false]]);
    await ch.flush(undefined);
    // 'b' is written; only its event is lost. The channel closes as after any attempt, not with a dropped write.
    expect(writes).toHaveLength(2);
    ch.close();
    await expect(ch.push('c')).rejects.toThrow(/handler has returned/);
  });

  it('events: flush never sends an older value than a later write that failed', async () => {
    const { ch, writes } = channel(1000, (n) => n === 3);
    void ch.push('a');
    void ch.push('b');
    await vi.advanceTimersByTimeAsync(250);
    void ch.push('c');
    await vi.advanceTimersByTimeAsync(250);
    await ch.flush(Infinity);
    expect(writes).toEqual([['a', true], ['b', false], ['c', false]]);
  });
});
