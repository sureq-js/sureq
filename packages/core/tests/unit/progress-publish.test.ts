import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ClusterEvent } from '../../src/events/cluster-types.js';
import { Queue } from '../../src/queue/queue.js';
import type { QueueOptions } from '../../src/queue/options.js';
import type { Store } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { useFakeTime } from '../helpers/fake-time.js';
import { silent } from '../helpers/harness.js';
import { live, podView } from '../helpers/pods.js';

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
