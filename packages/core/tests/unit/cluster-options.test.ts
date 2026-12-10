import { afterEach, describe, expect, it, vi } from 'vitest';
import { InvalidOptionError } from '../../src/errors/catalog.js';
import { Producer } from '../../src/producer.js';
import { Queue } from '../../src/queue/queue.js';
import { resolveQueueOptions } from '../../src/queue/options.js';
import { clientFor } from '../../src/store/client.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { defineCapabilities } from '../../src/store/capabilities.js';
import { silent } from '../helpers/harness.js';
import { spyStore } from '../helpers/spy-store.js';

const closers: Array<{ close: () => Promise<void> }> = [];
afterEach(async () => {
  await Promise.all(closers.splice(0).map((q) => q.close()));
});

describe('events options', () => {
  it('events options: defaults and bounds', () => {
    expect(resolveQueueOptions('q', {}).events).toEqual({ publish: true, subscribe: 'auto', pollIntervalMs: 2000, progressThrottleMs: 1000, finishedPollMs: null });
    expect(resolveQueueOptions('q', { events: { pollIntervalMs: 250, subscribe: false, publish: false, progressThrottleMs: '2s' } }).events).toEqual({
      publish: false, subscribe: false, pollIntervalMs: 250, progressThrottleMs: 2000, finishedPollMs: null,
    });
    expect(() => resolveQueueOptions('q', { events: { pollIntervalMs: 249 } })).toThrow(InvalidOptionError);
    expect(() => resolveQueueOptions('q', { events: { subscribe: 'yes' } })).toThrow(InvalidOptionError);
    expect(() => new Producer('p', { store: new MemoryStore(), events: { subscribe: true } } as never)).toThrow(InvalidOptionError);
  });

  it('events options: a second queue on one store with another publish value throws', () => {
    const store = new MemoryStore();
    const a = new Queue('a', { store, logger: silent, events: { publish: false } });
    closers.push(a);
    expect(() => new Queue('b', { store, logger: silent, events: { publish: true } })).toThrow(InvalidOptionError);
    try {
      new Producer('c', { store, logger: silent, events: { publish: true } });
      expect.unreachable();
    } catch (e) {
      const issue = (e as InvalidOptionError).issues[0]!;
      expect(issue.path).toBe('events.publish');
      expect(issue.message).toContain('false');
      expect(issue.message).toContain('true');
    }
    const same = new Queue('d', { store, logger: silent, events: { publish: false } });
    closers.push(same);
  });

  it('events options: open passes publish and the pod id', async () => {
    const opens: unknown[] = [];
    const inner = new MemoryStore();
    const { store } = spyStore(inner, { open: async (o) => (opens.push(o), inner.open(o)) });
    const q = new Queue('q', { store, logger: silent, events: { publish: false } });
    closers.push(q);
    await q.ready();
    expect(opens).toHaveLength(1);
    const opt = opens[0] as { publish: boolean; podId: string };
    expect(opt.publish).toBe(false);
    expect(opt.podId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}$/);
    expect(clientFor(store).podId).toBe(opt.podId);
  });

  it('events options: progress requests carry publish only to a store that declares events', async () => {
    const run = async (events: boolean) => {
      const inner = new MemoryStore();
      const reqs: Array<Record<string, unknown>> = [];
      const { store } = spyStore(inner, { setProgress: async (s, r) => (reqs.push(r as never), inner.setProgress!(s, r)) });
      const declared = Object.create(store, {
        capabilities: { value: defineCapabilities({ transactions: true, skipLocked: true, notify: true, events, ttl: false, durable: false, shared: false }) },
      }) as typeof store;
      const q = new Queue<number>('q', { store: declared, logger: silent });
      closers.push(q);
      await q.add(1);
      let done = false;
      q.process(async (_job, ctx) => {
        await ctx.progress(5);
        done = true;
      });
      await vi.waitFor(() => expect(done).toBe(true));
      await vi.waitFor(() => expect(reqs.length).toBeGreaterThan(0));
      return reqs;
    };
    const without = await run(false);
    expect(without.every((r) => !('publish' in r))).toBe(true);
    const withEvents = await run(true);
    expect(withEvents.every((r) => r['publish'] === true)).toBe(true);
  });

  it('events options: a store reused after its queues closed is reopened with the new publish setting', async () => {
    const inner = new MemoryStore();
    const opens: Array<{ publish?: boolean }> = [];
    const { store } = spyStore(inner, { open: async (o) => (opens.push(o ?? {}), inner.open(o)) });
    const a = new Queue('a', { store, logger: silent, events: { publish: true } });
    await a.ready();
    await a.close();
    const b = new Queue('b', { store, logger: silent, events: { publish: false } });
    closers.push(b);
    await b.ready();
    expect(opens.map((o) => o.publish)).toEqual([true, false]);
  });
});
