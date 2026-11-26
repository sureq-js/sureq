import { afterEach, describe, expect, it, vi } from 'vitest';
import { ListenerError } from '../../src/errors/catalog.js';
import { hubFor } from '../../src/events/cluster-hub.js';
import type { ErrorEvent } from '../../src/events/types.js';
import { JobWatchers, type JobEvent } from '../../src/job/watchers.js';
import { encodeProgress } from '../../src/worker/progress.js';
import { StoreClient } from '../../src/store/client.js';
import { defineCapabilities } from '../../src/store/capabilities.js';
import type { Store, StoreEvent, StoreEventHandlers } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { useFakeTime } from '../helpers/fake-time.js';
import { SCOPE, added, claimJobs, newJob } from '../helpers/store.js';
import { spyStore } from '../helpers/spy-store.js';

const open: JobWatchers[] = [];
afterEach(() => {
  for (const w of open.splice(0)) w.close();
  vi.useRealTimers();
});

const tick = () => new Promise<void>((r) => setImmediate(r));
const settle = async (n = 5) => {
  for (let i = 0; i < n; i++) await tick();
};

const rec = (o: Partial<StoreEvent> = {}): StoreEvent => ({
  queue: SCOPE.queue, jobId: 'j1', op: 'complete', from: 'active', to: 'completed', rev: 3, attempt: 1, at: 1000, podId: 'pod-x', ...o,
});

const logs: Array<{ msg: string; ctx: unknown }> = [];
const logger = { debug() {}, info() {}, error() {}, warn: (msg: string, ctx?: unknown) => void logs.push({ msg, ctx }) };

/** Watchers over a hub whose store events the test pushes by hand. */
async function driven() {
  logs.length = 0;
  const handlers: StoreEventHandlers[] = [];
  const { store } = spyStore(new MemoryStore(), {
    subscribeEvents: async (_scope, h) => {
      handlers.push(h);
      return async () => {};
    },
  });
  const client = new StoreClient(store);
  const hub = hubFor(client, SCOPE);
  const retain = vi.spyOn(hub, 'retain');
  const release = vi.spyOn(hub, 'release');
  const errors: ErrorEvent[] = [];
  const w = new JobWatchers({ hub, reportError: (e) => void errors.push(e), queue: SCOPE.queue, logger });
  open.push(w);
  const push = async (...records: StoreEvent[]) => {
    await vi.waitFor(() => expect(handlers).toHaveLength(1));
    handlers[0]!.onStatus({ connected: true, gap: false });
    records.forEach((r) => handlers[0]!.onEvent(r));
    await settle();
  };
  return { w, hub, retain, release, errors, push };
}

const collect = (w: JobWatchers, id: string, event: Parameters<JobWatchers['on']>[1]) => {
  const got: JobEvent[] = [];
  w.on(id, event, (e) => void got.push(e), false);
  return got;
};

const progress = (rev: number, value: number, o: Partial<StoreEvent> = {}) =>
  rec({ op: 'setProgress', from: 'active', to: 'active', rev, progress: encodeProgress([value, 100], { maxBytes: 1000, queue: SCOPE.queue }), ...o });
const claim = (rev: number, o: Partial<StoreEvent> = {}) => rec({ op: 'claim', from: 'waiting', to: 'active', rev, ...o });

describe('job watchers', () => {
  it('jobevents: job.on receives progress, active, completed, failed', async () => {
    const { w, push } = await driven();
    const active = collect(w, 'j1', 'active');
    const prog = collect(w, 'j1', 'progress');
    const done = collect(w, 'j1', 'completed');
    const bad = collect(w, 'j2', 'failed');
    await push(claim(2), progress(3, 40), rec({ rev: 4 }), claim(2, { jobId: 'j2' }), rec({ jobId: 'j2', op: 'fail', to: 'failed', rev: 4, attempt: 2 }));
    expect(active).toEqual([{ jobId: 'j1', event: 'active', at: 1000, attempt: 1 }]);
    expect(prog).toMatchObject([{ jobId: 'j1', event: 'progress', progress: { kind: 'counter', n: 40, total: 100 } }]);
    expect(done).toEqual([{ jobId: 'j1', event: 'completed', at: 1000, attempt: 1 }]);
    expect(bad).toMatchObject([{ jobId: 'j2', event: 'failed', attempt: 2 }]);
  });

  it('jobevents: handler is removed after terminal event', async () => {
    for (const terminal of [rec({ rev: 4 }), rec({ op: 'fail', to: 'failed', rev: 4 }), rec({ op: 'cancel', from: 'active', to: 'cancelled', rev: 4 })]) {
      const { w, release, push } = await driven();
      const act = collect(w, 'j1', 'active');
      const prog = collect(w, 'j1', 'progress');
      await push(claim(2), terminal, progress(5, 1), claim(6));
      expect(act).toHaveLength(1);
      expect(prog).toHaveLength(0);
      expect(release).toHaveBeenCalledTimes(1);
      w.close();
    }
  });

  it('jobevents: throwing handler does not affect others', async () => {
    const { w, errors, push } = await driven();
    const after = collect(w, 'j1', 'completed');
    w.on('j1', 'completed', () => {
      throw new Error('sync');
    }, false);
    w.on('j1', 'completed', () => Promise.reject(new Error('async')), false);
    await push(rec());
    expect(after).toHaveLength(1);
    expect(errors).toHaveLength(2);
    for (const e of errors) {
      expect(e).toMatchObject({ source: 'listener', context: { queue: SCOPE.queue, event: 'job.completed', jobId: 'j1' } });
      expect(e.error).toBeInstanceOf(ListenerError);
    }
  });

  it('jobevents: once runs one time', async () => {
    const { w, push } = await driven();
    const got: JobEvent[] = [];
    w.on('j1', 'progress', (e) => void got.push(e), true);
    await push(progress(3, 1), progress(4, 2));
    expect(got).toHaveLength(1);
  });

  it('jobevents: off removes one registration', async () => {
    const { w, push } = await driven();
    const a: JobEvent[] = [];
    const fn = (e: JobEvent) => void a.push(e);
    w.on('j1', 'progress', fn, false);
    w.on('j1', 'progress', fn, false);
    w.off('j1', 'progress', fn);
    await push(progress(3, 1));
    expect(a).toHaveLength(1);
  });

  it('jobevents: the hub is released when the last handler goes', async () => {
    const { w, retain, release } = await driven();
    const off1 = w.on('j1', 'active', () => {}, false);
    const off2 = w.on('j2', 'progress', () => {}, false);
    expect(retain).toHaveBeenCalledTimes(1);
    off1();
    expect(release).not.toHaveBeenCalled();
    off2();
    off2();
    expect(release).toHaveBeenCalledTimes(1);
    w.on('j1', 'active', () => {}, false);
    expect(retain).toHaveBeenCalledTimes(2);
    w.close();
    expect(release).toHaveBeenCalledTimes(2);
  });

  it('jobevents: an unknown event name throws InvalidOptionError at event', async () => {
    const { w } = await driven();
    expect(() => w.on('j1', 'nope' as never, () => {}, false)).toThrow(expect.objectContaining({ code: 'INVALID_OPTION', issues: [expect.objectContaining({ path: 'event' })] }));
  });

  it('jobevents: without a hub on warns once and holds nothing', () => {
    logs.length = 0;
    const w = new JobWatchers({ hub: null, reportError: () => {}, queue: 'q', logger });
    w.on('j1', 'active', () => {}, false);
    w.on('j2', 'active', () => {}, false);
    expect(logs).toHaveLength(1);
    expect(logs[0]!.ctx).toMatchObject({ code: 'CLUSTER_EVENTS_UNAVAILABLE' });
  });

  it('jobevents: polling mode delivers active, completed and failed but no progress', async () => {
    useFakeTime();
    const mem = new MemoryStore();
    const feedOnly = Object.create(spyStore(mem).store, { capabilities: { value: defineCapabilities({ ...mem.capabilities, events: false }) } }) as Store;
    const client = new StoreClient(feedOnly);
    await client.checkFormat(SCOPE.namespace);
    const hub = hubFor(client, SCOPE);
    hub.configure(250);
    const w = new JobWatchers({ hub, reportError: () => {}, queue: SCOPE.queue, logger });
    open.push(w);
    const ok = added(await mem.add(SCOPE, [newJob({ id: 'ok', maxAttempts: 1 })]))[0]!;
    const bad = added(await mem.add(SCOPE, [newJob({ id: 'bad', maxAttempts: 1 })]))[0]!;
    const got: string[] = [];
    for (const [id, name] of [['ok', 'active'], ['ok', 'progress'], ['ok', 'completed'], ['bad', 'failed']] as const) {
      w.on(id, name, (e) => void got.push(`${e.jobId}:${e.event}`), false);
    }
    const turns = async (n = 8) => {
      for (let i = 0; i < n; i++) await vi.advanceTimersByTimeAsync(260);
    };
    await turns();
    const claimed = await claimJobs(mem, SCOPE, { limit: 10 });
    await turns();
    await mem.complete(SCOPE, { id: 'ok', token: claimed.find((j) => j.id === 'ok')!.token, result: '1' });
    await mem.fail(SCOPE, { id: 'bad', token: claimed.find((j) => j.id === 'bad')!.token, error: '{"v":1,"name":"Error","message":"x"}' });
    await turns();
    expect(ok.seq).not.toBe(bad.seq);
    expect(got).toContain('ok:active');
    expect(got).toContain('ok:completed');
    expect(got).toContain('bad:failed');
    expect(got.some((g) => g.endsWith(':progress'))).toBe(false);
  });
});
