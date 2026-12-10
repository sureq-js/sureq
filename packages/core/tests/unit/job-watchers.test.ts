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
import { SCOPE, added, claimJobs, newJob, openStore } from '../helpers/store.js';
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

/**
 * Watchers over a hub whose store events the test pushes by hand. Jobs `j1` and `j2` are stored and waiting, so the
 * check on registration keeps their handlers.
 */
async function driven(o: { over?: (mem: MemoryStore) => Parameters<typeof spyStore>[1] } = {}) {
  logs.length = 0;
  const handlers: StoreEventHandlers[] = [];
  const mem = await openStore();
  await mem.add(SCOPE, [newJob({ id: 'j1' }), newJob({ id: 'j2' })]);
  const { store, calls } = spyStore(mem, {
    subscribeEvents: async (_scope, h) => {
      handlers.push(h);
      return async () => {};
    },
    ...o.over?.(mem),
  });
  const client = new StoreClient(store);
  const hub = hubFor(client, SCOPE);
  const retain = vi.spyOn(hub, 'retain');
  const release = vi.spyOn(hub, 'release');
  const errors: ErrorEvent[] = [];
  const w = new JobWatchers({ hub, client, scope: SCOPE, reportError: (e) => void errors.push(e), queue: SCOPE.queue, logger });
  open.push(w);
  const status = async (gap: boolean) => {
    await vi.waitFor(() => expect(handlers).toHaveLength(1));
    handlers[0]!.onStatus({ connected: true, gap });
    await settle();
  };
  const push = async (...records: StoreEvent[]) => {
    await status(false);
    records.forEach((r) => handlers[0]!.onEvent(r));
    await settle();
  };
  const reads = () => calls.filter((c) => c.op === 'list').length;
  return { w, mem, hub, retain, release, errors, push, status, reads };
}

const tokens = new WeakMap<MemoryStore, Map<string, number>>();
/** Complete `id` in `mem` without any event reaching the watchers (claiming every waiting job, keeping their tokens). */
async function completeQuietly(mem: MemoryStore, id: string) {
  let held = tokens.get(mem);
  if (!held) tokens.set(mem, (held = new Map()));
  for (const j of await claimJobs(mem, SCOPE, { limit: 10 })) held.set(j.id, j.token);
  await mem.complete(SCOPE, { id, token: held.get(id)!, result: '1' });
}

/** Fail `id` for good in `mem` without any event reaching the watchers. */
async function failQuietly(mem: MemoryStore, id: string) {
  let held = tokens.get(mem);
  if (!held) tokens.set(mem, (held = new Map()));
  for (const j of await claimJobs(mem, SCOPE, { limit: 10 })) held.set(j.id, j.token);
  await mem.fail(SCOPE, { id, token: held.get(id)!, error: '{"v":1,"name":"Error","message":"x"}' });
}

/** A `list` override whose answers wait for `open()`; each answer reads the store when it is let through. */
function gatedList() {
  const gates: Array<() => void> = [];
  let mem!: MemoryStore;
  const over = (m: MemoryStore) => {
    mem = m;
    return {
      list: async (...a: Parameters<MemoryStore['list']>) => {
        await new Promise<void>((r) => gates.push(r));
        return mem.list(...a);
      },
    };
  };
  return { over, open: () => gates.shift()?.(), waiting: () => gates.length };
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

  it('jobevents: a handler that is not a function throws InvalidOptionError at fn', async () => {
    const { w } = await driven();
    for (const fn of [null, undefined, 'x']) {
      expect(() => w.on('j1', 'completed', fn as never, false)).toThrow(expect.objectContaining({ code: 'INVALID_OPTION', issues: [expect.objectContaining({ path: 'fn' })] }));
    }
  });

  it('jobevents: without a hub on warns once and holds nothing', () => {
    logs.length = 0;
    const w = new JobWatchers({ hub: null, client: new StoreClient(new MemoryStore()), scope: SCOPE, reportError: () => {}, queue: 'q', logger });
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
    const w = new JobWatchers({ hub, client, scope: SCOPE, reportError: () => {}, queue: SCOPE.queue, logger });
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

  it('jobevents: handlers on a job that already ended get its completion once, then are dropped and the hub released', async () => {
    const { w, mem, release, push } = await driven();
    await completeQuietly(mem, 'j1');
    const done = collect(w, 'j1', 'completed');
    const gone = collect(w, 'missing', 'active');
    await settle();
    expect(release).toHaveBeenCalledTimes(1);
    await push(rec(), claim(2, { jobId: 'missing' }));
    // The ended job delivered its completion once, from the stored record; the missing one delivered nothing.
    expect(done).toHaveLength(1);
    expect(gone).toHaveLength(0);
  });

  it('jobevents: registrations of one turn are checked with one read', async () => {
    const { w, reads } = await driven();
    collect(w, 'j1', 'active');
    collect(w, 'j1', 'completed');
    collect(w, 'j2', 'failed');
    await settle();
    expect(reads()).toBe(1);
  });

  it('jobevents: registration on a running job keeps its handlers', async () => {
    const { w, mem, release, push } = await driven();
    await claimJobs(mem, SCOPE, { limit: 10 });
    const done = collect(w, 'j1', 'completed');
    await settle();
    expect(release).not.toHaveBeenCalled();
    await push(rec({ rev: 4 }));
    expect(done).toHaveLength(1);
    expect(release).toHaveBeenCalledTimes(1);
  });

  it('jobevents: registration on a running job delivers active from the check, once', async () => {
    const { w, mem, push } = await driven();
    await claimJobs(mem, SCOPE, { limit: 10 });
    const active = collect(w, 'j1', 'active');
    await settle();
    expect(active).toMatchObject([{ jobId: 'j1', event: 'active', attempt: 1 }]);
    await push(claim(2));
    expect(active).toHaveLength(1);
  });

  it('jobevents: a job claimed before the subscription connects delivers active once it connects', async () => {
    const { w, mem, status } = await driven();
    const active = collect(w, 'j1', 'active');
    await settle();
    expect(active).toHaveLength(0);
    await claimJobs(mem, SCOPE, { limit: 10 });
    await status(false);
    expect(active).toMatchObject([{ jobId: 'j1', event: 'active', attempt: 1 }]);
  });

  it('jobevents: a resync after a missed completion delivers it from the record and drops the handlers', async () => {
    const { w, mem, release, status } = await driven();
    const done = collect(w, 'j1', 'completed');
    const other = collect(w, 'j2', 'active');
    await status(false);
    expect(release).not.toHaveBeenCalled();
    await completeQuietly(mem, 'j1');
    await status(true);
    // j1 ended in the gap: its handlers get its completion from the record and go; j2 was claimed in the gap, so it gets
    // its missed `active` and still runs, so the hub stays held.
    expect(release).not.toHaveBeenCalled();
    expect(done).toHaveLength(1);
    expect(other).toMatchObject([{ jobId: 'j2', event: 'active', attempt: 1 }]);
    await completeQuietly(mem, 'j2');
    await status(true);
    expect(release).toHaveBeenCalledTimes(1);
  });

  it('jobevents: a failed check keeps the handlers and a later resync retries', async () => {
    let failing = true;
    const { w, mem, release, status, reads } = await driven({
      over: (mem) => ({
        list: async (...a) => {
          if (failing) throw new Error('down');
          return mem.list(...a);
        },
      }),
    });
    await completeQuietly(mem, 'j1');
    collect(w, 'j1', 'completed');
    await settle();
    expect(reads()).toBe(1);
    expect(release).not.toHaveBeenCalled();
    failing = false;
    await status(true);
    expect(reads()).toBe(2);
    expect(release).toHaveBeenCalledTimes(1);
  });

  it('jobevents: without a hub handlers are never checked', async () => {
    const { store, calls } = spyStore(new MemoryStore());
    const w = new JobWatchers({ hub: null, client: new StoreClient(store), scope: SCOPE, reportError: () => {}, queue: 'q', logger });
    open.push(w);
    w.on('missing', 'active', () => {}, false);
    await settle();
    expect(calls.filter((c) => c.op === 'list' || c.op === 'get')).toHaveLength(0);
  });

  it('jobevents: a job that ended before its event arrived delivers completed once from the check, not again from the event', async () => {
    const { w, mem, release, push } = await driven();
    await completeQuietly(mem, 'j1');
    const got: JobEvent[] = [];
    w.on('j1', 'completed', (e) => void got.push(e), true);
    const act = collect(w, 'j1', 'active');
    await settle();
    expect(got).toEqual([{ jobId: 'j1', event: 'completed', at: expect.any(Number), attempt: 1 }]);
    expect(act).toHaveLength(0);
    expect(release).toHaveBeenCalledTimes(1);
    // The withheld hub event arrives late: nothing is left to run.
    await push(rec());
    expect(got).toHaveLength(1);
  });

  it('jobevents: a job that failed before its event arrived delivers failed once from the check', async () => {
    const { w, mem, push } = await driven();
    await failQuietly(mem, 'j1');
    const got = collect(w, 'j1', 'failed');
    const done = collect(w, 'j1', 'completed');
    await settle();
    expect(got).toMatchObject([{ jobId: 'j1', event: 'failed', attempt: 1 }]);
    expect(done).toHaveLength(0);
    await push(rec({ op: 'fail', to: 'failed' }));
    expect(got).toHaveLength(1);
  });

  it('jobevents: a terminal event that arrives while the check reads is delivered once, not again from the check', async () => {
    for (const [end, event] of [[completeQuietly, 'completed'], [failQuietly, 'failed']] as const) {
      const gate = gatedList();
      const { w, mem, push } = await driven({ over: gate.over });
      const got = collect(w, 'j1', event);
      await vi.waitFor(() => expect(gate.waiting()).toBe(1));
      await end(mem, 'j1');
      await push(event === 'completed' ? rec() : rec({ op: 'fail', to: 'failed' }));
      expect(got).toHaveLength(1);
      gate.open();
      await settle();
      expect(got).toHaveLength(1);
      w.close();
    }
  });

  it('jobevents: a handler registered after the check was sent is not dropped by it', async () => {
    let calls = 0;
    const gate = gatedList();
    const { w, mem, release, push } = await driven({
      over: (m) => {
        const g = gate.over(m);
        return {
          list: async (...a: Parameters<MemoryStore['list']>) => {
            // The second check fails, so only the first one can drop anything.
            if (++calls === 2) throw new Error('down');
            return g.list(...a);
          },
        };
      },
    });
    const first = collect(w, 'j1', 'completed');
    await vi.waitFor(() => expect(gate.waiting()).toBe(1));
    const late = collect(w, 'j1', 'completed');
    await completeQuietly(mem, 'j1');
    gate.open();
    await settle();
    expect(first).toHaveLength(1);
    expect(late).toHaveLength(0);
    expect(calls).toBe(2);
    expect(release).not.toHaveBeenCalled();
    await push(rec());
    expect(first).toHaveLength(1);
    expect(late).toHaveLength(1);
    expect(release).toHaveBeenCalledTimes(1);
  });
});
