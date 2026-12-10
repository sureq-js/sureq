import { describe, expect, it } from 'vitest';
import type { Scope, StoreEvent } from '../../src/store/contract.js';
import { StoreRequestError } from '../../src/errors/catalog.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { SCOPE, claimReq, fakeClock, newJob } from '../helpers/store.js';

const tick = () => new Promise<void>((r) => setImmediate(r));

/** An open store that publishes, with one subscriber collecting every record and status of `scope`. */
async function listening(opts: { publish?: boolean; podId?: string; scope?: Scope; clock?: () => number } = {}) {
  const store = new MemoryStore(opts.clock ? { clock: opts.clock } : {});
  await store.open({ publish: opts.publish ?? true, ...(opts.podId && { podId: opts.podId }) });
  const events: StoreEvent[] = [];
  const status: Array<{ connected: boolean; gap: boolean }> = [];
  const off = await store.subscribeEvents(opts.scope ?? SCOPE, { onEvent: (e) => void events.push(e), onStatus: (s) => void status.push(s) });
  return { store, events, status, off };
}

describe('memstore (events)', () => {
  it('memstore events: each write publishes its record after the write', async () => {
    const { c, clock } = fakeClock(1000);
    const { store, events } = await listening({ podId: 'pod-a', clock });
    const second: StoreEvent[] = [];
    await store.subscribeEvents(SCOPE, { onEvent: (e) => void second.push(e), onStatus: () => {} });
    expect(store.capabilities.events).toBe(true);
    await store.add(SCOPE, [newJob({ id: 'a' })]);
    await tick();
    const [job] = (await store.claim(SCOPE, claimReq({ workerId: 'w9' }))).jobs;
    c.t = 1500;
    await store.complete(SCOPE, { id: 'a', token: job!.token, result: '1' });
    await tick();
    const rec = (await store.get(SCOPE, 'a'))!;
    expect(events).toEqual([
      { queue: 'q', jobId: 'a', op: 'add', to: 'waiting', rev: 1, attempt: 0, at: 1000, podId: 'pod-a' },
      { queue: 'q', jobId: 'a', op: 'claim', from: 'waiting', to: 'active', rev: 2, attempt: 1, at: 1000, podId: 'pod-a', workerId: 'w9' },
      { queue: 'q', jobId: 'a', op: 'complete', from: 'active', to: 'completed', rev: rec.rev, attempt: 1, at: 1500, podId: 'pod-a', workerId: 'w9' },
    ]);
    expect(second).toEqual(events);
  });

  it('memstore events: nothing is published without publish true', async () => {
    const { store, events } = await listening({ publish: false });
    await store.add(SCOPE, [newJob()]);
    await store.setPaused(SCOPE, true);
    await tick();
    expect(events).toEqual([]);
    await store.open();
    await store.add(SCOPE, [newJob()]);
    await tick();
    expect(events).toEqual([]);
  });

  it('memstore events: open refuses a podId over 200 UTF-8 bytes', async () => {
    const store = new MemoryStore();
    await expect(store.open({ publish: true, podId: 'p'.repeat(201) })).rejects.toBeInstanceOf(StoreRequestError);
    // 101 two-byte characters: 202 bytes
    await expect(store.open({ publish: true, podId: '\u00e9'.repeat(101) })).rejects.toBeInstanceOf(StoreRequestError);
    await expect(store.open({ publish: true, podId: 42 as unknown as string })).rejects.toBeInstanceOf(StoreRequestError);
    await store.open({ publish: true, podId: 'p'.repeat(200) });
    const events: StoreEvent[] = [];
    await store.subscribeEvents(SCOPE, { onEvent: (e) => void events.push(e), onStatus: () => {} });
    await store.add(SCOPE, [newJob()]);
    await tick();
    expect(events.map((e) => e.podId)).toEqual(['p'.repeat(200)]);
  });

  it('memstore events: a refused or rolled-back atomic add publishes nothing', async () => {
    const { store, events } = await listening();
    await store.add(SCOPE, [newJob({ id: 'x' })]);
    await tick();
    events.length = 0;
    const out = await store.add(SCOPE, [newJob({ id: 'y' }), newJob({ id: 'x', onDuplicate: 'reject' })], { atomic: true });
    expect(out[1]).toMatchObject({ status: 'duplicate', action: 'rejected' });
    await expect(store.add(SCOPE, [{ ...newJob(), id: '' }])).rejects.toThrow();
    await tick();
    expect(events).toEqual([]);
  });

  it('memstore events: a duplicate add reports the holder with its reason', async () => {
    const { store, events } = await listening();
    await store.add(SCOPE, [newJob({ id: 'x' })]);
    await store.add(SCOPE, [newJob({ id: 'x', onDuplicate: 'replace' }), newJob({ id: 'x', onDuplicate: 'reject' })]);
    await tick();
    expect(events.map((e) => [e.op, e.jobId, e.from, e.to, e.reason])).toEqual([
      ['add', 'x', undefined, 'waiting', undefined],
      ['add', 'x', 'waiting', 'waiting', 'duplicate:replaced'],
      ['add', 'x', 'waiting', 'waiting', 'duplicate:rejected'],
    ]);
  });

  it('memstore events: a subscriber of another queue or namespace hears nothing', async () => {
    const { store, events } = await listening();
    const other: StoreEvent[] = [];
    for (const scope of [{ namespace: 'n', queue: 'other' }, { namespace: 'm', queue: 'q' }]) {
      await store.subscribeEvents(scope, { onEvent: (e) => void other.push(e), onStatus: () => {} });
    }
    await store.add(SCOPE, [newJob()]);
    await tick();
    expect(events).toHaveLength(1);
    expect(other).toEqual([]);
  });

  it('memstore events: setProgress with publish false is silent and with publish true carries progress', async () => {
    const { store, events } = await listening();
    await store.add(SCOPE, [newJob({ id: 'p' })]);
    const [job] = (await store.claim(SCOPE, claimReq())).jobs;
    await tick();
    events.length = 0;
    await store.setProgress(SCOPE, { id: 'p', token: job!.token, progress: '{"pct":1}', publish: false });
    await tick();
    expect(events).toEqual([]);
    await store.setProgress(SCOPE, { id: 'p', token: job!.token, progress: '{"pct":2}' });
    await store.setProgress(SCOPE, { id: 'p', token: job!.token + 1, progress: '{"pct":3}' });
    await tick();
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({ op: 'setProgress', jobId: 'p', from: 'active', to: 'active', progress: '{"pct":2}', workerId: 'w1' });
  });

  it('memstore events: a throwing onEvent is ignored and others still get the record', async () => {
    const { store, events } = await listening();
    await store.subscribeEvents(SCOPE, { onEvent: () => { throw new TypeError('bad'); }, onStatus: () => { throw new TypeError('bad'); } });
    await store.add(SCOPE, [newJob()]);
    await tick();
    expect(events).toHaveLength(1);
  });

  it('memstore events: subscribe reports connected and unsubscribe stops delivery', async () => {
    const { store, events, status, off } = await listening();
    await tick();
    expect(status).toEqual([{ connected: true, gap: false }]);
    await off();
    await off();
    await store.add(SCOPE, [newJob()]);
    await tick();
    expect(events).toEqual([]);
  });

  it('memstore events: a fail with retryInMs 0 reports the state it stores as to', async () => {
    const { clock } = fakeClock(1000);
    const { store, events } = await listening({ clock });
    await store.add(SCOPE, [newJob({ id: 'a' })]);
    const [job] = (await store.claim(SCOPE, claimReq())).jobs;
    await store.fail(SCOPE, { id: 'a', token: job!.token, error: '{}', retryInMs: 0 });
    // Read the record as written, before a read promotes it when due.
    const stored = store.dump().jobs.find((j) => j.id === 'a')!;
    await tick();
    expect(events.at(-1)).toMatchObject({ op: 'fail', from: 'active', to: stored.state, rev: stored.rev });
    // due at once, so stored waiting, as on Postgres: a listener reads one state on both stores
    expect(stored.state).toBe('waiting');
  });

  it('memstore events: every other write publishes its record', async () => {
    const { c, clock } = fakeClock(1000);
    const { store, events } = await listening({ clock });
    await store.add(SCOPE, [newJob({ id: 'a', maxAttempts: 1 }), newJob({ id: 'b' }), newJob({ id: 'c' }), newJob({ id: 'd', delayMs: 5000 })]);
    const jobs = (await store.claim(SCOPE, claimReq({ limit: 3, leaseMs: 100 }))).jobs;
    const tok = (id: string) => jobs.find((j) => j.id === id)!.token;
    await store.fail(SCOPE, { id: 'a', token: tok('a'), error: '{}', retryInMs: 10 });
    await store.release(SCOPE, { id: 'b', token: tok('b'), delayMs: 50, reason: 'snooze', refundAttempt: false, handlerStarted: false });
    c.t = 1200;
    await store.sweep(SCOPE, { limit: 10, maxCrashes: 3, failError: 'f', poisonError: 'p' });
    await store.update(SCOPE, { id: 'd', expectedRev: 1, patch: { priority: 3 } });
    await store.cancel(SCOPE, { id: 'd' });
    await store.remove(SCOPE, { id: 'd' });
    await store.setPaused(SCOPE, true);
    await store.setPaused(SCOPE, true);
    await store.setPaused(SCOPE, false);
    await tick();
    const rows = events.slice(7).map((e) => [e.op, e.jobId, e.from, e.to, e.reason, e.workerId]);
    expect(rows).toEqual([
      ['fail', 'a', 'active', 'failed', 'dead-letter', 'w1'],
      ['release', 'b', 'active', 'delayed', 'snooze', 'w1'],
      ['sweep', 'c', 'active', 'waiting', undefined, 'w1'],
      ['update', 'd', 'delayed', 'delayed', undefined, undefined],
      ['cancel', 'd', 'delayed', 'cancelled', undefined, undefined],
      ['remove', 'd', 'cancelled', undefined, undefined, undefined],
      ['setPaused', undefined, undefined, undefined, 'paused', undefined],
      ['setPaused', undefined, undefined, undefined, 'resumed', undefined],
    ]);
  });

  it('memstore events: redrive and fireSchedule publish one record per job', async () => {
    const { store, events } = await listening();
    await store.add(SCOPE, [newJob({ id: 'a', maxAttempts: 1 })]);
    const [job] = (await store.claim(SCOPE, claimReq())).jobs;
    await store.fail(SCOPE, { id: 'a', token: job!.token, error: '{}' });
    await store.redrive(SCOPE, { ids: ['a', 'missing'], limit: 5 });
    await tick();
    expect(events.slice(3).map((e) => [e.op, e.jobId, e.from, e.to])).toEqual([['redrive', 'a', 'failed', 'waiting']]);
    events.length = 0;
    const schedule = {
      formatVersion: 1, key: 's1', kind: 'every' as const, everyMs: 1000, anchorAt: 0, template: { name: null, data: '{}', opts: {} }, overlap: 'skip' as const,
      maxQueued: 10, paused: false, nextRunAt: 1000, lastFiredFor: null, lastJobId: null, queuedTicks: [], runCount: 0, definitionHash: 'h', definitionVersion: 0,
    };
    await store.putSchedule(SCOPE, { schedule, expectedRev: null });
    const tickJob = { id: 'sched:s1:1000', data: '', formatVersion: 1, maxAttempts: 1, runAt: 1000 };
    await store.fireSchedule(SCOPE, { key: 's1', expectedRev: 1, mode: 'tick', nextRunAt: 2000, job: tickJob });
    await tick();
    expect(events.map((e) => [e.op, e.jobId, e.from, e.to])).toEqual([['fireSchedule', 'sched:s1:1000', undefined, 'waiting']]);
  });
});
