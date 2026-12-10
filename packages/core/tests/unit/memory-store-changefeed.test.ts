import { describe, expect, it } from 'vitest';
import { StoreRequestError } from '../../src/errors/catalog.js';
import type { ChangedSinceResult } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { SCOPE, claimReq, fakeClock, newJob } from '../helpers/store.js';

const live = (r: ChangedSinceResult) => {
  if (r.expired) throw new Error('expired');
  return r;
};

async function opened(start = 1000) {
  const { c, clock } = fakeClock(start);
  const store = new MemoryStore({ clock });
  await store.open();
  return { store, c };
}

describe('memstore (changefeed)', () => {
  it('memstore changefeed: null cursor with lookback returns recent changes in order', async () => {
    const { store, c } = await opened(1000);
    expect(store.capabilities.changeFeed).toBe(true);
    await store.add(SCOPE, [newJob({ id: 'old' })]);
    c.t = 5000;
    await store.add(SCOPE, [newJob({ id: 'a' })]);
    c.t = 5100;
    await store.add(SCOPE, [newJob({ id: 'b' })]);
    const r = live(await store.changedSince(SCOPE, { cursor: null, limit: 10, lookbackMs: 1000 }));
    expect(r.changes).toEqual([
      { jobId: 'a', state: 'waiting', attempt: 0, rev: 1, updatedAt: 5000 },
      { jobId: 'b', state: 'waiting', attempt: 0, rev: 1, updatedAt: 5100 },
    ]);
    expect(r.more).toBe(false);
    expect(r.cursor).toMatch(/^m:\d+$/);
    const next = live(await store.changedSince(SCOPE, { cursor: r.cursor, limit: 10, lookbackMs: 0 }));
    expect(next.changes).toEqual([]);
  });

  it('memstore changefeed: pages with more until the last page', async () => {
    const { store } = await opened();
    await store.add(SCOPE, ['a', 'b', 'c', 'd', 'e'].map((id) => newJob({ id })));
    const seen: string[] = [];
    let cursor: string | null = null;
    const mores: boolean[] = [];
    for (;;) {
      const r = live(await store.changedSince(SCOPE, { cursor, limit: 2, lookbackMs: cursor === null ? 1_000_000 : 0 }));
      cursor = r.cursor;
      seen.push(...r.changes.map((x) => x.jobId));
      mores.push(r.more);
      if (!r.more) break;
      if (seen.length > 20) throw new Error('did not terminate');
    }
    expect(seen).toEqual(['a', 'b', 'c', 'd', 'e']);
    expect(mores[0]).toBe(true);
    expect(mores.at(-1)).toBe(false);
  });

  it('memstore changefeed: lookback repeats changes inside the window', async () => {
    const { store, c } = await opened(1000);
    await store.add(SCOPE, [newJob({ id: 'a' })]);
    const first = live(await store.changedSince(SCOPE, { cursor: null, limit: 10, lookbackMs: 100 }));
    expect(first.changes.map((x) => x.jobId)).toEqual(['a']);
    c.t = 1050;
    await store.add(SCOPE, [newJob({ id: 'b' })]);
    const again = live(await store.changedSince(SCOPE, { cursor: first.cursor, limit: 10, lookbackMs: 100 }));
    expect(again.changes.map((x) => x.jobId)).toEqual(['a', 'b']);
    c.t = 3000;
    await store.add(SCOPE, [newJob({ id: 'c' })]);
    const far = live(await store.changedSince(SCOPE, { cursor: again.cursor, limit: 10, lookbackMs: 10 }));
    expect(far.changes.map((x) => x.jobId)).toEqual(['b', 'c']);
  });

  it('memstore changefeed: unpublished writes are logged and a remove appends nothing', async () => {
    const { store } = await opened();
    await store.add(SCOPE, [newJob({ id: 'a' })]);
    const r1 = live(await store.changedSince(SCOPE, { cursor: null, limit: 10, lookbackMs: 1000 }));
    await store.remove(SCOPE, { id: 'a' });
    const r2 = live(await store.changedSince(SCOPE, { cursor: r1.cursor, limit: 10, lookbackMs: 0 }));
    expect(r2.changes).toEqual([]);
  });

  it('memstore changefeed: a progress write appends nothing, published or not', async () => {
    const { store, c } = await opened();
    await store.open({ publish: true });
    await store.add(SCOPE, [newJob({ id: 'a' })]);
    const [job] = (await store.claim(SCOPE, claimReq())).jobs;
    const r1 = live(await store.changedSince(SCOPE, { cursor: null, limit: 10, lookbackMs: 1000 }));
    c.t += 10;
    expect((await store.setProgress(SCOPE, { id: 'a', token: job!.token, progress: '1', publish: false })).ok).toBe(true);
    expect((await store.setProgress(SCOPE, { id: 'a', token: job!.token, progress: '2', publish: true })).ok).toBe(true);
    expect((await store.setProgress(SCOPE, { id: 'a', token: job!.token, progress: '3' })).ok).toBe(true);
    const r2 = live(await store.changedSince(SCOPE, { cursor: r1.cursor, limit: 10, lookbackMs: 0 }));
    expect(r2.changes).toEqual([]);
  });

  it('memstore changefeed: a cursor older than the log is expired', async () => {
    const { store } = await opened();
    await store.add(SCOPE, [newJob({ id: 'a' })]);
    const r = live(await store.changedSince(SCOPE, { cursor: null, limit: 10, lookbackMs: 1000 }));
    // one change past the cap after the one the cursor covered: a change after the cursor is lost
    const jobs = Array.from({ length: 10_001 }, (_, i) => newJob({ id: `x${i}` }));
    for (let i = 0; i < jobs.length; i += 500) await store.add(SCOPE, jobs.slice(i, i + 500));
    expect(await store.changedSince(SCOPE, { cursor: r.cursor, limit: 10, lookbackMs: 0 })).toEqual({ expired: true });
    const fresh = live(await store.changedSince(SCOPE, { cursor: null, limit: 1000, lookbackMs: 1000 }));
    expect(fresh.changes).toHaveLength(1000);
  });

  it('memstore changefeed: a cursor on the change just dropped resumes without lookback, and expires with one', async () => {
    const { store } = await opened();
    await store.add(SCOPE, [newJob({ id: 'a' })]);
    const r = live(await store.changedSince(SCOPE, { cursor: null, limit: 10, lookbackMs: 1000 }));
    const jobs = Array.from({ length: 10_000 }, (_, i) => newJob({ id: `x${i}` }));
    for (let i = 0; i < jobs.length; i += 500) await store.add(SCOPE, jobs.slice(i, i + 500));
    // every change after the cursor is still kept, so nothing was lost
    const next = live(await store.changedSince(SCOPE, { cursor: r.cursor, limit: 10, lookbackMs: 0 }));
    expect(next.changes.map((ch) => ch.jobId)).toEqual(jobs.slice(0, 10).map((j) => j.id));
    // a lookback needs the dropped change's time, which is gone
    expect(await store.changedSince(SCOPE, { cursor: r.cursor, limit: 10, lookbackMs: 1000 })).toEqual({ expired: true });
  });

  it('memstore changefeed: a malformed cursor and a limit of 0 or 1001 are refused', async () => {
    const { store } = await opened();
    const base = { limit: 10, lookbackMs: 0 };
    for (const cursor of ['', 'x', 'm:', 'm:-1', 'm:1.5', 'p:1', 'm:abc', 5 as unknown as string]) {
      await expect(store.changedSince(SCOPE, { ...base, cursor })).rejects.toBeInstanceOf(StoreRequestError);
    }
    for (const limit of [0, 1001, 1.5]) {
      await expect(store.changedSince(SCOPE, { cursor: null, limit, lookbackMs: 0 })).rejects.toBeInstanceOf(StoreRequestError);
    }
    await expect(store.changedSince(SCOPE, { cursor: null, limit: 1, lookbackMs: -1 })).rejects.toBeInstanceOf(StoreRequestError);
    await expect(store.changedSince(SCOPE, { cursor: null, limit: 1, lookbackMs: 0, extra: 1 } as never)).rejects.toBeInstanceOf(StoreRequestError);
  });
});
