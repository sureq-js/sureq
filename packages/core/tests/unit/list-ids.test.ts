import { describe, expect, it } from 'vitest';
import { clientFor } from '../../src/store/client.js';
import { MAX_LIST_IDS, type JobRecord } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { spyStore } from '../helpers/spy-store.js';
import { SCOPE, claimReq, newJob, openStore } from '../helpers/store.js';

/** A spy over `inner` that reports `listIds` as `flag`. */
function spied(inner: MemoryStore, flag: boolean | undefined, over: Parameters<typeof spyStore>[1] = {}) {
  const spy = spyStore(inner, over);
  Object.defineProperty(spy.store, 'capabilities', { value: Object.freeze({ ...inner.capabilities, listIds: flag }) });
  return spy;
}

const record = (id: string): JobRecord => ({ id }) as JobRecord;

describe('list by ids', () => {
  it('listIds: the memory store returns the existing records of the ids in any state', async () => {
    const store = await openStore();
    expect(store.capabilities.listIds).toBe(true);
    await store.add(SCOPE, [newJob({ id: 'active' }), newJob({ id: 'done' }), newJob({ id: 'gone' }), newJob({ id: 'waiting' }), newJob({ id: 'delayed', delayMs: 60_000 })]);
    const claimed = (await store.claim(SCOPE, claimReq({ limit: 2 }))).jobs;
    const token = (id: string) => claimed.find((j) => j.id === id)!.token;
    await store.complete(SCOPE, { id: 'done', token: token('done'), result: null });
    await store.cancel(SCOPE, { id: 'gone' });
    const ids = ['waiting', 'delayed', 'active', 'done', 'gone'];
    const got = await store.list(SCOPE, { ids });
    expect(got.map((j) => j.id).sort()).toEqual([...ids].sort());
    expect(got.find((j) => j.id === 'done')!.state).toBe('completed');
    expect(got.map((j) => [j.id, j.state]).sort()).toEqual([['active', 'active'], ['delayed', 'delayed'], ['done', 'completed'], ['gone', 'cancelled'], ['waiting', 'waiting']]);
  });

  it('listIds: an unknown id is left out and a superseded record is never returned', async () => {
    const store = await openStore();
    const [first] = await store.add(SCOPE, [newJob({ id: 'x' })]);
    await store.cancel(SCOPE, { id: 'x' });
    await store.add(SCOPE, [newJob({ id: 'x' })]);
    const got = await store.list(SCOPE, { ids: ['x', 'nope'] });
    expect(got).toHaveLength(1);
    expect(got[0]!.id).toBe('x');
    expect(got[0]!.state).toBe('waiting');
    expect(got[0]!.seq).toBeGreaterThan((first as { job: JobRecord }).job.seq);
    expect(await store.list(SCOPE, { ids: ['nope'] })).toEqual([]);
  });

  it('listIds: zero ids, more than 1000, a repeated id or another field is refused', async () => {
    const store = await openStore();
    const many = Array.from({ length: MAX_LIST_IDS + 1 }, (_, i) => `j${i}`);
    const refused = [
      { ids: [] }, { ids: many }, { ids: ['a', 'a'] }, { ids: [''] }, { ids: [1] }, { ids: 'a' },
      { ids: ['a'], state: 'waiting' }, { ids: ['a'], limit: 1 }, { ids: ['a'], extra: 1 },
    ];
    for (const req of refused) await expect(store.list(SCOPE, req as never)).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    expect(await store.list(SCOPE, { ids: many.slice(0, MAX_LIST_IDS) })).toEqual([]);
  });

  it('listIds: the client splits 2500 ids into three list calls', async () => {
    const inner = await openStore();
    const { store, calls } = spied(inner, true);
    const ids = Array.from({ length: 2500 }, (_, i) => `j${i}`);
    await inner.add(SCOPE, [newJob({ id: 'j0' }), newJob({ id: 'j2499' })]);
    const got = await clientFor(store).listByIds(SCOPE, [...ids, ...ids.slice(0, 10)]);
    expect(got.map((j) => j.id).sort()).toEqual(['j0', 'j2499']);
    const lists = calls.filter((c) => c.op === 'list');
    expect(lists.map((c) => (c.args[1] as { ids: string[] }).ids.length)).toEqual([1000, 1000, 500]);
    expect(calls.some((c) => c.op === 'get')).toBe(false);
    expect(await clientFor(store).listByIds(SCOPE, [])).toEqual([]);
    expect(calls.filter((c) => c.op === 'list')).toHaveLength(3);
  });

  it('listIds: without the flag the client reads one get per id, at most 16 at a time', async () => {
    const inner = await openStore();
    await inner.add(SCOPE, [newJob({ id: 'a' }), newJob({ id: 'b' })]);
    let inflight = 0;
    let peak = 0;
    const { store, calls } = spied(inner, false, {
      get: async (scope, id) => {
        peak = Math.max(peak, ++inflight);
        await new Promise((r) => setTimeout(r, 2));
        inflight--;
        return inner.get(scope, id);
      },
    });
    const ids = ['a', 'b', ...Array.from({ length: 58 }, (_, i) => `missing${i}`), 'a'];
    const got = await clientFor(store).listByIds(SCOPE, ids);
    expect(got.map((j) => j.id).sort()).toEqual(['a', 'b']);
    expect(calls.filter((c) => c.op === 'get')).toHaveLength(60);
    expect(calls.some((c) => c.op === 'list')).toBe(false);
    expect(peak).toBe(16);
  });

  it('listIds: a store without the flag is never sent ids', async () => {
    const inner = await openStore();
    const { store, calls } = spied(inner, false, { list: () => Promise.resolve([record('x')]) });
    await clientFor(store).listByIds(SCOPE, ['a', 'b']);
    expect(calls.some((c) => c.op === 'list')).toBe(false);
    const spy = spied(inner, undefined);
    await clientFor(spy.store).listByIds(SCOPE, ['a']);
    expect(spy.calls.some((c) => c.op === 'list')).toBe(false);
  });
});
