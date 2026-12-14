import { StoreUnavailableError, type NewJob, type Scope, type Store } from '@sureq/core';
import { describe, expect, it } from 'vitest';
import { createStore, type SideAddress, type StoreTx } from '../../src/index.js';
import { kvBackend } from '../helpers/kv-backend.js';
import { MemoryKv } from '../helpers/memory-kv.js';

const job = (id: string): NewJob => ({ id, data: '1', formatVersion: 1, maxAttempts: 1 });
const clock = (): number => 1_000_000;
// A run that writes, so its time is stored in the lock key: a run that writes nothing stores none.
const nowAndWrite = async (tx: StoreTx): Promise<number> => (await tx.nextCounter({ namespace: 'n', queue: 'x' }, 'seq'), tx.now());

async function opened(kv: MemoryKv): Promise<Store> {
  const store = createStore(kvBackend(kv, { clock }));
  await store.open();
  return store;
}

describe('kvBackend', () => {
  it('kv: names with slash, percent and non-ASCII round-trip and never collide', async () => {
    const store = await opened(new MemoryKv());
    const slashed: Scope = { namespace: 'n', queue: 'q/1' };
    const plain: Scope = { namespace: 'n', queue: 'q' };
    const ids = ['a/b', 'a%2Fb', 'é🙂'];
    await store.add(slashed, ids.map(job));
    await store.add(plain, [job('1/a/b')]);
    for (const id of ids) expect((await store.get(slashed, id))?.id).toBe(id);
    expect((await store.get(plain, '1/a/b'))?.id).toBe('1/a/b');
    expect(await store.get(plain, 'a/b')).toBeNull();
    const listed = await store.list(plain, { state: 'waiting', offset: 0, limit: 10, order: 'asc' });
    expect(listed.map((r) => r.id)).toEqual(['1/a/b']);
  });

  it('kv: scanRecords orders and pages by the raw key, not the escaped key', async () => {
    const backend = kvBackend(new MemoryKv(), { clock });
    await backend.open();
    const keys = ['b', 'a/', 'a%', 'Z', 'é'];
    const lock = { namespace: 'n', queue: 'q' };
    const at = (key: string): SideAddress => ({ kind: 'flag', namespace: 'n', queue: 'q', key });
    await backend.transact(lock, async (tx) => {
      for (const key of keys) await tx.putRecord(at(key), { sort: 0, body: key });
    });
    const scan = { kind: 'flag', namespace: 'n', queue: 'q' } as const;
    const sorted = [...keys].sort();
    const all = await backend.transact(lock, (tx) => tx.scanRecords(scan));
    expect(all.map((r) => r.key)).toEqual(sorted);
    const after = await backend.transact(lock, (tx) => tx.scanRecords({ ...scan, afterKey: 'a/' }));
    expect(after.map((r) => r.key)).toEqual(sorted.filter((k) => k > 'a/'));
  });

  it('kv: two stores over one MemoryKv racing claims on one queue never claim a job twice, and conflicts were retried', async () => {
    const kv = new MemoryKv();
    const [one, two] = [await opened(kv), await opened(kv)];
    const s: Scope = { namespace: 'n', queue: 'q' };
    await one.add(s, Array.from({ length: 50 }, (_, i) => job(`j${i}`)));
    const claims = [one, two].flatMap((store, n) =>
      Array.from({ length: 10 }, (_, i) => store.claim(s, { workerId: `w${n}`, claimId: `c${n}-${i}`, limit: 5, leaseMs: 60_000 })),
    );
    const ids = (await Promise.all(claims)).flatMap((r) => r.jobs.map((j) => j.id));
    expect(ids.length).toBeGreaterThan(0);
    expect(new Set(ids).size).toBe(ids.length);
    expect(kv.stats.retries).toBeGreaterThan(0);
  });

  it('kv: a transaction that keeps conflicting fails with StoreUnavailableError', async () => {
    const store = await opened(new MemoryKv({ forcedConflicts: Infinity }));
    const err = await store.add({ namespace: 'n', queue: 'q' }, [job('a')]).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreUnavailableError);
  });

  it('kv: an error thrown by fn is rethrown unchanged and fn runs once', async () => {
    const kv = new MemoryKv({ forcedConflicts: 1 });
    const boom = new Error('boom');
    let runs = 0;
    const err = await kv
      .transaction(async (tx) => {
        runs++;
        await tx.set('k', 'v');
        throw boom;
      })
      .catch((e: unknown) => e);
    expect(err).toBe(boom);
    expect(runs).toBe(1);
    expect(await kv.transaction((tx) => tx.get('k'))).toBeUndefined();
  });

  it('kv: now never goes back on a lock when the process clock steps back', async () => {
    const times = [1000, 500];
    const step = (): number => times.shift() ?? 500;
    // Two backends over one KV, like two pods: the second has never returned 1000 itself, so only the lock key holds it.
    const kv = new MemoryKv();
    const [first, second] = [kvBackend(kv, { clock: step }), kvBackend(kv, { clock: step })];
    const lock = { namespace: 'n', queue: 'q' };
    expect(await first.transact(lock, nowAndWrite)).toBe(1000);
    expect(await second.transact(lock, nowAndWrite)).toBe(1000);
  });

  it('kv: a far-ahead time on one lock does not raise now on another lock or Store.now', async () => {
    // Two pods over one KV: the bad pod's clock is far ahead and leaves that time in lock a's key.
    const kv = new MemoryKv();
    const [bad, good] = [kvBackend(kv, { clock: () => 9_000_000 }), kvBackend(kv, { clock: () => 1000 })];
    const [a, b] = [{ namespace: 'n', queue: 'a' }, { namespace: 'n', queue: 'b' }];
    expect(await bad.transact(a, nowAndWrite)).toBe(9_000_000);
    // The good pod reads that time on lock a, and keeps its own time on lock b.
    expect(await good.transact(a, nowAndWrite)).toBe(9_000_000);
    expect(await good.transact(b, nowAndWrite)).toBe(1000);
    expect(await good.transact({ namespace: '', queue: null }, (tx) => tx.now())).toBe(1000);
    expect(await kv.transaction((tx) => tx.get('lock/n/b'))).toBe('1000');
  });

  it('kv: a call that changes nothing writes no lock key, so readers never make a writer run again', async () => {
    const kv = new MemoryKv();
    const store = await opened(kv);
    const s: Scope = { namespace: 'n', queue: 'q' };
    await store.get(s, 'a');
    await store.counts(s);
    expect(await kv.transaction((tx) => tx.list('lock/'))).toEqual([]);
    await store.add(s, [job('a')]);
    expect(await kv.transaction((tx) => tx.get('lock/n/q'))).toBe('1000000');
  });

  it('kv: the clock may return a promise, as a database clock such as Redis TIME does', async () => {
    const backend = kvBackend(new MemoryKv(), { clock: async () => 2000 });
    expect(await backend.transact({ namespace: 'n', queue: 'q' }, (tx) => tx.now())).toBe(2000);
    expect(await backend.transact({ namespace: '', queue: null }, (tx) => tx.now())).toBe(2000);
  });

  it('kv: a clock that returns no number fails the call instead of returning NaN', async () => {
    const backend = kvBackend(new MemoryKv(), { clock: () => Number.NaN });
    await expect(backend.transact({ namespace: 'n', queue: 'q' }, (tx) => tx.now())).rejects.toThrow('clock returned NaN');
    await expect(backend.transact({ namespace: '', queue: null }, (tx) => tx.now())).rejects.toThrow('clock returned NaN');
  });

  it('kv: a clock that returns null or a string fails the call instead of reading it as a number', async () => {
    for (const bad of [null, '1234567']) {
      const backend = kvBackend(new MemoryKv(), { clock: () => bad as unknown as number });
      await expect(backend.transact({ namespace: 'n', queue: 'q' }, (tx) => tx.now())).rejects.toThrow(`clock returned ${JSON.stringify(bad)}`);
    }
  });

  it('kv: Store.now takes no lock key and writes nothing', async () => {
    const kv = new MemoryKv();
    const store = await opened(kv);
    await store.now();
    expect(await kv.transaction((tx) => tx.list('lock/'))).toEqual([]);
  });
});
