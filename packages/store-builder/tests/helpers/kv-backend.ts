import {
  compareKeys, decodeJob, encodeJob, matchJobs,
  type BackendCapabilities, type SideAddress, type SideRecord,
  type StoreBackend, type StoreTx, type TxLock,
} from '../../src/index.js';

export interface KvTx {
  get(key: string): Promise<string | undefined>;
  set(key: string, value: string): Promise<void>;
  delete(key: string): Promise<void>;
  /** Keys starting with `prefix`, as [key, value], in any order. */
  list(prefix: string): Promise<Array<[string, string]>>;
}

export interface Kv {
  /** Run fn as one transaction; the database runs it again on a conflict. */
  transaction<T>(fn: (tx: KvTx) => Promise<T>): Promise<T>;
  /** Connect. A closed store can be opened again, so this runs again after close. */
  open(): Promise<void>;
  close(): Promise<void>;
}

export interface KvBackendOptions {
  /** What the backend promises, passed through to the store. */
  capabilities?: BackendCapabilities;
  /** The clock `now` reads; by default this process's clock. It may be async, like Redis `TIME`. */
  clock?: () => number | Promise<number>;
}

// Each part is escaped, so a `/` inside a name can never be read as a separator:
// queue `a/b` + id `c` and queue `a` + id `b/c` get different keys.
const key = (...parts: string[]): string => parts.map(encodeURIComponent).join('/');
const prefix = (...parts: string[]): string => `${key(...parts)}/`;
const recordKey = (a: SideAddress): string => key('rec', a.kind, a.namespace, a.queue ?? '', a.key);

export function kvBackend(kv: Kv, opts: KvBackendOptions = {}): StoreBackend {
  // This KV has no clock of its own, so time comes from this process (see `now` below).
  const clock = opts.clock ?? Date.now;
  // A clock that returns no number would make every time NaN, so the call fails instead.
  const read = async (): Promise<number> => {
    const raw: unknown = await clock();
    const time = typeof raw === 'number' ? Math.floor(raw) : Number.NaN;
    if (!Number.isFinite(time)) throw new Error(`clock returned ${typeof raw === 'number' ? raw : JSON.stringify(raw)}`);
    return time;
  };
  // The highest time returned on each lock key. Kept per lock, so a bad time stays on its lock.
  const lastOnLock = new Map<string, number>();
  // The highest time Store.now() returned. It stays in this process and is written to no key.
  let lastClock = -Infinity;
  const clockNow = async (): Promise<number> => {
    lastClock = Math.max(lastClock, await read());
    return lastClock;
  };

  function operations(tx: KvTx, now: () => Promise<number>): StoreTx {
    return {
      now,
      getJob: async (scope, id) => {
        const value = await tx.get(key('job', scope.namespace, scope.queue, id));
        return value === undefined ? undefined : decodeJob(value);
      },
      putJob: (scope, rec) =>
        tx.set(key('job', scope.namespace, scope.queue, rec.id), encodeJob(rec)),
      deleteJob: (scope, id) => tx.delete(key('job', scope.namespace, scope.queue, id)),
      // Every job of the queue, filtered and ordered in JavaScript; index keys would narrow this.
      scanJobs: async (scope, scan) => {
        const rows = await tx.list(prefix('job', scope.namespace, scope.queue));
        return matchJobs(rows.map(([, value]) => decodeJob(value)), scan);
      },
      nextCounter: async (scope, name) => {
        const at = key('ctr', scope.namespace, scope.queue, name);
        // `low` counts down from 0 (-1, -2, ...); `seq` and `token` count up.
        const next = Number((await tx.get(at)) ?? '0') + (name === 'low' ? -1 : 1);
        await tx.set(at, String(next));
        return next;
      },
      getRecord: async (addr) => {
        const value = await tx.get(recordKey(addr));
        return value === undefined ? undefined : (JSON.parse(value) as SideRecord);
      },
      putRecord: (addr, rec) =>
        tx.set(recordKey(addr), JSON.stringify({ sort: rec.sort, body: rec.body })),
      deleteRecord: (addr) => tx.delete(recordKey(addr)),
      scanRecords: async (scan) => {
        const start = prefix('rec', scan.kind, scan.namespace, scan.queue ?? '');
        // Escaping changes the order (`%` sorts before letters),
        // so filter and sort by the raw key here.
        const all = (await tx.list(start)).map(([k, value]) => {
          const rec = JSON.parse(value) as SideRecord;
          return { ...rec, key: decodeURIComponent(k.slice(start.length)) };
        });
        const rows = all.filter((r) => {
          const afterKey = scan.afterKey === undefined || compareKeys(r.key, scan.afterKey) > 0;
          const sortAtMost = scan.sortAtMost === undefined || r.sort <= scan.sortAtMost;
          return afterKey && sortAtMost;
        });
        const byKey = (a: { key: string }, b: { key: string }): number => compareKeys(a.key, b.key);
        rows.sort(scan.order === 'sort' ? (a, b) => a.sort - b.sort || byKey(a, b) : byKey);
        return rows.slice(0, scan.limit);
      },
    };
  }

  async function run<T>(tx: KvTx, lock: TxLock, fn: (tx: StoreTx) => Promise<T>): Promise<T> {
    // The clock lock (`Store.now`) reads and writes no key,
    // so clock reads never conflict with each other.
    if (lock.namespace === '') return fn(operations(tx, clockNow));
    // Every run reads its lock key before any other key, and a run that wrote anything writes it at the end.
    // Two runs on one lock that both write always touch that key,
    // so the KV's conflict check makes them behave as if run one at a time.
    // A run that wrote nothing leaves the key alone, so readers never make a writer run again.
    const lockKey = key('lock', lock.namespace, lock.queue ?? '');
    // Raised to the last time stored for this lock and the last this process returned on it,
    // so time never goes back on it even when pods' clocks differ.
    let time = Math.max(Number((await tx.get(lockKey)) ?? '0'), lastOnLock.get(lockKey) ?? 0);
    const now = async (): Promise<number> => {
      time = Math.max(time, await read());
      lastOnLock.set(lockKey, time);
      return time;
    };
    let wrote = false;
    const tracked: KvTx = {
      get: (k) => tx.get(k),
      list: (p) => tx.list(p),
      set: (k, v) => ((wrote = true), tx.set(k, v)),
      delete: (k) => ((wrote = true), tx.delete(k)),
    };
    const result = await fn(operations(tracked, now));
    if (wrote) await tx.set(lockKey, String(time));
    return result;
  }

  return {
    ...(opts.capabilities && { capabilities: opts.capabilities }),
    open: () => kv.open(),
    close: () => kv.close(),
    // The KV may run this more than once; each run gets a fresh StoreTx,
    // and only the committed run counts.
    transact: (lock, fn) => kv.transaction((tx) => run(tx, lock, fn)),
  };
}
