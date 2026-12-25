import type { JobRecord, Scope } from '@sureq/core';
import { compareKeys, matchJobs, type BackendCapabilities, type JobScan, type RetentionScan, type SideAddress, type SideRecord, type SideScan, type StoreBackend, type StoreTx, type TxLock } from '../../src/index.js';
import { matchRetention } from '../../src/match.js';

/** Everything a MapBackend stores. Two backends given one MapData behave like two pods on one database. */
export interface MapData {
  /** Jobs per scope (`namespace|queue`), by id. */
  jobs: Map<string, Map<string, JobRecord>>;
  /** Counters by `namespace|queue|name`. */
  counters: Map<string, number>;
  /** Side records per table (`kind|namespace|queue`), by key. */
  records: Map<string, Map<string, SideRecord>>;
  /** The tail of each lock's queue of transactions, by `namespace|queue`. */
  locks: Map<string, Promise<void>>;
  /** Wake-up subscribers per scope. */
  subscribers: Map<string, Set<() => void>>;
}

export interface MapBackendOptions {
  /** The clock `now()` reads; by default this process's clock, captured when the backend is made. */
  clock?: () => number;
  /** Return stored objects and keep given ones without copying, like a backend that hands out live objects. */
  live?: boolean;
  /** The data to use; pass one object to several backends to share it. */
  data?: MapData;
  capabilities?: BackendCapabilities;
  /** Add `subscribe` and `notify`. */
  notify?: boolean;
  /**
   * Run `fn` twice per transaction, like a database that retries on conflict: first on a throwaway staging whose
   * writes and counter advances are all discarded, then for real. A throw from the first run is rethrown at once.
   */
  rerun?: boolean;
  /** Add the optional `countJobs` and `scanRetention`. */
  count?: boolean;
}

export const newMapData = (): MapData => ({ jobs: new Map(), counters: new Map(), records: new Map(), locks: new Map(), subscribers: new Map() });

const scopeKey = (s: Scope | TxLock): string => `${s.namespace}|${s.queue}`;
const tableKey = (a: Omit<SideAddress, 'key'>): string => `${a.kind}|${a.namespace}|${a.queue}`;
const systemNow = Date.now;

/** The reference backend over Maps: per-lock serialisation, staged writes that a throw discards, `matchJobs` for scans. */
export class MapBackend implements StoreBackend {
  readonly data: MapData;
  readonly capabilities: BackendCapabilities;
  readonly calls = { open: 0, close: 0, notify: [] as Scope[] };
  subscribe?: (scope: Scope, onWake: () => void) => Promise<() => Promise<void>>;
  notify?: (scope: Scope) => Promise<void>;
  readonly #clock: () => number;
  readonly #live: boolean;
  readonly #rerun: boolean;
  readonly #count: boolean;
  #last = -Infinity;

  constructor(opts: MapBackendOptions = {}) {
    this.data = opts.data ?? newMapData();
    this.capabilities = opts.capabilities ?? {};
    this.#clock = opts.clock ?? (() => systemNow());
    this.#live = opts.live ?? false;
    this.#rerun = opts.rerun ?? false;
    this.#count = opts.count ?? false;
    if (opts.notify) {
      this.subscribe = async (scope, onWake) => {
        const key = scopeKey(scope);
        const subs = this.data.subscribers.get(key) ?? new Set();
        this.data.subscribers.set(key, subs.add(onWake));
        return async () => void subs.delete(onWake);
      };
      this.notify = async (scope) => {
        this.calls.notify.push(scope);
        for (const fn of this.data.subscribers.get(scopeKey(scope)) ?? []) queueMicrotask(fn);
      };
    }
  }

  async open(): Promise<void> {
    this.calls.open++;
  }

  async close(): Promise<void> {
    this.calls.close++;
  }

  transact<T>(lock: TxLock, fn: (tx: StoreTx) => Promise<T>): Promise<T> {
    const key = scopeKey(lock);
    const turn = (this.data.locks.get(key) ?? Promise.resolve()).then(() => this.#run(fn));
    const tail = turn.then(
      () => undefined,
      () => undefined,
    );
    this.data.locks.set(key, tail);
    void tail.then(() => this.data.locks.get(key) === tail && this.data.locks.delete(key));
    return turn;
  }

  async #run<T>(fn: (tx: StoreTx) => Promise<T>): Promise<T> {
    // Yield once so concurrent callers really interleave.
    await new Promise((resolve) => setImmediate(resolve));
    // A throwaway run: its staging is dropped, so only the second run's writes commit.
    if (this.#rerun) await fn(this.#stage().tx);
    const { tx, jobs, records, counters } = this.#stage();
    const result = await fn(tx);
    // Commit: nothing above touched the shared data, so a throw from fn left it as it was.
    for (const [key, table] of jobs) this.data.jobs.set(key, table);
    for (const [key, table] of records) this.data.records.set(key, table);
    for (const [key, value] of counters) this.data.counters.set(key, value);
    return result;
  }

  /** A fresh staging over the shared data and the `StoreTx` that reads and writes it. */
  #stage(): { tx: StoreTx; jobs: Map<string, Map<string, JobRecord>>; records: Map<string, Map<string, SideRecord>>; counters: Map<string, number> } {
    const jobs = new Map<string, Map<string, JobRecord>>();
    const records = new Map<string, Map<string, SideRecord>>();
    const counters = new Map<string, number>();
    const read = <V>(staged: Map<string, Map<string, V>>, base: Map<string, Map<string, V>>, key: string): Map<string, V> =>
      staged.get(key) ?? base.get(key) ?? new Map<string, V>();
    const write = <V>(staged: Map<string, Map<string, V>>, base: Map<string, Map<string, V>>, key: string): Map<string, V> => {
      let table = staged.get(key);
      if (!table) staged.set(key, (table = new Map(base.get(key))));
      return table;
    };
    const copy = <V>(v: V): V => (this.#live ? v : structuredClone(v));
    const tx: StoreTx = {
      now: async () => (this.#last = Math.max(this.#last, Math.floor(this.#clock()))),
      getJob: async (scope, id) => {
        const rec = read(jobs, this.data.jobs, scopeKey(scope)).get(id);
        return rec && copy(rec);
      },
      putJob: async (scope, rec) => void write(jobs, this.data.jobs, scopeKey(scope)).set(rec.id, copy(rec)),
      deleteJob: async (scope, id) => void write(jobs, this.data.jobs, scopeKey(scope)).delete(id),
      scanJobs: async (scope, scan: JobScan) => {
        const hits = matchJobs([...read(jobs, this.data.jobs, scopeKey(scope)).values()], scan);
        if (!this.#live) return hits;
        // matchJobs copies; a live backend hands out the stored objects themselves.
        const table = read(jobs, this.data.jobs, scopeKey(scope));
        return hits.map((h) => table.get(h.id)!);
      },
      ...(this.#count && {
        countJobs: async (scope: Scope, scan: JobScan) => matchJobs([...read(jobs, this.data.jobs, scopeKey(scope)).values()], scan).length,
        scanRetention: async (scope: Scope, scan: RetentionScan) => matchRetention([...read(jobs, this.data.jobs, scopeKey(scope)).values()], scan),
      }),
      nextCounter: async (scope, name) => {
        const key = `${scopeKey(scope)}|${name}`;
        const next = (counters.get(key) ?? this.data.counters.get(key) ?? 0) + (name === 'low' ? -1 : 1);
        counters.set(key, next);
        return next;
      },
      getRecord: async (addr) => {
        const rec = read(records, this.data.records, tableKey(addr)).get(addr.key);
        return rec && copy(rec);
      },
      putRecord: async (addr, rec) => void write(records, this.data.records, tableKey(addr)).set(addr.key, copy(rec)),
      deleteRecord: async (addr) => void write(records, this.data.records, tableKey(addr)).delete(addr.key),
      scanRecords: async (scan: SideScan) => {
        const rows = [...read(records, this.data.records, tableKey(scan)).entries()]
          .filter(([key, rec]) => (scan.afterKey === undefined || compareKeys(key, scan.afterKey) > 0) && (scan.sortAtMost === undefined || rec.sort <= scan.sortAtMost))
          .map(([key, rec]) => ({ ...rec, key }));
        const byKey = (a: { key: string }, b: { key: string }): number => compareKeys(a.key, b.key);
        rows.sort(scan.order === 'sort' ? (a, b) => a.sort - b.sort || byKey(a, b) : byKey);
        return rows.slice(0, scan.limit);
      },
    };
    return { tx, jobs, records, counters };
  }
}
