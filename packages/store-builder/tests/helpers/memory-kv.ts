import { StoreUnavailableError } from '@sureq/core';
import type { Kv, KvTx } from './kv-backend.js';

/** One committed value of a key; `undefined` is a delete. */
interface Version {
  version: number;
  value: string | undefined;
}

const MAX_ATTEMPTS = 100;
const turn = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

/**
 * An optimistic in-memory KV, like FoundationDB or Deno KV: no locks. A run reads a snapshot plus its own buffered
 * writes; its commit fails when a key it read was committed since its snapshot, and the run is thrown away and run
 * again. Keys a `list` did not return are not tracked (no range conflicts). The backend needs none: every queue or
 * namespace transaction reads its lock key and, when it writes, writes it, so two writing runs on one lock always
 * conflict on that key. With
 * `lockKeysOnly`, a commit checks only the `lock/` keys it read, as the key-value guide says a backend may.
 */
export class MemoryKv implements Kv {
  readonly stats = { commits: 0, retries: 0 };
  readonly #forcedConflicts: number;
  readonly #lockKeysOnly: boolean;
  /** Each key's committed versions, oldest first, kept back to the oldest snapshot a running transaction reads. */
  readonly #history = new Map<string, Version[]>();
  /** Every key ever written, sorted, for prefix lists. */
  readonly #keys: string[] = [];
  /** The snapshot versions of the running transactions, with a count of each. */
  readonly #active = new Map<number, number>();
  #version = 0;
  /** The tail of the retry lane, and how many transactions are in it or waiting for it. */
  #lane = Promise.resolve();
  #inLane = 0;

  /**
   * `forcedConflicts`: how many of each transaction's commits fail on purpose; `Infinity` always conflicts.
   * `lockKeysOnly`: a commit fails only when a key it read that starts with `lock/` changed since its snapshot.
   */
  constructor(opts: { forcedConflicts?: number; lockKeysOnly?: boolean } = {}) {
    this.#forcedConflicts = opts.forcedConflicts ?? 0;
    this.#lockKeysOnly = opts.lockKeysOnly ?? false;
  }

  async transaction<T>(fn: (tx: KvTx) => Promise<T>): Promise<T> {
    // While a transaction is re-running in the lane, new ones queue behind it: otherwise a stream of short
    // transactions could keep committing first and starve a long one until it gives up.
    let leave = this.#inLane > 0 ? await this.#enterLane() : undefined;
    try {
      for (let attempt = 1; ; attempt++) {
        const snapshot = this.#version;
        this.#active.set(snapshot, (this.#active.get(snapshot) ?? 0) + 1);
        const reads = new Set<string>();
        const writes = new Map<string, string | undefined>();
        try {
          // A throw from fn leaves this loop: its writes are dropped and it is never run again.
          const result = await fn(this.#view(snapshot, reads, writes));
          // Validate, then apply, with no await between, so no other commit lands in between.
          if (attempt > this.#forcedConflicts && ![...reads].some((k) => this.#checks(k) && this.#latest(k) > snapshot)) {
            this.#commit(writes);
            this.stats.commits++;
            return result;
          }
        } finally {
          const left = (this.#active.get(snapshot) ?? 1) - 1;
          if (left === 0) this.#active.delete(snapshot);
          else this.#active.set(snapshot, left);
        }
        if (attempt >= MAX_ATTEMPTS) throw new StoreUnavailableError('kv: transaction kept conflicting', { operation: 'transact', retryable: true, outcomeUnknown: false });
        this.stats.retries++;
        // Contention control: runs that lost to one commit would start again together and conflict again, so a
        // transaction that conflicted re-runs in a lane, one at a time. They can still conflict with first runs.
        leave ??= await this.#enterLane();
      }
    } finally {
      leave?.();
    }
  }

  /** Wait for the retry lane; resolves to the function that leaves it. */
  async #enterLane(): Promise<() => void> {
    this.#inLane++;
    const ahead = this.#lane;
    let open = (): void => undefined;
    this.#lane = new Promise((resolve) => (open = resolve));
    await ahead;
    return () => {
      this.#inLane--;
      open();
    };
  }

  async open(): Promise<void> {}

  async close(): Promise<void> {}

  #view(snapshot: number, reads: Set<string>, writes: Map<string, string | undefined>): KvTx {
    const committed = (key: string): string | undefined => {
      const versions = this.#history.get(key) ?? [];
      for (let i = versions.length - 1; i >= 0; i--) if (versions[i]!.version <= snapshot) return versions[i]!.value;
      return undefined;
    };
    return {
      get: async (key) => {
        await turn();
        if (writes.has(key)) return writes.get(key);
        reads.add(key);
        return committed(key);
      },
      set: async (key, value) => {
        await turn();
        writes.set(key, value);
      },
      delete: async (key) => {
        await turn();
        writes.set(key, undefined);
      },
      list: async (prefix) => {
        await turn();
        const rows = new Map<string, string | undefined>();
        for (let i = this.#lowerBound(prefix); i < this.#keys.length && this.#keys[i]!.startsWith(prefix); i++) {
          const key = this.#keys[i]!;
          const value = committed(key);
          if (value !== undefined) {
            reads.add(key);
            rows.set(key, value);
          }
        }
        for (const [key, value] of writes) if (key.startsWith(prefix)) rows.set(key, value);
        return [...rows]
          .filter((row): row is [string, string] => row[1] !== undefined)
          .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      },
    };
  }

  /** Whether a commit checks this key it read for a newer version. */
  #checks(key: string): boolean {
    return !this.#lockKeysOnly || key.startsWith('lock/');
  }

  /** The version of the key's last commit, or 0 when it was never written. */
  #latest(key: string): number {
    return this.#history.get(key)?.at(-1)?.version ?? 0;
  }

  #commit(writes: Map<string, string | undefined>): void {
    const version = ++this.#version;
    const oldest = Math.min(version, ...this.#active.keys());
    for (const [key, value] of writes) {
      let versions = this.#history.get(key);
      if (!versions) {
        this.#history.set(key, (versions = []));
        this.#keys.splice(this.#lowerBound(key), 0, key);
      }
      versions.push({ version, value });
      // Drop versions no running snapshot can see: keep the newest one at or below the oldest snapshot, and later ones.
      let keep = versions.length - 1;
      while (keep > 0 && versions[keep]!.version > oldest) keep--;
      versions.splice(0, keep);
    }
  }

  /** The index of the first key not below `key` in the sorted key list. */
  #lowerBound(key: string): number {
    let [lo, hi] = [0, this.#keys.length];
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.#keys[mid]! < key) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }
}
