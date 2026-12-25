import type { JobRecord, JobState, Scope } from '@sureq/core';

/**
 * The kinds of side record a store keeps next to its jobs: `schedule` (one per schedule key), `worker` (one per worker,
 * per namespace), `attempts` (a job's attempt rows), `history` (a finished record whose id was reused), `meta` (the
 * namespace's format record), `flag` (a queue flag such as `paused`) and `tombstone` (the last finishing write of a
 * deleted job).
 */
export type SideKind = 'schedule' | 'worker' | 'attempts' | 'history' | 'meta' | 'flag' | 'tombstone';

/** Where one side record lives. Records of different kinds, namespaces or queues never collide. */
export interface SideAddress {
  /** The kind of record. */
  kind: SideKind;
  /** The namespace it belongs to. */
  namespace: string;
  /** The queue it belongs to, or null for a namespace-wide record (`worker`, `meta`). */
  queue: string | null;
  /** The record's key, unique within its kind, namespace and queue. */
  key: string;
}

/** One side record: an opaque text body and the number `scanRecords` orders and filters by. */
export interface SideRecord {
  /** The number the record is ordered and filtered by; its meaning depends on the kind (a due time, an expiry). */
  sort: number;
  /** The record itself, as text. Store it as given and return it unchanged. */
  body: string;
}

/** What `scanRecords` selects from one kind, namespace and queue. Every filter is optional. */
export interface SideScan {
  /** The kind of record. */
  kind: SideKind;
  /** The namespace to read. */
  namespace: string;
  /** The queue to read, or null for namespace-wide records. */
  queue: string | null;
  /** Only records whose key sorts after this key. */
  afterKey?: string;
  /** Only records whose `sort` is at or below this number. */
  sortAtMost?: number;
  /** `key` (the default) orders by key; `sort` orders by `sort`, then key. */
  order?: 'key' | 'sort';
  /** At most this many records. */
  limit?: number;
}

/** How `scanJobs` orders its result. `queue` is claim order: priority high to low, then `seq` (reversed for `lifo`). */
export type JobOrder =
  | {
      /** Claim order. */
      by: 'queue';
      /** `fifo` takes the lowest `seq` first within a priority, `lifo` the highest. */
      dir: 'fifo' | 'lifo';
    }
  | {
      /**
       * The field to order by. A missing value (null, no lease, no dead-letter marker) sorts lowest: first in `asc`,
       * last in `desc`. Ties go by `seq` in the same direction.
       */
      by: 'seq' | 'runAt' | 'startedAt' | 'finishedAt' | 'token' | 'leaseExpiresAt' | 'deadLetterAt';
      /** Ascending or descending. */
      dir: 'asc' | 'desc';
    };

/** What `scanJobs` selects. Every field is optional; the result is filtered, ordered, then paged. */
export interface JobScan {
  /** Only jobs in this state. */
  state?: JobState;
  /** Only jobs with one of these names (`null` is the unnamed job). */
  names?: ReadonlyArray<string | null>;
  /** Only the job that currently holds this singleton key (`singletonHeld` and a matching `singletonKey`). */
  holdsKey?: string;
  /** Only jobs whose `runAt` is at or before this instant. */
  runAtAtMost?: number;
  /** Only jobs with a lease that expires at or before this instant. */
  leaseExpiresAtAtMost?: number;
  /** Only the jobs one claim call took: a lease with this owner and claim id. */
  claim?: {
    /** The lease owner. */
    owner: string;
    /** The claim call's id. */
    claimId: string;
  };
  /** Only jobs whose `formatVersion` is at most this. */
  formatAtMost?: number;
  /** Only dead letters (jobs with a `deadLetter` marker), of this reason, marked at or before `atAtMost`. */
  deadLetter?: {
    /** Only markers of this reason. */
    reason?: string;
    /** Only markers set at or before this instant. */
    atAtMost?: number;
  };
  /** The order; by default `seq` ascending. */
  order?: JobOrder;
  /** Skip this many ordered matches. */
  offset?: number;
  /** Return at most this many matches after the offset. */
  limit?: number;
}

/** What `scanRetention` selects: the finished jobs a cleanup pass may delete, at most `limit` of them. */
export interface RetentionScan {
  /** Only jobs in this finished state. */
  state: 'completed' | 'failed' | 'cancelled';
  /** Store time. */
  now: number;
  /**
   * Set: by count. Of the jobs with no dead letter that are not `uniqueWhile: 'retained'` and match the names, skip the
   * newest `keepLast` by `finishedAt` then `seq`; of the rest, the ones with `finishedAt + olderThanMs <= now`, ordered by
   * `finishedAt` then `seq`, oldest first.
   *
   * Not set: by expiry, ordered by expiry then `seq`, the ones whose expiry is at or before `now`. A job with a
   * `retainUntil` expires then, whatever its name. With `olderThanMs`, a job with no `retainUntil`, `keep` or dead letter
   * that is not `retained` and matches the names expires at `finishedAt + olderThanMs`. Any other job never does.
   */
  keepLast?: number;
  /** An age in milliseconds; see `keepLast`. */
  olderThanMs?: number;
  /** Only jobs of this name (`null` is the unnamed job). */
  name?: string | null;
  /** No jobs of these names; an unnamed job is never excluded. */
  excludeNames?: readonly string[];
  /** Return at most this many. */
  limit: number;
}

/**
 * The operations a store may perform inside one transaction. Everything read sees the transaction's own earlier
 * writes; nothing written is visible to others until the transaction commits.
 */
export interface StoreTx {
  /**
   * The backend's clock in integer milliseconds; it never goes backwards. Read the database's own clock, never this
   * process's, and read the statement-time clock, not the transaction-start time: Postgres `SELECT clock_timestamp()`,
   * MySQL `NOW(3)` (statement time), Redis `TIME`, Mongo `$$NOW`.
   *
   * When the database has no clock (FoundationDB, Deno KV, etcd), use this process's clock, raised to the last value
   * stored for the lock and written back in the same transaction, so time never goes backwards on a lock. Across locks
   * and pods it can go back by up to the skew between pods' clocks, so keep them in sync (NTP): skew moves lease expiry
   * by up to the skew.
   */
  now(): Promise<number>;
  /** One job by id, or undefined. */
  getJob(scope: Scope, id: string): Promise<JobRecord | undefined>;
  /** Create or replace a job, keyed by `rec.id`. */
  putJob(scope: Scope, rec: JobRecord): Promise<void>;
  /** Delete a job; deleting a missing job does nothing. */
  deleteJob(scope: Scope, id: string): Promise<void>;
  /**
   * The jobs of a scope that match `scan`, ordered and paged (see `matchJobs` for the reference semantics). A database
   * answers from an index on the `jobColumns` fields: SQL `SELECT ... ORDER BY ... LIMIT`, Redis a sorted set per
   * state, Mongo `find().sort().limit()` on a compound index.
   */
  scanJobs(scope: Scope, scan: JobScan): Promise<JobRecord[]>;
  /**
   * How many jobs of a scope match `scan`: the length of `scanJobs` for the same scan, without reading the jobs. The
   * builder never passes `order`, `offset` or `limit`. Optional, but give it for any real database: core asks for
   * counts after every finished job, and without this each answer reads every job of the queue. SQL `SELECT count(*)`,
   * or per-state totals kept in the writes that change them.
   */
  countJobs?(scope: Scope, scan: JobScan): Promise<number>;
  /**
   * The finished jobs of a scope that `scan` selects, in its order. Optional, but give it for a queue that finishes or
   * keeps many jobs: every worker runs cleanup passes, and without this each page of a pass reads every finished job of
   * its state. SQL answers from an index on the finish time and one on `retainUntil`.
   */
  scanRetention?(scope: Scope, scan: RetentionScan): Promise<JobRecord[]>;
  /**
   * Advance one of the scope's counters and return its new value. `seq` and `token` return the previous value + 1;
   * `low` returns the previous value − 1. Each starts at 0 and never goes back, even after deletes: SQL a counters row
   * updated in the transaction, Redis `INCR`, Mongo `findOneAndUpdate` with `$inc`.
   */
  nextCounter(scope: Scope, name: 'seq' | 'low' | 'token'): Promise<number>;
  /** One side record, or undefined. */
  getRecord(addr: SideAddress): Promise<SideRecord | undefined>;
  /** Create or replace a side record. */
  putRecord(addr: SideAddress, rec: SideRecord): Promise<void>;
  /** Delete a side record; deleting a missing record does nothing. */
  deleteRecord(addr: SideAddress): Promise<void>;
  /**
   * The side records that match `scan`, each with its key. One table keyed (kind, namespace, queue, key) with an index
   * on (kind, namespace, queue, sort) answers every scan the store makes.
   */
  scanRecords(scan: SideScan): Promise<Array<SideRecord & { key: string }>>;
}

/**
 * What a transaction locks: one queue, or a whole namespace when `queue` is null. A call that reads only the clock
 * (`Store.now`) uses namespace `''`, which no real namespace is. That clock lock reads and writes no data, so a
 * backend need not take a row lock for it.
 */
export interface TxLock {
  /** The namespace. */
  namespace: string;
  /** The queue, or null for namespace-wide work. */
  queue: string | null;
}

/** What a backend can promise; the built store reports these in its own capabilities. */
export interface BackendCapabilities {
  /** Committed writes survive a restart. */
  durable?: boolean;
  /** Several processes may use the same data at once. */
  shared?: boolean;
  /** Concurrent claims skip jobs another transaction holds instead of waiting. */
  skipLocked?: boolean;
  /** Size limits the backend imposes. */
  limits?: {
    /** The longest job id, in UTF-8 bytes. */
    maxIdBytes?: number;
    /** The most jobs one claim may take. */
    maxClaimLimit?: number;
  };
}

/** The small backend a store is built from: storage, transactions and an optional wake-up channel. */
export interface StoreBackend {
  /** What the backend can promise. */
  capabilities?: BackendCapabilities;
  /** Connect and check the schema; called once before any transaction, so a wrong database fails here. */
  open(): Promise<void>;
  /** Disconnect (end the pool, quit the client); the store waits for its running transactions first. */
  close(): Promise<void>;
  /**
   * Run `fn` as one atomic, isolated unit under `lock`: commit when it resolves, roll back every write when it throws
   * and rethrow its error unchanged. Transactions with an equal lock must behave as if run one at a time: SQL
   * `BEGIN` plus an advisory lock on the lock (`pg_advisory_xact_lock`), or an insert-if-missing of the lock's row then
   * `SELECT ... FOR UPDATE` on it (a row that does not exist yet locks nothing), then `COMMIT`, Redis a Lua script or
   * `WATCH`/`MULTI`, Mongo a multi-document transaction. A commit is durable before `transact` resolves when the
   * backend declares `durable`.
   *
   * `transact` may call `fn` more than once, one run after another, each time with a new `StoreTx`, as a database that
   * retries on conflict does. Only the writes of the run that commits count, and `transact` resolves with that run's
   * result. An error of `fn`'s own is rolled back and rethrown unchanged, never retried; a retryable database error
   * raised by a `StoreTx` call may be retried like a failed commit.
   */
  transact<T>(lock: TxLock, fn: (tx: StoreTx) => Promise<T>): Promise<T>;
  /**
   * Run `fn`, which only reads, without waiting for transactions under `lock`. Optional: give it when a writer makes
   * readers wait, as an exclusive lock does; without it the calls that only read run in `transact`. All reads of one
   * `fn` see the same committed state, and that state holds every write whose `transact` resolved before this call: SQL a
   * read-only `REPEATABLE READ` transaction on the primary, without the lock. `fn` may be called more than once.
   */
  read?<T>(lock: TxLock, fn: (tx: StoreTx) => Promise<T>): Promise<T>;
  /** Call `onWake` when another process notifies the scope; resolves to an unsubscribe function. */
  subscribe?(scope: Scope, onWake: () => void): Promise<() => Promise<void>>;
  /** Wake the scope's subscribers in every process. */
  notify?(scope: Scope): Promise<void>;
}
