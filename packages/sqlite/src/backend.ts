import { existsSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import Database from 'better-sqlite3';
import { StoreError, StoreFormatError, type Scope } from '@sureq/core';
import type { StoreBackend, StoreTx } from '@sureq/store-builder';
import { isBusy, mapError } from './errors.js';
import { operations } from './operations.js';
import { SCHEMA, SCHEMA_VERSION } from './schema.js';

/** How often a store with subscribers looks for commits of other processes. */
const WATCH_MS = 50;
/** The clock holds still for a backward step up to this; a larger one is followed, or one bad reading would stop time for hours. */
const MAX_HOLD_MS = 300_000;

export interface BackendOptions {
  path: string;
  busyTimeoutMs: number;
  /** Tests only: replaces the system clock. */
  clock?: () => number;
}

/** Takes the file's write lock at once: a lock taken at the first write could fail halfway through. */
const WRITE = 'BEGIN IMMEDIATE';
/** A plain BEGIN waits for the first query to fix what the transaction sees; this fixes it at once, before the clock is read. */
const READ = 'BEGIN; SELECT version FROM sureq_schema';

const scopeKey = (s: Scope): string => JSON.stringify([s.namespace, s.queue]);
const refuse = (message: string): StoreError => new StoreError(message, { operation: 'open', retryable: false, outcomeUnknown: false });

/**
 * Two connections to the file. SQLite has one writer at a time, so every transaction that may write takes the file's write
 * lock up front; reads run on a connection of their own, which in WAL mode never waits for a writer.
 */
export function sqliteBackend({ path, busyTimeoutMs, clock }: BackendOptions): StoreBackend {
  let db: Database.Database;
  let reader: Database.Database;
  let tx: StoreTx;
  let readerTx: StoreTx;
  /** The end of each connection's queue of transactions: it can have only one open at a time. */
  let tail: Promise<unknown> = Promise.resolve();
  let readerTail: Promise<unknown> = Promise.resolve();
  let last = 0;
  const wakers = new Map<string, Set<() => void>>();
  let watch: NodeJS.Timeout | undefined;

  /**
   * Run one statement that takes a lock on the file, waiting for other connections to release theirs.
   * WHY: SQLite's own busy timeout sleeps inside the call and blocks the event loop, and the switch to WAL ignores it
   * when processes open a new file together, so the wait is done here.
   */
  const locking = async <T>(run: () => T): Promise<T> => {
    const deadline = performance.now() + busyTimeoutMs;
    for (;;) {
      try {
        return run();
      } catch (err) {
        if (!isBusy(err) || performance.now() >= deadline) throw err;
        await new Promise((r) => setTimeout(r, 1 + Math.random() * 9));
      }
    }
  };

  const transaction = async <T>(on: Database.Database, begin: string, operation: string, fn: () => Promise<T>): Promise<T> => {
    let committing = false;
    try {
      await locking(() => {
        // a try whose BEGIN went through and whose query was busy left its transaction open
        if (on.inTransaction) on.exec('ROLLBACK');
        on.exec(begin);
      });
      const result = await fn();
      committing = true;
      on.exec('COMMIT');
      return result;
    } catch (err) {
      // SQLite has already rolled back after some errors, such as a full disk
      if (on.inTransaction) on.exec('ROLLBACK');
      throw mapError(err, operation, committing);
    }
  };

  /** Wake every subscriber when another connection has committed: `data_version` changes only then. */
  const startWatch = (): void => {
    if (watch) return;
    let seen = db.pragma('data_version', { simple: true });
    watch = setInterval(() => {
      let version = seen;
      try {
        version = db.pragma('data_version', { simple: true });
      } catch {
        // a wake-up is a hint: workers still poll, and the next call reports what is wrong with the file
      }
      if (version === seen) return;
      seen = version;
      for (const set of wakers.values()) for (const onWake of set) onWake();
    }, WATCH_MS);
    watch.unref();
  };
  const stopWatch = (): void => {
    clearInterval(watch);
    watch = undefined;
  };

  return {
    capabilities: { durable: true, shared: true },
    open: async () => {
      const file = resolve(path);
      if (!existsSync(dirname(file))) throw refuse(`The directory of the database file does not exist: ${dirname(file)}`);
      let opened: Database.Database | undefined;
      try {
        db = opened = new Database(file, { timeout: 0 });
        const mode = await locking(() => db.pragma('journal_mode = WAL', { simple: true }));
        if (mode !== 'wal') throw refuse(`The database file cannot use WAL mode (it stays in "${String(mode)}"); keep it on a local disk`);
        // every commit is on disk before the call that made it resolves
        db.pragma('synchronous = FULL');
        await transaction(db, WRITE, 'open', async () => {
          db.exec(SCHEMA);
          const { version } = db.prepare('SELECT version FROM sureq_schema').get() as { version: number };
          if (version > SCHEMA_VERSION) throw new StoreFormatError({ reason: 'too-new', found: version, supported: SCHEMA_VERSION, recordKind: 'schema' });
        });
        // the host's clock read by SQLite, the same one for every process that shares the file
        const wall = db.prepare("SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)").pluck();
        const now = (): number => {
          const at = clock ? clock() : (wall.get() as number);
          return (last = last > at && last - at <= MAX_HOLD_MS ? last : at);
        };
        reader = new Database(file, { readonly: true, timeout: 0 });
        tx = operations(db, now);
        readerTx = operations(reader, now);
      } catch (err) {
        opened?.close();
        throw mapError(err, 'open');
      }
    },
    close: async () => {
      stopWatch();
      // first, so that the last connection to close is one that can write and tidies up the WAL files
      reader.close();
      db.close();
    },
    transact: (lock, fn) => {
      // a call that reads only the clock needs no lock
      if (lock.namespace === '') return fn(tx);
      const run = tail.then(() => transaction(db, WRITE, 'transaction', () => fn(tx)));
      tail = run.catch(() => {});
      return run;
    },
    read: (_lock, fn) => {
      const run = readerTail.then(() => transaction(reader, READ, 'read', () => fn(readerTx)));
      readerTail = run.catch(() => {});
      return run;
    },
    subscribe: async (scope, onWake) => {
      const key = scopeKey(scope);
      const set = wakers.get(key) ?? new Set();
      wakers.set(key, set.add(onWake));
      startWatch();
      return async () => {
        set.delete(onWake);
        if (set.size === 0 && wakers.get(key) === set) wakers.delete(key);
        if (wakers.size === 0) stopWatch();
      };
    },
    // this store's subscribers; other processes see the commit through their own watch
    notify: async (scope) => {
      for (const onWake of wakers.get(scopeKey(scope)) ?? []) onWake();
    },
  };
}
