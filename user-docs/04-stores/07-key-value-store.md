# Using a key-value database

This page is for building a SureQ store on a key-value database, such as FoundationDB, Deno KV, etcd or Redis. It uses `createStore` from `@sureq/store-builder`, so read [Writing a store with createStore](06-create-store.md) first. That page has the rules a backend keeps. This one shows how to keep them with keys and values instead of tables.

## What your database must give

- A transaction over several keys, with strong reads. A read sees every write committed before the transaction began, and its own earlier writes.
- Either locks, or a conflict check that runs the transaction again when another commit changed what it read.
- A read of every key that starts with a prefix. The keys need not come back in order: `matchJobs` and `scanRecords` sort for themselves.

## Which databases fit

| Database | Fit |
|---|---|
| FoundationDB, TiKV | Yes. FoundationDB's `doTransaction` retries for you. |
| Cloudflare Durable Objects storage | Yes. Use one object per lock: one for each queue, plus one for each namespace. An object runs one request at a time. |
| LMDB, RocksDB, LevelDB | Yes, in one process, with `shared: false`. |
| Deno KV, etcd, Redis `WATCH`/`MULTI` | Yes, with your own retry loop. |
| DynamoDB | Possible, with care: at most 100 items per transaction. |
| Cloudflare Workers KV, Memcached | No. They have no transactions; Workers KV is eventually consistent, and Memcached may drop data. |

Redis has no ordered keys and no prefix range read. Keep a set of keys per prefix and update it in the same transaction, or use `SCAN MATCH`, which walks the whole keyspace and may return a key twice. In a `MATCH` pattern, escape `*` as `\*`: `encodeURIComponent` leaves `*` alone, so the jobs of queue `a*b` would also match queue `aXb`.

## Keys and values

Every key is a string of parts joined by `/`. Each part is escaped with `encodeURIComponent`.

| Key | Value |
|---|---|
| `job/<namespace>/<queue>/<id>` | The job, as text from `encodeJob(rec)`. |
| `ctr/<namespace>/<queue>/<name>` | A counter (`seq`, `low` or `token`), as the number in text. |
| `rec/<kind>/<namespace>/<queue>/<key>` | A side record, as JSON `{ sort, body }`. A namespace-wide record has queue `''`. |
| `lock/<namespace>/<queue>` | The last time `now` returned on this lock, as the number in text. A namespace lock has queue `''`. |

- Each part is escaped so that a `/` inside a name is never read as a separator. Without it, queue `a/b` with id `c` and queue `a` with id `b/c` would both be `job/ns/a/b/c`.
- A prefix read always ends with `/`. So the jobs of queue `a` are `job/ns/a/`, and they never include queue `ab`.
- Escaped keys do not sort like raw keys: `%` sorts before letters and digits. The builder wants side records in raw key order, so `scanRecords` decodes the keys and sorts them in code with `compareKeys`, by code point.
- `encodeURIComponent` throws a `URIError` on a string that is not well-formed UTF-16. That never happens here: the builder refuses U+0000 and lone surrogates in every id, name, key and scope with `StoreRequestError` before your backend sees them.

## The backend

In the SureQ repository this backend passes the full conformance suite over an in-memory `Kv`. Its `Kv` interface is the small part of your database it needs.

```ts
import {
  compareKeys, decodeJob, encodeJob, matchJobs,
  type BackendCapabilities, type SideAddress, type SideRecord,
  type StoreBackend, type StoreTx, type TxLock,
} from '@sureq/store-builder';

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
```

- **`kv.transaction`** wraps your database's retrying transaction. On FoundationDB, call `doTransaction`, which runs the function again on a conflict. On Deno KV, etcd or Redis `WATCH`/`MULTI`, write the loop: run `fn` on a fresh view, try to commit, and run it again only when the commit failed on a conflict. Commit a run that wrote nothing too: its check on the lock key is what makes its reads agree with each other. On Redis, a failed `EXEC` resolves to `null` in ioredis, but throws a `WatchError` in node-redis 4 and later. On an ordered database, `list(prefix)` is a range read from `prefix` up to the last key that starts with it.
  - The commit must fail when the lock key changed after this run read it. On Deno KV, use `atomic().check({ key: lockKey, versionstamp })` with the versionstamp from the read. On Redis, `WATCH` the lock key before the read: since the run reads its lock key first, your `KvTx` can watch any key that starts with `lock/` when it reads it. On etcd, add a `Compare` on the lock key's `mod_revision`. The lock key is the one that starts with `lock/`.
  - Read the lock key before any other key in the run, as the sample does. On Deno KV and Redis, each read sees the latest commit. A key read before the lock key could miss a commit that landed between the two reads, and the check on the lock key would not catch it.
  - Checking the lock key alone is enough, because a lock's keys change only under that lock. Checking every key the run read could exceed a database's per-commit check limit on a whole-queue scan.
  - Your `KvTx` must keep the run's writes and serve later reads in the same run from them. Deno KV atomics and Redis `MULTI` do not do this, and the builder writes and then reads inside one transaction.
- **`open`** connects your client and **`close`** ends it. The store waits for its running transactions before it calls `close`. A closed store can be opened again, so `open` must connect again after `close`.
- **`capabilities`** go in the options: `kvBackend(kv, { capabilities: { durable: true, shared: true } })`. Declare `durable` when a commit is on disk before it resolves. Declare `shared` when several processes use the same data and your conflict check covers them all. The `clock` option is for the conformance suite's fake clock.

## Transactions: locks or retries

A database with locks keeps transactions on one queue one at a time by itself. Most key-value databases do not lock. They check at commit whether a key the transaction read has changed, and if so they throw its writes away and run it again.

That is why every run reads its lock key, `lock/<namespace>/<queue>`, and every run that writes anything writes it too. Two such runs on the same lock both read that key and both write it. Whichever commits second finds that the key changed since it read it, so its commit fails and it runs again on fresh data. The runs then behave as if one ran after the other, which is rule 2 of the [rules your transact must keep](06-create-store.md#the-rules-your-transact-must-keep).

A run that changes nothing, such as `get` or `counts`, does not write the lock key. A writer's commit then never fails because of a reader, so a monitor polling a queue cannot starve its workers. The reader's own commit still fails when a writer committed after it read the lock key, and it runs again.

The builder allows a run to be thrown away and run again. From the `StoreBackend.transact` doc comment:

> `transact` may call `fn` more than once, one run after another, each time with a new `StoreTx`, as a database that retries on conflict does. Only the writes of the run that commits count, and `transact` resolves with that run's result. An error of `fn`'s own is rolled back and rethrown unchanged, never retried; a retryable database error raised by a `StoreTx` call may be retried like a failed commit.

- Never run `fn` again after its commit succeeded. The call would then happen twice.
- Never start a run before the previous run of the same call has ended.
- A run that throws is never checked against the lock key. On a database without snapshot reads, such as Deno KV or Redis, a rejected duplicate in `add` can then be answered from reads taken on either side of another commit. That is harmless: the answer reflects real data, and nothing is written.
- Cap the retries. When they run out, throw `StoreUnavailableError` from `@sureq/core` with `retryable: true`, so the caller can try again later.
- Under heavy contention, short transactions can keep beating a long one until it runs out of retries. Use your database's backoff or priority. FoundationDB's retry loop backs off for you. Runs that both write still conflict: with Redis `WATCH`/`MULTI`, 20 pods claiming from one queue at once spent most of their runs retrying. If many pods share one queue, choose a database with locks.
- Your database need not detect conflicts on the prefixes a transaction listed. Every key a run lists or reads belongs to its own lock, and every run that writes anything writes that lock's key.
- Some databases limit the size of a transaction. Deno KV caps the keys and bytes in one atomic commit. DynamoDB allows at most 100 items per transaction. etcd allows 128 operations by default (`--max-txn-ops`). FoundationDB allows 5 seconds and 10 MB. Redis has no such limit. Count about 2 to 4 keys per job:
  - Adding a job writes the job and a counter. Adding over a finished id also writes a tombstone and a history key, and deletes the old job.
  - A claim writes each job and its attempts record. `limits.maxClaimLimit` in `capabilities` caps the jobs one claim takes, and so one sweep too.
  - `clean` deletes up to `limit` jobs and up to `limit` tombstones.
  - Every call that changes anything also writes its lock key.
- Keep `addBulk` batches and `clean` limits small enough to fit, and set `limits.maxClaimLimit`.
- Every call first moves up to 200 of the queue's due delayed jobs to waiting, in its own transaction, and writes each of them. If your database's cap is lower than that, every call on the queue fails once that many are due. Keep the number of delayed jobs that can come due at once under the cap, or choose a database with a higher one.

## The clock

`now` must never go backwards on a lock. The backend above reads its `clock` option, by default this process's clock, raises that to the last time stored in the lock key, and writes it back when the run writes. So time never goes backwards on a lock, even when pods' clocks differ.

The `clock` option may return a promise. On Redis, pass a function that reads `TIME`, so every pod reads one clock. FoundationDB, Deno KV and etcd have no clock you can read, so leave the option out.

- Keep pods' clocks in sync with NTP. Skew moves lease expiry, delays and schedules by up to the skew, earlier or later.
- While a lock holds a time ahead of a pod's clock, time on that lock stands still for that pod. So a clock set far ahead freezes the lock for that long, and resetting the lock key would make time go backwards.
- A bad time stays on the locks it was written to. The backend keeps the last time it returned per lock, so it never copies one lock's time to another.
- Across locks and pods, time can go back by up to the skew between pods' clocks. Only time on one lock never goes back.
- A run that changes nothing stores no time, so a pod's next write on that lock can carry an earlier time than another pod's read, by up to the skew. Nothing was written at the read's time, so no stored state goes back.
- Fencing tokens keep this safe. A stale lease holder's writes are rejected, so in the worst case a job starts again a little early. SureQ already promises at-least-once, so that is allowed.
- The clock lock (namespace `''`, used only by `Store.now`) takes no lock key and writes nothing. It returns this process's clock, raised to the last time `Store.now` returned in this process, so `Store.now` calls never conflict.

## Faster scans

The sample's `scanJobs` reads every job of the queue and filters with `matchJobs`. That passes the suite, but each scan reads the whole queue.

To narrow it, add index keys built from the `jobColumns(rec)` fields, for example `idx/<namespace>/<queue>/<state>/<priority>/<seq>/<id>`, with an empty value.

- Write the index key in `putJob`, and remove it in `deleteJob`. When any indexed field (state, priority or seq) changes, `putJob` must remove the old index key and write the new one, so read the old job first. A stale key would point a scan at the same job twice.
- Write numbers so that they sort as text: add an offset and pad them to a fixed width. Invert the priority, because higher priorities come first.
- A scan with a `state` lists `idx/<namespace>/<queue>/<state>/`, then gets each job by id. Keep `matchJobs` on that narrowed set: filtering a smaller set gives the same answer.
- On Redis, an `idx/` prefix read is still a `SCAN` of the whole keyspace. Keep a sorted set per queue and state instead, updated in the same `MULTI`.
- `stats` and `counts` read every job of the queue unless your `StoreTx` has [`countJobs`](06-create-store.md#counting-jobs). With index keys it can count the keys of a state instead of loading the jobs.

## Running the conformance suite

Run the [conformance kit](03-conformance-kit.md) against your real database. Here `kvBackend` is the backend shown above.

```ts
import { createStore, type BackendCapabilities, type StoreBackend } from '@sureq/store-builder'
import { runStoreConformance } from '@sureq/store-test'

// Stand-ins: kvBackend is the backend above, and openMyKv opens a new client on your one test database.
interface Kv { close(): Promise<void> }
declare function kvBackend(kv: Kv, opts?: { capabilities?: BackendCapabilities; clock?: () => number }): StoreBackend
declare function openMyKv(): Kv

runStoreConformance({
  name: 'sureq-store-mykv',
  report: './conformance-report.json',
  createStore: async (ctx) => {
    const clock = ctx.clock
    const opts = { capabilities: { durable: true, shared: true }, ...(clock && { clock: () => clock.now() }) }
    // Every store, and the reopened one, is another client on the same database.
    return { store: createStore(kvBackend(openMyKv(), opts)), reopen: async () => createStore(kvBackend(openMyKv(), opts)), cleanup: async () => undefined }
  },
})
```

- Run it with several stores on one database, so conflicts happen and your retries are tested. Each test uses its own namespace, so the stores of different tests do not see each other's jobs.
- `reopen` returns a new store over the same data, as a second process would see it. The suite needs it when you declare `durable`.
- Each scan decodes every job of the queue, so the large tests are slow until you add index keys. The `iterations` option sets how large they are.
