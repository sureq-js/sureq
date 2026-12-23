# Writing a store with createStore

`createStore` from `@sureq/store-builder` builds a full store from a small backend. You write the storage: jobs by id, a filtered scan of jobs, three counters, side records by key, and a transaction. The builder adds every rule of the [store contract](01-store-contract.md) on top: claims, leases, fencing tokens, duplicates, retries, sweep, dead letters, retention, schedules and the worker registry.

## When to use it

Use `createStore` for any database with transactions that can read and then write: Postgres, MySQL, SQLite, MongoDB with multi-document transactions. It is the default way to write a store.

- You write 13 functions instead of 37 methods. The store you get has every method of the contract, and passes the full conformance suite when your `transact` keeps [the rules below](#the-rules-your-transact-must-keep).
- The rules live in one package that SureQ tests. Fencing and the duplicate rules are not in your code, so you cannot get them wrong.
- The cost: one transaction runs at a time per queue, and every call is a read and then a write. A hand-tuned store with single-statement claims is faster.
- Give your `StoreTx` the optional [`countJobs`](#counting-jobs). Core asks for counts after every finished job, and without it every answer reads every job in the queue, so a worker slows to tens of jobs a second on a queue of a few thousand.
- Give it the optional [`scanRetention`](#finding-the-jobs-to-clean) too. Workers run a [retention](../03-reference/01-queue.md#retention) pass once a minute, in pages, and without it every page reads every finished job of its state.
- If writers make readers wait in your database, as a lock per queue does, give the backend the optional [`read`](#reads-that-do-not-wait), so status pages and health checks do not queue behind workers.
- Every call (with `read`, every call that writes) also turns up to 200 due delayed jobs of its queue into waiting jobs, in its own transaction. When more are due, the rest already count, list and can be claimed as waiting, and later calls move them. While that lasts, each call does this extra work.
- Expired tombstones are deleted only by `clean`, at most `limit` per call.
- For a key-value database with transactions over several keys, such as FoundationDB, Deno KV, etcd or Redis with `WATCH`, see [Using a key-value database](07-key-value-store.md).

## Install

```text
npm install @sureq/store-builder @sureq/core
```

`@sureq/core` is a peer dependency. The package has no other runtime dependencies.

## A store in 13 functions

A backend has three functions, `open`, `close` and `transact`, and inside a transaction ten operations, the `StoreTx`. `createStore(backend)` returns a `Store`.

This example is a Postgres backend. `newPool` is a stand-in that makes a pool with the shape of `node-postgres`; use your own driver. Each call of `pgStore()` makes a store with a pool of its own. The pool is made in `open` and ended in `close`, so a closed store can be opened again, and closing one store leaves the others open. It stores each job as text with `encodeJob`, and its scan loads a queue's jobs and filters them with `matchJobs`. That keeps every rule of the suite, but each scan reads the whole queue, so it is too slow for the suite's largest test; [Starting with matchJobs](#starting-with-matchjobs) shows how to move the scan into SQL.

```ts
import { createStore, decodeJob, encodeJob, jobColumns, matchJobs, type StoreTx } from '@sureq/store-builder'

// Stand-in for your driver: a pool, and one client per transaction.
interface Client {
  query<R = never>(sql: string, params?: unknown[]): Promise<{ rows: R[] }>
}
type Pool = Client & { connect(): Promise<Client & { release(destroy?: boolean): void }>; end(): Promise<void> }
declare function newPool(): Pool

// runAt -> run_at, the column names in the tables below
const snake = (name: string) => name.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`)
// A namespace-wide record has queue null; store it as '', which no real queue is.
const q = (queue: string | null) => queue ?? ''

function operations(db: Client): StoreTx {
  return {
    now: async () => {
      const { rows } = await db.query<{ ms: string }>(`SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS ms`)
      return Number(rows[0]!.ms)
    },
    getJob: async (scope, id) => {
      const { rows } = await db.query<{ body: string }>('SELECT body FROM jobs WHERE namespace = $1 AND queue = $2 AND id = $3', [scope.namespace, scope.queue, id])
      const row = rows[0]
      return row && decodeJob(row.body)
    },
    putJob: async (scope, rec) => {
      const cols = jobColumns(rec)
      const names = Object.keys(cols).map(snake)
      await db.query(
        `INSERT INTO jobs (namespace, queue, body, ${names.join(', ')}) VALUES ($1, $2, $3, ${names.map((_, i) => `$${i + 4}`).join(', ')})
         ON CONFLICT (namespace, queue, id) DO UPDATE SET body = EXCLUDED.body, ${names.map((n) => `${n} = EXCLUDED.${n}`).join(', ')}`,
        [scope.namespace, scope.queue, encodeJob(rec), ...Object.values(cols)],
      )
    },
    deleteJob: async (scope, id) => {
      await db.query('DELETE FROM jobs WHERE namespace = $1 AND queue = $2 AND id = $3', [scope.namespace, scope.queue, id])
    },
    scanJobs: async (scope, scan) => {
      const { rows } = await db.query<{ body: string }>('SELECT body FROM jobs WHERE namespace = $1 AND queue = $2', [scope.namespace, scope.queue])
      return matchJobs(rows.map((r) => decodeJob(r.body)), scan)
    },
    nextCounter: async (scope, name) => {
      const { rows } = await db.query<{ value: string }>(
        `INSERT INTO counters (namespace, queue, name, value) VALUES ($1, $2, $3, $4)
         ON CONFLICT (namespace, queue, name) DO UPDATE SET value = counters.value + $4 RETURNING value`,
        [scope.namespace, scope.queue, name, name === 'low' ? -1 : 1],
      )
      return Number(rows[0]!.value)
    },
    getRecord: async (a) => {
      const { rows } = await db.query<{ sort: string; body: string }>(
        'SELECT sort, body FROM side_records WHERE kind = $1 AND namespace = $2 AND queue = $3 AND key = $4',
        [a.kind, a.namespace, q(a.queue), a.key],
      )
      const row = rows[0]
      return row && { sort: Number(row.sort), body: row.body }
    },
    putRecord: async (a, rec) => {
      await db.query(
        `INSERT INTO side_records (kind, namespace, queue, key, sort, body) VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (kind, namespace, queue, key) DO UPDATE SET sort = EXCLUDED.sort, body = EXCLUDED.body`,
        [a.kind, a.namespace, q(a.queue), a.key, rec.sort, rec.body],
      )
    },
    deleteRecord: async (a) => {
      await db.query('DELETE FROM side_records WHERE kind = $1 AND namespace = $2 AND queue = $3 AND key = $4', [a.kind, a.namespace, q(a.queue), a.key])
    },
    scanRecords: async (s) => {
      const { rows } = await db.query<{ key: string; sort: string; body: string }>(
        `SELECT key, sort, body FROM side_records
         WHERE kind = $1 AND namespace = $2 AND queue = $3 AND ($4::text IS NULL OR key > $4) AND ($5::bigint IS NULL OR sort <= $5)
         ORDER BY ${s.order === 'sort' ? 'sort, key' : 'key'} LIMIT $6`,
        [s.kind, s.namespace, q(s.queue), s.afterKey ?? null, s.sortAtMost ?? null, s.limit ?? null],
      )
      return rows.map((r) => ({ key: r.key, sort: Number(r.sort), body: r.body }))
    },
  }
}

export function pgStore() {
  let pool: Pool | undefined
  return createStore({
    capabilities: { durable: true, shared: true },
    open: async () => {
      pool ??= newPool()
      await pool.query('SELECT 1 FROM jobs, side_records, counters LIMIT 0') // fails here if a table is missing
    },
    close: async () => {
      await pool?.end()
      pool = undefined
    },
    transact: async (lock, fn) => {
      const client = await pool!.connect()
      let broken = false
      try {
        await client.query('BEGIN')
        // One at a time per lock. The clock lock (namespace '') reads no data, so it takes no lock.
        // A waiting call holds its pool connection until it gets the lock.
        if (lock.namespace !== '') await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`${lock.namespace}|${q(lock.queue)}`])
        const result = await fn(operations(client))
        await client.query('COMMIT')
        return result
      } catch (err) {
        // A connection whose ROLLBACK failed is in an unknown state: discard it instead of reusing it.
        await client.query('ROLLBACK').catch(() => (broken = true))
        throw err
      } finally {
        client.release(broken)
      }
    },
  })
}
```

Each call that waits for the advisory lock holds a pool connection while it waits. Size the pool for the number of calls that can run at once on your busiest queue, plus the other queues.

The `StoreTx` operations:

| Operation | What it does | SQL |
|---|---|---|
| `now` | The database clock in integer milliseconds. It never goes backwards. | `SELECT clock_timestamp()` |
| `getJob` | One job by id, or undefined. | `SELECT body FROM jobs WHERE ... AND id = $3` |
| `putJob` | Create or replace a job, keyed by its id. | `INSERT ... ON CONFLICT (namespace, queue, id) DO UPDATE` |
| `deleteJob` | Delete a job. A missing job is not an error. | `DELETE FROM jobs WHERE ... AND id = $3` |
| `scanJobs` | The jobs of a queue that match a `JobScan`: filtered, ordered, then paged by `offset` and `limit`. | `SELECT body FROM jobs WHERE ... ORDER BY ... LIMIT ... OFFSET ...` |
| `countJobs` | Optional. How many jobs match a `JobScan`, without reading them. See [Counting jobs](#counting-jobs). | `SELECT count(*) FROM jobs WHERE ...` |
| `scanRetention` | Optional. The finished jobs a cleanup pass may delete, oldest first. See [Finding the jobs to clean](#finding-the-jobs-to-clean). | `SELECT body FROM jobs WHERE ... ORDER BY finished_at, seq LIMIT ...` |
| `nextCounter` | Advance a queue's `seq`, `low` or `token` counter and return the new value. `seq` and `token` go up by 1, `low` down by 1. Each starts at 0 and never goes back, even after deletes. | `INSERT INTO counters ... ON CONFLICT DO UPDATE SET value = value + 1 RETURNING value` |
| `getRecord` | One side record by kind, namespace, queue and key, or undefined. | `SELECT sort, body FROM side_records WHERE ...` |
| `putRecord` | Create or replace a side record. | `INSERT ... ON CONFLICT (kind, namespace, queue, key) DO UPDATE` |
| `deleteRecord` | Delete a side record. A missing record is not an error. | `DELETE FROM side_records WHERE ...` |
| `scanRecords` | The side records of one kind, namespace and queue, after a key or up to a `sort` value, ordered by key or by `sort`, with a limit. | `SELECT key, sort, body FROM side_records WHERE ... ORDER BY key LIMIT $6` |

Side records hold everything that is not a job: schedules, workers, attempt rows, history, the namespace's format record, queue flags and tombstones. Their `body` is text the builder writes, bytes included. Store it as given and never parse it. Their `sort` is a safe integer the builder picks, such as a next run time or an expiry.

The builder copies records on the way in and out, so a backend may return the objects it keeps.

## Tables you need

Three tables. The job columns are the fields of `jobColumns(rec)`, the ones a scan filters and orders on. The full job is in `body`, reserved fields such as `tags`, `meta` and `ext` included, so a field the contract adds later needs no new column.

```sql
CREATE TABLE jobs (
  namespace          text    NOT NULL,
  queue              text    NOT NULL,
  id                 text    NOT NULL,
  state              text    NOT NULL,
  name               text,
  priority           bigint  NOT NULL,
  seq                bigint  NOT NULL,
  run_at             bigint  NOT NULL,
  started_at         bigint,
  finished_at        bigint,
  token              bigint  NOT NULL,
  lease_expires_at   bigint,
  lease_owner        text,
  claim_id           text,
  singleton_key      text,
  singleton_held     boolean NOT NULL,
  format_version     integer NOT NULL,
  dead_letter_at     bigint,
  dead_letter_reason text,
  body               text    NOT NULL,
  PRIMARY KEY (namespace, queue, id)
);
CREATE INDEX jobs_claim ON jobs (namespace, queue, state, priority DESC, seq);

CREATE TABLE side_records (
  kind      text NOT NULL,
  namespace text NOT NULL,
  queue     text NOT NULL,              -- '' for a namespace-wide record
  key       text COLLATE "C" NOT NULL,  -- code point order; see below
  sort      bigint NOT NULL,
  body      text NOT NULL,
  PRIMARY KEY (kind, namespace, queue, key)
);
CREATE INDEX side_records_sort ON side_records (kind, namespace, queue, sort);

CREATE TABLE counters (
  namespace text   NOT NULL,
  queue     text   NOT NULL,
  name      text   NOT NULL,  -- seq, low or token
  value     bigint NOT NULL,
  PRIMARY KEY (namespace, queue, name)
);
```

- Every time, `seq`, `token` and `sort` is an integer of up to 53 bits, and may be negative: `low` counts down from 0, and a schedule with a queued tick sorts as `Number.MIN_SAFE_INTEGER` and an ended one as `Number.MAX_SAFE_INTEGER`. Use `bigint`, not `integer`.
- `node-postgres` returns `bigint` as a string, so the example converts with `Number`.
- Namespaces and queue names are never empty, so `''` is free for "no queue".
- The builder refuses U+0000 and unpaired surrogates in every string it keeps as text, so a `text` column never sees them. A text payload may hold anything, but `body` is JSON, which escapes U+0000 and lone surrogates, and byte payloads are base64 in it, so `body` is safe in a `text` column too.
- `COLLATE "C"` orders keys by code point, the order the store contract lists schedules in and the builder uses. A collation for a language orders them differently. Where your backend sorts keys in JavaScript, sort them with `compareKeys`: `<` compares UTF-16 code units, which puts a character above U+FFFF, such as an emoji, before one from U+E000 to U+FFFF.

### On MySQL

The SQL on this page is Postgres. A MySQL backend needs these changes:

- A `TEXT` column cannot be part of a key without a length. Use `VARCHAR` for the key columns, or key on a hash of the id or key and keep the full text in a column of its own. With a hash key, check the stored text on read, so a collision throws instead of overwriting.
- There is no `RETURNING`. In `nextCounter`, run the upsert, then `SELECT value` in the same transaction. The queue lock keeps the two steps together.
- Take the lock with `GET_LOCK`. Lock names are at most 64 characters, so use a hash of the lock key. A `GET_LOCK` lock outlives `COMMIT`, so call `RELEASE_LOCK` after the commit or rollback, or the next call on that pooled connection still holds it. It also never expires: a holder that hangs with its connection open blocks the queue until that connection closes.
- MySQL starts transactions in REPEATABLE READ. Run `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` before each `START TRANSACTION` (see rule 2 below).
- Read the clock with `SYSDATE(3)`, the time the statement runs. `NOW(3)` is the time the statement started, which is close. Neither is the transaction's start, so a call that waited for the lock never reads a time from before it got it.

## The rules your transact must keep

`transact(lock, fn)` runs `fn` as one unit. The lock is `{ namespace, queue }`. Each store call is one transaction under its queue's lock. The worker registry and the format record are per namespace, so their calls lock `{ namespace, queue: null }`. `Store.now()` uses `{ namespace: '', queue: null }`; it reads only the clock, so you need not lock anything for it.

1. **All or nothing.** When `fn` resolves, commit every write. When it throws, roll back every write and rethrow its error unchanged. `transact` may call `fn` more than once, one run after another, each time with a new `StoreTx`, as a database that retries on conflict does; only the writes of the run that commits count. An error of `fn`'s own is rolled back and rethrown unchanged, never retried; a retryable database error raised by a `StoreTx` call may be retried like a failed commit.
2. **One at a time per lock.** Two transactions with an equal lock must behave as if they ran one after the other, also across processes. In Postgres, take an advisory lock first thing, as the example does. Write the null queue as `''`: in SQL, `'a' || NULL` is `NULL`.

   ```sql
   -- $1 is namespace || '|' || queue
   SELECT pg_advisory_xact_lock(hashtext($1));
   ```

   An advisory lock needs no row, so it also holds for a queue that has no data yet. If you lock a row per lock with `SELECT ... FOR UPDATE` instead, create the row first. `FOR UPDATE` locks only rows that exist, so the first calls on a new queue would lock nothing and could race.

   ```sql
   CREATE TABLE sureq_locks (key text PRIMARY KEY);

   -- each call: $1 is the same lock key as above
   INSERT INTO sureq_locks VALUES ($1) ON CONFLICT DO NOTHING;
   SELECT 1 FROM sureq_locks WHERE key = $1 FOR UPDATE;
   ```

   Use READ COMMITTED. Each statement then sees every commit made before it, including the previous lock holder's. Under REPEATABLE READ the snapshot is taken by the lock statement itself, before the lock is granted, so the transaction's reads miss the previous holder's writes. The builder never touches a queue's rows without that queue's lock, so the lock is what keeps calls apart.
3. **Strong reads.** A read sees every committed write and the transaction's own earlier writes. Read from the primary, never from a replica.
4. **The database clock in `now`.** Read the database's own clock, never this process's. In Postgres use `clock_timestamp()`, not `now()`: `now()` is the time the transaction began, which can be before it got the lock, so it can go backwards from one call to the next. If your database clock can step back, keep the last value in a row and return the larger one. Keep one such row per lock: one row shared by every queue makes all their transactions conflict on it. If your database has no clock, see [The clock](07-key-value-store.md#the-clock).
5. **Durable commits**, if you declare `durable`: a commit is on disk before `transact` resolves (Postgres with `synchronous_commit` on).

### Reads that do not wait

Without more, every call runs in `transact`, so a `get` waits for the claim before it. `read(lock, fn)` is an optional function of the backend, beside `transact`. The builder runs the calls that only read in it: `get`, `list`, `counts`, `stats`, `isPaused`, and the reads of attempts, schedules and workers.

- Do not take the lock. `fn` never writes, so a read-only transaction is safest.
- All reads of one `fn` must see the same committed state, with every write whose `transact` resolved before the call. In Postgres, use `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` on the primary.
- These calls then leave due delayed jobs stored as delayed, and show them as waiting. The next writing call moves them.

## Starting with matchJobs

`matchJobs(records, scan)` is the reference answer to a `JobScan`. Load a queue's jobs and pass them to `matchJobs`, and your store keeps every rule. Each scan then reads the whole queue, so do not stop there. The suite's largest test claims 500 jobs per iteration, 100,000 at the default 200 iterations, and a whole-queue scan cannot finish it in time. While you work, run the suite with `iterations: 20`. With only `state` and `runAtAtMost` in SQL, it passes at `iterations: 20`. With every field of the table below in SQL, it passes the full suite at the default 200.

Moving filters into SQL makes claims, gets and lists read only the jobs they need. `stats` and `counts` need [`countJobs`](#counting-jobs) as well.

Move the filters into `scanJobs` one at a time, and run the suite after each step. A filter can move into SQL when SQL applies it exactly as `matchJobs` does. Keep `matchJobs` for the rest: filtering a smaller set gives the same answer.

```ts
import type { JobRecord, Scope } from '@sureq/core'
import { decodeJob, matchJobs, type JobScan } from '@sureq/store-builder'

declare const db: { query<R = never>(sql: string, params?: unknown[]): Promise<{ rows: R[] }> }

// Step one: the state and the due time move into SQL; matchJobs still orders and pages.
export async function scanJobs(scope: Scope, scan: JobScan): Promise<JobRecord[]> {
  const { rows } = await db.query<{ body: string }>(
    `SELECT body FROM jobs WHERE namespace = $1 AND queue = $2 AND ($3::text IS NULL OR state = $3) AND ($4::bigint IS NULL OR run_at <= $4)`,
    [scope.namespace, scope.queue, scan.state ?? null, scan.runAtAtMost ?? null],
  )
  return matchJobs(rows.map((r) => decodeJob(r.body)), scan)
}
```

Move `order`, `offset` and `limit` last, all together, once every filter is in SQL. The rules `matchJobs` follows:

| `JobScan` field | SQL |
|---|---|
| `state` | `state = $1` |
| `names` | `name = ANY($1)`, and `name IS NULL` when the list holds `null` |
| `holdsKey` | `singleton_held AND singleton_key = $1` |
| `runAtAtMost` | `run_at <= $1` |
| `leaseExpiresAtAtMost` | `lease_expires_at <= $1` (no lease never matches) |
| `claim` | `lease_owner = $1 AND claim_id = $2` |
| `formatAtMost` | `format_version <= $1` |
| `deadLetter` | `dead_letter_at IS NOT NULL`, plus `dead_letter_reason = $1` and `dead_letter_at <= $2` when given |
| `order: { by: 'queue', dir: 'fifo' }` | `ORDER BY priority DESC, seq ASC` (`lifo`: `seq DESC`) |
| `order: { by: 'runAt', dir: 'asc' }`, and the other fields | `ORDER BY run_at ASC NULLS FIRST, seq ASC`. A missing value sorts lowest: `NULLS FIRST` for `asc`, `NULLS LAST` for `desc`. Ties go by `seq` in the same direction. |
| no `order` | `ORDER BY seq ASC` |
| `offset`, `limit` | `OFFSET $1 LIMIT $2`, after the order |

Postgres puts nulls last in ascending order by default, so write `NULLS FIRST` yourself.

### Counting jobs

`countJobs(scope, scan)` is optional and returns how many jobs match, the length `scanJobs` would have. The builder calls it with `state`, and for dead letters with `state` and `deadLetter: {}`; it never passes `order`, `offset` or `limit`.

```ts
import type { Scope } from '@sureq/core'
import type { JobScan } from '@sureq/store-builder'

declare const db: { query<R = never>(sql: string, params?: unknown[]): Promise<{ rows: R[] }> }

export async function countJobs(scope: Scope, scan: JobScan): Promise<number> {
  const { rows } = await db.query<{ n: string }>(
    `SELECT count(*) AS n FROM jobs WHERE namespace = $1 AND queue = $2 AND ($3::text IS NULL OR state = $3) AND (NOT $4::boolean OR dead_letter_at IS NOT NULL)`,
    [scope.namespace, scope.queue, scan.state ?? null, scan.deadLetter !== undefined],
  )
  return Number(rows[0]!.n)
}
```

A count over an index still walks the matching entries. For a queue that keeps tens of thousands of finished jobs, keep a total per queue and state in a table of its own, updated by triggers in the same transaction, as `@sureq/sqlite` does.

### Finding the jobs to clean

`scanRetention(scope, scan)` is optional and returns the finished jobs of `scan.state` that retention may delete, at most `scan.limit`. A job is *countable* when it has no `deadLetter`, its `uniqueWhile` is not `'retained'`, and it matches `scan.name` and `scan.excludeNames`. An unnamed job is never excluded.

| `scan.keepLast` | Which jobs | Order |
|---|---|---|
| set | The countable jobs, without the newest `keepLast` by `finishedAt` then `seq`. Of those, the ones with `finishedAt + olderThanMs <= now` (`olderThanMs` defaults to 0). | `finishedAt`, then `seq` |
| not set | Every job whose `retainUntil` is at or before `now`, whatever its name. With `olderThanMs`, also the countable jobs that have no `retainUntil` and no `keep`, once `finishedAt + olderThanMs <= now`. | `retainUntil`, or `finishedAt + olderThanMs`, then `seq` |

`retainUntil`, `keep` and `uniqueWhile` are not among the `jobColumns`, so add columns for them. In SQL it takes two indexes: one on the finish time of countable jobs, one on `retainUntil`. [`operations.ts`](https://github.com/sureq-js/sureq/blob/main/packages/sqlite/src/operations.ts) of `@sureq/sqlite` is a working example. The conformance suite's `retention` tests check it. The builder cleans the superseded records of reused ids itself, so leave them out.

## Wake-ups

Without wake-ups, an idle worker finds a new job at its next poll. With them, it starts at once. Give the backend both `subscribe` and `notify` and the built store declares the `notify` capability. The builder calls `notify(scope)` after a committed call that left a job waiting.

- `subscribe(scope, onWake)` calls `onWake` when any process notifies the scope, and resolves to an unsubscribe function.
- `notify(scope)` wakes the scope's subscribers in every process.

In Postgres, use `LISTEN` and `NOTIFY` on one channel, with the scope as the payload. Listen on a connection of its own, outside the pool.

```ts
import type { Scope } from '@sureq/core'
import type { StoreBackend } from '@sureq/store-builder'

// Stand-in for a dedicated node-postgres client that stays connected.
declare const listener: {
  query(sql: string, params?: unknown[]): Promise<unknown>
  on(event: 'notification', fn: (msg: { channel: string; payload?: string }) => void): void
}
declare const pool: { query(sql: string, params?: unknown[]): Promise<unknown> }

const wakers = new Map<string, Set<() => void>>()
const key = (scope: Scope) => `${scope.namespace}|${scope.queue}`
let listening: Promise<unknown> | undefined

listener.on('notification', (msg) => {
  if (msg.channel === 'sureq') for (const onWake of wakers.get(msg.payload ?? '') ?? []) onWake()
})

export const wakeUps: Pick<StoreBackend, 'subscribe' | 'notify'> = {
  subscribe: async (scope, onWake) => {
    await (listening ??= listener.query('LISTEN sureq'))
    const set = wakers.get(key(scope)) ?? new Set()
    wakers.set(key(scope), set.add(onWake))
    return async () => void set.delete(onWake)
  },
  notify: async (scope) => {
    await pool.query('SELECT pg_notify($1, $2)', ['sureq', key(scope)])
  },
}
```

Spread `wakeUps` into the object you pass to `createStore`. A lost wake-up costs only a poll interval, so a wake-up channel that drops messages is fine.

## Capabilities

The backend states what it can promise in `capabilities`. A left-out flag is `false`. See [Capabilities](01-store-contract.md#capabilities) for what each flag means.

| Flag | Set it when |
|---|---|
| `durable` | A commit survives a restart before `transact` resolves. |
| `shared` | Several processes use the same data at once, and `transact` keeps the one-at-a-time rule across them. |
| `skipLocked` | Leave it out. It means concurrent claims skip jobs another transaction holds, but the builder locks the whole queue for every call, so claims on one queue never run at the same time. |
| `limits` | Your database limits id length or claim size: `limits: { maxIdBytes: 255, maxClaimLimit: 1000 }`. |

The builder sets the rest. `transactions` is always `true`, because an atomic add is a rollback. `notify` is `true` only when the backend has both `subscribe` and `notify`.

A flag you declare is tested, so declaring one you do not have fails the suite.

## Running the conformance suite

A store from `createStore` runs the [conformance kit](03-conformance-kit.md) like any other store. Run it against your real database, with more than one connection, so the one-at-a-time rule is tested across processes.

```ts
import { createStore, type StoreBackend } from '@sureq/store-builder'
import { runStoreConformance } from '@sureq/store-test'

// Stand-in for your backend: one schema per call, the suite's clock when it gives one, and a way to drop the schema.
declare function myBackend(opts: { schema: string; clock?: () => number }): StoreBackend & { drop(): Promise<void> }

runStoreConformance({
  name: 'sureq-store-mydb',
  report: './conformance-report.json',
  createStore: async (ctx) => {
    const clock = ctx.clock
    const opts = { schema: ctx.scopeId, ...(clock && { clock: () => clock.now() }) }
    const backend = myBackend(opts)
    return { store: createStore(backend), reopen: async () => createStore(myBackend(opts)), cleanup: () => backend.drop() }
  },
})
```

- The suite gives a fake clock to most groups. Your `now` reads it when given. If your database clock cannot be faked, pass `realTime: true`.
- `reopen` returns a new store over the same data, as a second process would see it. The suite needs it when you declare `durable`.
- The race tests have time limits. A store from `createStore` runs one transaction per lock at a time, and each waits for the one before it to commit, so on a disk with slow fsync the suite can fail on time with every answer right. Run it on a machine with a fast disk; while you work on a slow one, use `iterations: 20`.
- Errors from your database reach a caller of the store unchanged. `Queue` and `Worker` wrap them in a `SureQError`, so only code that calls the store directly, such as your own tests, sees the driver's error.
- The backend in [Using a key-value database](07-key-value-store.md#the-backend) is complete and passes the whole suite over a small in-memory key-value store; the builder's own test backend, [`map-backend.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/tests/helpers/map-backend.ts), does the same over plain maps. Either is a working start to copy.

## When to write the full contract instead

Write the 37 methods yourself, as in [Writing your own store](02-writing-your-own.md), when:

- your database has no transaction that can read and then write. The builder cannot run on it. Redis with `WATCH`/`MULTI` has one: see [Using a key-value database](07-key-value-store.md).
- you need more throughput than one transaction at a time per queue: claims that skip locked rows, single-statement writes such as `UPDATE ... RETURNING`.
- you want your own indexes and table layout for side data, or a store other tools read directly. The builder owns the layout of side records.

The rules the builder keeps are in [`packages/store-builder/src/rules`](https://github.com/sureq-js/sureq/tree/main/packages/store-builder/src/rules), each contract method with a `SUREQ-CONTRACT:` block and `WHY:` lines. Read them before you write your own.
