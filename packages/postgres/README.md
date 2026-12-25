# @sureq/postgres

The official Postgres store for SureQ: durable jobs that many pods can share, claimed with `FOR UPDATE SKIP LOCKED`,
leased with fencing tokens and timed by the database clock. It passes the full SureQ store conformance suite.

**Status:** 1.0. The public API follows semver. Within 1.x every schema migration is additive, so pods of the previous
release keep working on the migrated schema.

The full documentation is in the SureQ docs:
[getting started on Postgres](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/04-postgres.md),
[migrations and permissions](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/05-postgres-migrations-and-permissions.md)
(the migration commands and the runtime role's `GRANT` script), and
[UPGRADING.md](https://github.com/sureq-js/sureq/blob/main/UPGRADING.md) for each release.

```sh
npm install @sureq/core @sureq/postgres pg
```

Postgres **15, 16, 17 or 18** (CI runs 15 and 18 on every change, 16 and 17 weekly; a newer major works and is reported
through `onWarning`). Works on managed Postgres such as RDS, Aurora, Cloud SQL, Azure, Neon and Supabase. Node 22 or
newer, ESM and CommonJS. `pg` (8.11 or newer within major 8) is a peer dependency, so the store uses the copy your app already has.

## 1. Create the schema first

The store never runs DDL. Apply the migrations once per deploy, before any pod opens a store, with the bin:

```sh
npx sureq-postgres migrate --url "$DATABASE_URL"            # creates the schema `sureq` and its tables
npx sureq-postgres migrate --url "$DATABASE_URL" --dry-run  # prints the SQL and runs nothing
npx sureq-postgres status --url "$DATABASE_URL"             # exits 1 when a migration is pending
npx sureq-postgres print > sureq.sql                        # the SQL for your own migration tool; needs no database
```

or from code, for example in a deploy step:

```ts
import { migrate } from '@sureq/postgres'

const report = await migrate({ connectionString: process.env.DATABASE_URL })
console.log('schema at version', report.current)
```

`migrate` takes a lock, so pods that start together apply each migration once. `--schema` (`schema` in code) picks
another schema than `sureq`. The first `migrate` (and the SQL from `print`) runs `CREATE SCHEMA IF NOT EXISTS`,
which needs `CREATE` on the database even when the schema exists; later runs need only ownership of the schema, or
`CREATE` on it. The role the app runs as only reads and writes the tables and uses the sequences. The exact `GRANT`
script for it is in
[migrations and permissions](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/05-postgres-migrations-and-permissions.md#grants-for-the-runtime-role).

After it creates tables, `migrate` runs `ANALYZE` on them, so the planner uses the indexes from the first job on. If
you apply the SQL from `print` with your own tool, run `ANALYZE` on the new tables afterwards: until autovacuum gets
to a table that was never analyzed, the first burst of adds can be many times slower.

## 2. Run a queue on it

```ts
import { Queue } from '@sureq/core'
import { PostgresStore } from '@sureq/postgres'

const store = new PostgresStore({ connectionString: process.env.DATABASE_URL })
const queue = new Queue<{ to: string }>('emails', { store })

queue.process(async (job) => {
  // ... send the email to job.data.to
})

await queue.add({ to: 'ada@example.com' })

// on shutdown: the queue first, then the store you created
await queue.close()
await store.close()
```

The queue opens the store, which checks the server version and the schema version and fails if the migrations have
not run. Several queues, and every pod, can share one schema.

## Options

| Option | Default | What it does |
|---|---|---|
| `connectionString` | | Where to connect. The store creates a pool, and ends it on `close()`. |
| `pool` | | A `pg` pool you own, in place of `connectionString`. The store never ends or changes it. |
| `schema` | `'sureq'` | The schema the migrations created. |
| `listen` | `true` | Wake-ups and cluster events through LISTEN/NOTIFY; see below. |
| `statementTimeoutMs` | `30000` | Server-side limit of each statement on connections the store creates; `0` turns it off. |
| `wakeCoalesceMs` | `10` | How long wake notifications are gathered into one. |
| `applicationName` | `'sureq:<host>:<pid>'` | `application_name` of connections the store creates, as `pg_stat_activity` shows it. |
| `finalsTtlMs` | `600000` | How long a finishing write stays repeatable after its job was deleted; must exceed the longest lease. |
| `onWarning` | dropped | Called with `{ code, message }` for something worth knowing that does not stop the store, such as a server newer than the newest tested major or `synchronous_commit = off`. |

### Your own pool

When you pass `pool`, the store runs on it as it is: it never sets session settings on your connections. So
`statement_timeout` and `idle_in_transaction_session_timeout` for that pool are yours to set (`statementTimeoutMs`
applies only to connections the store creates), for example:

```ts
import pg from 'pg'

const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL,
  options: '-c statement_timeout=30000 -c idle_in_transaction_session_timeout=30000',
})
const store = new PostgresStore({ pool })
```

## Wake-ups, `listen` and PgBouncer

Behind PgBouncer, pass your own `pool` instead of `connectionString`: the store sends its timeouts and search path
when each connection starts, and PgBouncer refuses them (`open()` fails with a `StoreError` that names `pool`). Set
the timeouts on the runtime role with `ALTER ROLE ... SET statement_timeout`, and run `migrate` on a direct URL. The
Postgres page of the docs has the full setup.

With `listen` on, an idle worker hears about a new job through LISTEN/NOTIFY at once instead of at its next poll.
Listening keeps one connection per store open for as long as the store runs, so it needs a direct connection to
Postgres: a pooler in transaction mode (PgBouncer, Supabase's or Neon's pooled URL) does not keep a session and drops
notifications. If your app goes through such a pooler:

- give the listener a direct URL: `listen: { connectionString: process.env.DATABASE_DIRECT_URL }`, while queries
  still go through the pooler; or
- turn listening off with `listen: false`: workers then find new jobs by polling.

`listen: false` only stops this store from listening; it still sends wake-ups when it adds jobs, so pods that do
listen are still woken by it.

## Cluster events

`queue.cluster` works on this store (see the
[cluster events guide](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/17-cluster-events.md)). Each
write that changes a job sends one notification per changed job, in the same statement or transaction, so a pod hears
of a change only once it has committed. The notification names the job, its state and the pod; it never carries job
data, a result or an error. A progress value that would make it 8000 bytes or more is left out.

- With `listen` on, events arrive by push over the listener connection the wake-ups use.
- With `listen: false`, the store does not listen, so its queues get cluster events by polling the change feed every
  `events.pollIntervalMs`, with the polling limits the guide lists. The store still publishes, so pods that listen
  hear its changes.
- While the listener connection is down for longer than `events.pollIntervalMs`, queues poll until it is back.
- Publishing costs some write throughput. Set `events: { publish: false }` on the queues of pods whose changes nobody
  listens to.

### The notification queue

With publishing on, every changed job sends one notification, and Postgres keeps each notification in its notification
queue (8 GB by default) until every session that listens on the database has read it. A session that runs `LISTEN` and
then stops reading (a hung process, a client stuck in a long transaction) holds the queue for everyone. When the queue
is full, every transaction that sends a notification fails at commit, so adds, claims and completes fail on every pod
that publishes.

- Watch `SELECT pg_notification_queue_usage()` (0 to 1) and alert well before 1. Postgres also logs a warning once the
  queue is half full, naming the process that holds it.
- Find the session that holds it with `pg_stat_activity` and end it with `pg_terminate_backend`.
- Turn publishing off (`events: { publish: false }`) on pods whose changes no pod listens to: they then send no
  notifications for events at all.

`podId` (`open`'s pod name, `applicationName` by default) may be at most 200 UTF-8 bytes; `open` refuses a longer one.

## Limits

Counts and versions are stored as `integer` columns, so they range from -2147483648 to 2147483647: `priority`,
`maxAttempts`, `maxCrashes`, `concurrency` and the stored format and data versions. Core checks the same range on
every store, so a value that works on the memory store works here too. A schedule's `version` may be any safe
integer, such as a millisecond timestamp. Do not change the column types: the store checks the range itself and
reads every column with the type the migrations created.

Namespaces, queue names, worker ids, claim ids and the job names in a claim filter may be at most 255 UTF-8 bytes, and
none may contain U+0000 or an unpaired surrogate. The store refuses them with a `StoreRequestError` before any SQL runs.

## License

MIT
