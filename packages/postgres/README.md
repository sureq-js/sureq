# @sureq/postgres

The official Postgres store for SureQ: durable jobs that many pods can share, claimed with `FOR UPDATE SKIP LOCKED`,
leased with fencing tokens and timed by the database clock. It passes the full SureQ store conformance suite.

**Status:** not published yet. The full documentation comes with the first release.

```sh
npm install @sureq/core @sureq/postgres pg
```

Postgres **15, 16, 17 or 18** (CI runs 15 and 18 on every change and 16 weekly; a newer major works and is reported
through `onWarning`). Works on managed Postgres such as RDS, Aurora, Cloud SQL, Azure, Neon and Supabase. Node 22 or
newer, ESM and CommonJS. `pg` (8.11 or newer) is a peer dependency, so the store uses the copy your app already has.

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
another schema than `sureq`. The role that migrates must be able to create the schema (or, when it exists, create in
it); the role the app runs as only reads and writes the tables and uses the sequences.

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
| `listen` | `true` | Wake-ups through LISTEN/NOTIFY; see below. |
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

With `listen` on, an idle worker hears about a new job through LISTEN/NOTIFY at once instead of at its next poll.
Listening keeps one connection per store open for as long as the store runs, so it needs a direct connection to
Postgres: a pooler in transaction mode (PgBouncer, Supabase's or Neon's pooled URL) does not keep a session and drops
notifications. If your app goes through such a pooler:

- give the listener a direct URL: `listen: { connectionString: process.env.DATABASE_DIRECT_URL }`, while queries
  still use `connectionString` or `pool`; or
- turn listening off with `listen: false`: workers then find new jobs by polling.

`listen: false` only stops this store from listening; it still sends wake-ups when it adds jobs, so pods that do
listen are still woken by it.

## License

MIT
