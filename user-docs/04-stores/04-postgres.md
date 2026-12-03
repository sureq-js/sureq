# Postgres

`@sureq/postgres` keeps jobs in Postgres, so they survive restarts and every pod can share one queue. Claims use `FOR UPDATE SKIP LOCKED`, leases carry fencing tokens, and every time comes from the database clock.
This page installs the store, creates its schema, and runs one queue with one worker on it.

## Install

```text
npm install @sureq/core @sureq/postgres pg
```

- Postgres 15, 16, 17 or 18. A newer major works, and the store reports it through `onWarning`. Managed Postgres such as RDS, Aurora, Cloud SQL, Azure, Neon and Supabase works too.
- Node.js 22 or newer, ESM or CommonJS.
- `pg` 8.11 or newer is a peer dependency, so the store uses the copy your app already has.

## Create the schema

The store never creates or changes tables. Apply the migrations once per deploy, before any pod opens a store:

```sh
npx sureq-postgres migrate --url "$DATABASE_URL"
```

- `--url` defaults to `$DATABASE_URL`, so with that set, `npx sureq-postgres migrate` is enough.
- `--schema <name>` picks another schema than `sureq`. Give the store the same `schema`.
- `npx sureq-postgres status` exits `1` while a migration is pending, which makes a deploy gate. `npx sureq-postgres print` writes the SQL for a DBA or your own migration tool, and needs no database.

Run `migrate` as a role that may create the schema, and the app as a role that may only read and write it. [Postgres migrations and permissions](05-postgres-migrations-and-permissions.md) has every command and flag, and the exact `GRANT` script for the app's role.

## Run a queue

```ts
import { Queue } from '@sureq/core'
import { PostgresStore } from '@sureq/postgres'

type Email = { to: string }

const connectionString = process.env.DATABASE_URL
if (!connectionString) throw new Error('Set DATABASE_URL')

const store = new PostgresStore({ connectionString, schema: 'sureq' })
const queue = new Queue<Email>('emails', { store })
queue.on('error', ({ error }) => console.error('queue error', error))

queue.process(async (job) => {
  console.log('sending to', job.data.to)
})

const { job } = await queue.add({ to: 'ada@example.com' })
await job.finished({ timeoutMs: 10_000 }) // here only, so the job runs before the script closes

// On shutdown: the queue first, then the store you created.
await queue.close()
await store.close()
```

When the queue starts, it opens the store. The store checks the server version and the schema version, and fails with `StoreFormatError` if the migrations have not run. See [When a pod refuses the schema](05-postgres-migrations-and-permissions.md#when-a-pod-refuses-the-schema).

Several queues, and every pod, can share one schema. Give each pod its own `PostgresStore`.

### Your own pool

Pass `pool` instead of `connectionString` to run the store on a `pg` pool you already have. Give exactly one of the two.

```ts
import pg from 'pg'
import { PostgresStore } from '@sureq/postgres'

const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL,
  max: 10,
  options: '-c statement_timeout=30000 -c idle_in_transaction_session_timeout=30000',
})
const store = new PostgresStore({ pool })

// ... queues on the store ...

await store.close()
await pool.end()
```

The store never ends your pool and never sets session settings on its connections, so `statementTimeoutMs` does not apply to it: set the timeouts on the pool, as above. With `connectionString`, the store creates its own pool, ends it on `close()`, and sets `statement_timeout` from `statementTimeoutMs` (default 30 s).

Your pool's transactions must run at `read committed`, the Postgres default. If the pool sets a stricter `default_transaction_isolation`, `open()` throws `InvalidOptionError` on `pool`: at `repeatable read` or `serializable`, concurrent claims fail with serialization errors and the queue slows down.

## Options

| Option | Default | What it does |
|---|---|---|
| `connectionString` | | Where to connect. The store creates a pool and ends it on `close()`. |
| `pool` | | A `pg` pool you own, in place of `connectionString`. |
| `schema` | `'sureq'` | The schema the migrations created. |
| `listen` | `true` | Wake-ups and cluster events through LISTEN/NOTIFY. `{ connectionString }` listens on a direct connection; `false` turns listening off. |
| `statementTimeoutMs` | `30000` | Server-side limit of each statement on connections the store creates. `0` turns it off. |
| `wakeCoalesceMs` | `10` | How long wake notifications are gathered into one. |
| `applicationName` | `'sureq:<host>:<pid>'` | `application_name` of connections the store creates, as `pg_stat_activity` shows it. |
| `finalsTtlMs` | `600000` | How long a finishing write stays repeatable after its job was deleted. Must exceed the longest lease. |
| `onWarning` | dropped | Called with `{ code, message }` for something worth knowing that does not stop the store, such as `synchronous_commit = off`. |

## Listening, and `listen: false`

With `listen` on, the store keeps one connection open for LISTEN/NOTIFY. An idle worker hears about a new job at once instead of at its next poll, and `queue.cluster` gets events by push.

A pooler in transaction mode (PgBouncer, or the pooled URL of Supabase or Neon) does not keep a session, so it drops notifications. If your app goes through one:

- give the listener a direct URL with `listen: { connectionString: directUrl }`, while queries still go through `connectionString` or `pool`; or
- set `listen: false`.

`listen: false` turns off only this store's listening:

- its workers find new jobs by polling, so a job can wait up to the worker's poll interval before it starts;
- its queues get cluster events by polling the change feed every `events.pollIntervalMs`, with the polling limits of [Cluster events](../02-guides/17-cluster-events.md#push-and-polling);
- it still sends wake-ups and publishes events when it writes, so pods that do listen still hear about its jobs.

## What the store adds

- [Cluster events](../02-guides/17-cluster-events.md): hear what happens to a queue's jobs on every pod.
- [Waiting for results](../02-guides/18-waiting-for-results.md): `job.finished()` resolves with a job's result from any pod.
- [Adding jobs inside your own transaction](../02-guides/19-transactional-enqueue.md): `transaction` on `add` stores the job in your own `pg` transaction.

## Next

- [Postgres migrations and permissions](05-postgres-migrations-and-permissions.md): the migration commands, the two roles and the runtime role's grants.
- [Upgrade notes](../05-operations/01-upgrade-notes.md): migrate first, then roll pods.
- [Going to production](../02-guides/16-going-to-production.md)
