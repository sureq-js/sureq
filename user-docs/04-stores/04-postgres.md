# Postgres

`@sureq/postgres` keeps jobs in Postgres, so they survive restarts and every pod can share one queue. Claims use `FOR UPDATE SKIP LOCKED`, leases carry fencing tokens, and every time comes from the database clock.
This page installs the store, creates its schema, and runs one queue with one worker on it.

## Install

```text
npm install @sureq/core @sureq/postgres pg
```

- Postgres 15, 16, 17 or 18. A newer major works, and the store reports it through `onWarning`. Managed Postgres such as RDS, Aurora, Cloud SQL, Azure, Neon and Supabase works too.
- Node.js 22 or newer, ESM or CommonJS.
- `pg` 8.11 or newer within major 8 is a peer dependency, so the store uses the copy your app already has.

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

### Durability and access

- **`synchronous_commit = off`.** When the server runs with it off, a write the store acknowledged can be lost if the server crashes. `open()` reports this through `onWarning` with the code `PG_SYNCHRONOUS_COMMIT_OFF`.
- **NOTIFY is not authenticated.** Wake-ups and cluster events travel on a channel per queue, and any session that can connect to the database can send on it. The `namespace` is not an access boundary: use separate databases or roles for that.
- **A stuck listener fills the notification queue.** Postgres keeps one notification queue for the database until every listening session has read it. A session that listens but does not read, for example one held in a long transaction, lets the queue fill, and then a commit that sends a notification fails.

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

The store never ends your pool and never sets session settings on its connections, so `statementTimeoutMs` does not apply to it: set the timeouts on the pool, as above. With `connectionString`, the store creates its own pool, ends it on `close()`, and sets `statement_timeout` and `idle_in_transaction_session_timeout` from `statementTimeoutMs` (default 30 s); `0` turns both off. `close()` never ends a pool you passed.

Your pool's transactions must run at `read committed`, the Postgres default. If the pool sets a stricter `default_transaction_isolation`, `open()` throws `InvalidOptionError` on `pool`: at `repeatable read` or `serializable`, concurrent claims fail with serialization errors and the queue slows down.

## Options

| Option | Default | What it does |
|---|---|---|
| `connectionString` | | Where to connect. The store creates a pool and ends it on `close()`. |
| `pool` | | A `pg` pool you own, in place of `connectionString`. |
| `schema` | `'sureq'` | The schema the migrations created. A plain name: letters, digits, `_` and `$`, not starting with a digit, at most 63 bytes. |
| `listen` | `true` | Wake-ups and cluster events through LISTEN/NOTIFY. `{ connectionString }` listens on a direct connection, which must reach the same database as the store: this is not checked. `false` turns listening off. |
| `statementTimeoutMs` | `30000` | Server-side limit of each statement on connections the store creates. It also sets `idle_in_transaction_session_timeout`. `0` turns both off. |
| `wakeCoalesceMs` | `10` | How long wake notifications are gathered into one. `0` to `60000`. |
| `applicationName` | `'sureq:<host>:<pid>'` | `application_name` of connections the store creates, as `pg_stat_activity` shows it. Cut at 63 bytes. |
| `finalsTtlMs` | `600000` | How long a finishing write stays repeatable after its job was deleted. Must exceed the longest lease; at least `60000`. |
| `onWarning` | dropped | Called with `{ code, message }` for something worth knowing that does not stop the store, such as `synchronous_commit = off`. |

## Listening, and `listen: false`

With `listen` on, the store keeps one connection open for LISTEN/NOTIFY. An idle worker hears about a new job at once instead of at its next poll, and `queue.cluster` gets events by push.

A pooler in transaction mode (PgBouncer, or the pooled URL of Supabase or Neon) does not keep a session, so it drops notifications. The store still reports `notify` mode, but nothing arrives: idle workers wait for their next poll, `job.finished()` settles only at its fallback read, and cluster events are lost. If your app goes through one:

- give the listener a direct URL with `listen: { connectionString: directUrl }`, while queries still go through the pooler; or
- set `listen: false`.

See [Behind PgBouncer](#behind-pgbouncer) for the rest of a pooled setup.

`listen: false` turns off only this store's listening:

- its workers find new jobs by polling, so a job can wait up to the worker's poll interval before it starts;
- its queues get cluster events by polling the change feed every `events.pollIntervalMs`, with the polling limits of [Cluster events](../02-guides/17-cluster-events.md#push-and-polling);
- it still sends wake-ups and publishes events when it writes, so pods that do listen still hear about its jobs.

## Behind PgBouncer

Through PgBouncer, or a host's pooled URL that runs it, set the store up like this:

```ts
import pg from 'pg'
import { PostgresStore } from '@sureq/postgres'

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL }) // the pooled URL, no `options`
const store = new PostgresStore({ pool, listen: { connectionString: process.env.DATABASE_DIRECT_URL } })
```

- **Pass your own `pool`, not `connectionString`.** With `connectionString` the store sends its timeouts and search path when each connection starts, and PgBouncer refuses settings it does not know. `open()` then fails with a `StoreError` (`08P01`) that names `pool`. For the same reason, leave `options` off the pool.
- **Set the timeouts on the runtime role.** Postgres applies them to every new server connection PgBouncer opens for that role:

  ```sql
  ALTER ROLE sureq_app SET statement_timeout = '30s';
  ALTER ROLE sureq_app SET idle_in_transaction_session_timeout = '30s';
  ```

  Server connections PgBouncer already holds keep their old settings until they close.
- **Listen on a direct URL, or set `listen: false`**, in transaction mode. See [Listening](#listening-and-listen-false). In session mode, `listen` works through the pooler.
- **Run `migrate` on a direct URL**, or through session mode. The migration lock belongs to one session. In transaction mode, `migrate` sees that its statements moved to another session, or that another run shares its session, and stops with a `StoreError` that says to use a direct or session-mode connection. The lock can stay held on PgBouncer's server connection, and later runs fail with `MigrationLockTimeoutError` until PgBouncer closes that server connection, or, if they land on that same server connection, with a `StoreError` saying another migrate holds the lock on this connection.
- **In session mode, size the pool for every client connection.** Each client connection holds a server connection, so `default_pool_size` must cover each store pool's `max`, one listener connection per store, and your app's own pools, on every pod. When it is too small, a new pod's `ready()` times out, and lease renewals wait for a connection, so jobs can run twice.

Adding jobs with `transaction` works through the pooler in both modes: the add runs inside your own transaction.

## Errors

A lost connection, or a server that is restarting, failing over or out of connection slots, is a `StoreUnavailableError`: the queue reconnects. Other passing failures are a retryable `StoreError` (`retryable: true`), and the queue stays connected: a statement that ran past `statementTimeoutMs`, a deadlock or serialization failure the store already tried again, or an idle timeout. Workers repeat their finishing writes on these by themselves. A full disk or a dropped database is a `StoreError` with `retryable: false`: `ready()` rejects at once, and a worker still repeats a finishing write that was sent.

Inside your own transaction (an add with `transaction`), a deadlock, a serialization failure, or your statement or lock timeout is a retryable `StoreError` too. Roll back and run your transaction again.

Under heavy contention on one job id, a plain `add()` can reject with a retryable `StoreError`. Add it again; an add with the same id stays safe to repeat.

## What the store adds

- [Cluster events](../02-guides/17-cluster-events.md): hear what happens to a queue's jobs on every pod.
- [Waiting for results](../02-guides/18-waiting-for-results.md): `job.finished()` resolves with a job's result from any pod.
- [Adding jobs inside your own transaction](../02-guides/19-transactional-enqueue.md): `transaction` on `add` stores the job in your own `pg` transaction.

## Next

- [Postgres migrations and permissions](05-postgres-migrations-and-permissions.md): the migration commands, the two roles and the runtime role's grants.
- [Upgrade notes](../05-operations/01-upgrade-notes.md): migrate first, then roll pods.
- [Going to production](../02-guides/16-going-to-production.md)
