# Adding jobs inside your own transaction

Pass `transaction` to `add` or `addBulk` and the job is stored in your database transaction. It becomes real when you commit and never exists if you roll back. This is the transactional outbox: the row you write and the job that follows it succeed or fail together.
This page needs a store that can do it. The Postgres store can; `MemoryStore` cannot.

Before you run the example, create the store's schema once, and the `orders` table it writes to:

```sh
npx sureq-postgres migrate --url "$DATABASE_URL"
psql "$DATABASE_URL" -c 'CREATE TABLE orders (id serial PRIMARY KEY, customer_id int NOT NULL, total int NOT NULL)'
```

## Example

```ts
import { Pool } from 'pg'
import { Queue } from '@sureq/core'
import { PostgresStore } from '@sureq/postgres'

type Receipt = { orderId: number }

// One pool for your app and the store. Give it room: an add inside a transaction can need a second client.
const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 10 })
const store = new PostgresStore({ pool })
const queue = new Queue<Receipt>('receipts', { store, namespace: 'shop' })
queue.on('error', ({ error }) => console.error('queue error', error))
await queue.ready()

async function placeOrder(customerId: number, total: number): Promise<number> {
  const client = await pool.connect()
  try {
    await client.query('BEGIN')
    const { rows } = await client.query<{ id: number }>('INSERT INTO orders (customer_id, total) VALUES ($1, $2) RETURNING id', [customerId, total])
    const orderId = rows[0]!.id
    await queue.add({ orderId }, { id: `receipt:${orderId}`, transaction: client })
    await client.query('COMMIT')
    return orderId
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {})
    throw error
  } finally {
    client.release()
  }
}

console.log(await placeOrder(7, 4200))
await queue.close()
await store.close()
await pool.end()
```

`transaction` is the `pg` client that ran `BEGIN`. SureQ adds the job with that client, so it sees your uncommitted rows and your commit or rollback decides its fate. SureQ never begins, commits or rolls back your transaction, and it sends no `SET` on your connection.

In the example, a worker on any pod picks the job up after `COMMIT`. If the insert or the add throws, `ROLLBACK` removes the order and the job together.

## What the result means

- `added: true` means the job was inserted in your transaction. It is durable only when you commit.
- `job` is a snapshot of the inserted job. Until you commit, nobody else can see it.
- Attach `job.on` handlers and call `job.finished()` after the transaction commits. Before the commit they read the job through the store's own connections, which cannot see it yet: `job.finished()` may reject `JobNotFoundError` or settle after the commit, depending on timing, and `job.on` handlers may be dropped with no error. After a rollback the job never exists, and `job.finished()` rejects `JobNotFoundError`.
- A duplicate id behaves as it does outside a transaction: `'ignore'` returns the existing job with `added: false`, and `'reject'` throws `DuplicateJobError`. Either way your transaction stays usable.
- A job another open transaction is adding under the same id makes your add wait until that transaction ends, then apply the duplicate rule.

Use a fixed `id`, as the example does. If your code retries the whole transaction, the same order then makes the same job id, and the duplicate rule keeps it from running twice.

## Timing

- `delay` counts from the add statement, not from the start of your transaction. A delayed job whose time passed before you committed runs at once.
- The job is claimable only after commit. Its change events and wake-ups go out at commit too, and none go out after a rollback.
- A transactional add emits no local `added` or `duplicate` event on this queue, does not count in `sureq_jobs_added_total`, and does not wake this pod's workers by itself. Other pods, and this one, see the job through [cluster events](17-cluster-events.md) or the next poll after the commit.

## What is refused

| Call | Result |
|---|---|
| A store that does not declare `externalTransaction` (`MemoryStore`) | `CapabilityError` with `capability: 'externalTransaction'`. Nothing is sent to the store. |
| A `transaction` that is not an object with a `query` function | `InvalidOptionError`. |
| `onDuplicate` as a function, on the add or as the queue's default | `InvalidOptionError` at `onDuplicate`. A merge runs on the store's own connections, outside your transaction, so it cannot be part of it. |
| A handle on a different database, or one that does not see the SureQ schema | `InvalidTransactionError` with `reason: 'foreign-transaction'`. |
| A handle not inside a transaction, such as a `Pool` | `InvalidTransactionError` with `reason: 'no-transaction'`. Each query on a pool is its own transaction, so nothing would hold the job. |
| An `addBulk` item that carries its own `transaction` | `InvalidOptionError` at `items[i].opts.transaction`, and the whole call is refused. Give `transaction` once, in the second argument. |
| A transaction your own error already aborted | `StoreError`. Roll back and start again. |

`addBulk` takes the option for the whole call: `queue.addBulk(items, { transaction: client })`. With `atomic: true`, one refused input still refuses the whole call.

Every error from a transactional add has `outcomeUnknown: false`. If the connection is lost, Postgres aborts your transaction, so the job can never commit.

## One add at a time per handle

Adds on one client run one after another. Each runs inside a savepoint (`SAVEPOINT sureq_add`) that is released when the add works and rolled back when it fails, so a failed add leaves your transaction usable.

Do not send your own queries on the client while an add is in flight. They can land inside the savepoint, and if the add fails they are undone with it. Always `await` the add before the next statement.

SureQ knows a connection by the handle object you pass, not by the connection behind it. Pass the same object for every add on one connection: the `pg` client itself, or one wrapper you create once per transaction. A new wrapper on every call, such as `{ query: (text, values) => trx.raw(text, values) }` written inline for Knex or Kysely, looks like a new connection each time. The adds are then not run one at a time, so two adds awaited together can undo each other's work, and the handle is checked again on every add.

## Timeouts and isolation

- Your `statement_timeout` and `lock_timeout` apply to the add. SureQ's `storeCallTimeout` does not cut it off. A timeout rolls the savepoint back, leaves your transaction usable, and surfaces as a retryable `StoreError`. A deadlock (`40P01`) or serialization failure (`40001`) also surfaces as a retryable `StoreError`, but your transaction cannot go on after it. On any of these, the safe move is the same: roll back and run your whole transaction again. None of them is a `StoreUnavailableError`; the queue stays connected.
- A transactional add is not held or resent while the store is unreachable, and it never marks the store disconnected. It either runs on your connection or fails.
- `SERIALIZABLE` and `REPEATABLE READ` work. Under them the first add to a queue that has never been used may fail once with a retryable `StoreError`; roll back and run the transaction again. A serialization failure at `COMMIT` rolls the job back with the rest of the transaction.

## Permissions and the queue's first add

The role that runs the transaction needs the same grants on the SureQ schema as the role that runs the store. A missing grant is a `StoreError` (`42501`).

The first transactional add to a new queue creates the queue's metadata row. SureQ does that on the store's own pool, in its own statement, so other adds to that queue do not wait for your transaction. It waits at most one second for a free pool client, and at most one second for a lock on the row. If neither comes in time, it creates the row inside your transaction, and other adds to that queue then wait until your transaction ends. An empty queue row stays after a rollback. This is why the pool in the example is larger than one.

## The handle check

The first time you pass a given client, SureQ checks that it can see the store's `jobs` table and that its `current_database()` is the store's. A client on another database fails with `InvalidTransactionError`. The check cannot tell two servers apart: a database with the same name on a different server passes, and the add then fails or writes where no worker looks. Take the client from the same pool, or the same connection string, as the store.

## Keep transactions short

A job added in a long transaction gets its change order when it is inserted, not when you commit. Workers and `NOTIFY` do not care, but the polling fallback of cluster events can miss a job that commits after its lookback window. See [Known limits](../05-operations/04-known-limits.md).

The locks an add takes last until your transaction ends:

- A job row the add meets stays locked until you commit or roll back: a job with the same id, or an active job holding the same `singletonKey`. A worker's renew, complete or fail on that job waits for your transaction, and a long transaction can cost a running job its lease.
- `queue.obliterate()` waits for every open transaction that added to the queue. Pausing and resuming the queue do not wait.
