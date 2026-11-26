# @sureq/postgres

## Unreleased

First release of the Postgres store.

- `PostgresStore`: the whole SureQ store contract on Postgres 15 to 18, passing the full conformance suite. Claims
  are one statement with `FOR UPDATE SKIP LOCKED`; leases are fenced by tokens from a sequence that is never reset;
  every time is the database clock; due delayed jobs are claimed as they are, with no promotion step. Includes
  dead letters, retention, attempt history, schedules, the worker registry and namespace format records.
- Migrations: `migrate()` (under a lock, with `dryRun`), `status()`, `verify()` and `schemaCompat`, and the initial
  schema migration. `migrate` analyzes the tables it creates, so a fresh install's first burst of adds uses the indexes. The store itself never runs DDL, and `open()` fails on a schema it cannot run on.
- `list({ ids })`: the current records of up to 1000 ids in one statement, in any state, in no promised order (`listIds`).
- The `sureq-postgres` bin: `migrate` (with `--dry-run`), `status` and `print`.
- Wake-ups over LISTEN/NOTIFY, sent only after commit and coalesced, on one listening connection per store that
  reconnects and resyncs. `listen: { connectionString }` listens on a direct connection when queries go through a
  pooler; `listen: false` polls instead and still sends wake-ups for pods that listen.
- Options: `connectionString` or your own `pool` (which the store never changes or ends), `schema`, `listen`,
  `statementTimeoutMs`, `wakeCoalesceMs`, `applicationName`, `finalsTtlMs` and `onWarning`, which receives warnings
  such as a server newer than the newest tested major or `synchronous_commit = off`. Core has no channel for store
  warnings, so the store reports them through this option; by default they are dropped.
- `close()` waits a bounded time for the requests still queued, then ends the pool it created.
- Cluster events: the store declares `events` (unless `listen: false`) and `changeFeed`. Every write that changes a
  job sends one record per changed job with `pg_notify` on the queue's channel, in the same statement or transaction,
  so a record goes out only when the write commits. A record names the job, op, states, revision, attempt, pod and
  worker, never job data, a result or an error; a progress value that would reach 8000 bytes is left out.
  `subscribeEvents` runs over the listener connection the wake-ups use, and reports a gap when it reconnects.
  `changedSince` reads `jobs_changed`, an index on each job's last change time and id, with an opaque cursor that
  never expires. With `listen: false` the store's queues get cluster events by polling, and it still publishes.
  `open` refuses a `podId` over 200 UTF-8 bytes. A listener that stops reading fills the server's notification queue,
  and then every write that notifies fails at commit: the README says how to watch `pg_notification_queue_usage()`.
