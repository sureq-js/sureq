# @sureq/postgres

## 1.0.2 - 2026-12-24

**Fixed**
- Retention works again for a queue with `retention.byName` and no age for that state in its own policy. Every cleanup
  pass failed with `STORE_ERROR` (42P18), so the queue kept all its finished jobs. The first passes after the upgrade
  delete what has piled up.
- A worker gives its jobs back on shutdown or pause when the queue has `history: false`. The release failed with
  `STORE_ERROR` (42P18), so the job stayed active until its lease ran out and then counted as a crash.
- Retention by count now also deletes superseded records, the finished records of ids that were used again. It keeps the
  newest N of them, apart from the newest N jobs. Before, only an age deleted them, so with the default `completed` count
  the table grew by one row for every run of a reused id. The first passes after the upgrade delete what has piled up, a
  few thousand records per pass. Dead letters stay, as before.
- `stats` also counts dead letters per reason, so `queue.countDeadLetters({ reason })` no longer reads them all. It needs
  `@sureq/core` 1.2.1 to be used.

## 1.0.1 - 2026-12-22

**Fixed**
- A sweep no longer misses an expired job whose row another write holds for a while. The sweep skips held rows and
  tried them again for about 77 ms; on a loaded server a release or complete that judged the lease expired could hold
  the row longer, so neither it nor the sweep acted, and the job stayed active until the next sweep. After the quick
  retries the sweep now waits up to 1 s in all for the rows still held, or less when the pool's `statement_timeout` is
  shorter, and judges each row by the clock once it holds it. A row held longer, as by an open transaction of the
  application's, is still left for the next sweep; the rows that came free meanwhile are swept.

## 1.0.0 - 2026-12-10

First release of the Postgres store.

- `PostgresStore`: the whole SureQ store contract on Postgres 15 to 18, passing the full conformance suite. Claims
  are one statement with `FOR UPDATE SKIP LOCKED`; leases are fenced by tokens from a sequence that is never reset;
  every time is the database clock; due delayed jobs are claimed as they are, with no promotion step. Includes
  dead letters, retention, attempt history, schedules, the worker registry and namespace format records.
- Migrations: `migrate()` (under a lock, with `dryRun`), `status()`, `verify()` and `schemaCompat`, and the initial
  schema migration. `migrate` analyzes the tables it creates, so a fresh install's first burst of adds uses the indexes. The store itself never runs DDL, and `open()` fails on a schema it cannot run on.
- `list({ ids })`: the current records of up to 1000 ids in one statement, in any state, in no promised order (`listIds`).
- `open()` throws `InvalidOptionError` on a `pool` whose transactions do not run at `read committed`.
- The errors Postgres sends while it restarts, fails over, recovers from a crash or runs out of connection slots (`57P02`, `57P03`, `53300`, like `57P01`) are a retryable `StoreUnavailableError`, so a worker repeats its finishing write when the server is back instead of leaving the job to its lease.
- A statement timeout outside your own transaction (`57014`) or an idle timeout (`25P03`, `57P05`) is a retryable `StoreError`, so a worker repeats its finishing write instead of leaving the job active. A serialization failure or deadlock is tried 4 times, with a short random wait between tries, and then is a retryable `StoreError` too, as is a singleton key lost to concurrent writes on every try. None of them puts the queue into `reconnecting`; before, a deadlock between pods adding the same id made every pod's adds fail with "store is reconnecting" for a while. Docs: the Postgres page has an Errors section, which says a plain `add()` can reject with a retryable `StoreError` under heavy contention on one id.
- A full disk (`53100`) or a dropped database (`57P04`) is a `StoreError` that is not retryable, so `ready()` rejects at once instead of waiting out its timeout. A write that was sent keeps `outcomeUnknown: true`, so a worker still repeats its finishing write.
- `registerWorker` and `listWorkers` refuse a queue or name over 255 UTF-8 bytes, text with U+0000 or an unpaired surrogate in a queue, name, host or label, and labels beyond core's limits (10 labels, 1 to 64 characters each) with `StoreRequestError`. Before, Postgres refused such text on every call and the worker retried.
- Adds of the same id from many pods, while a worker finishes jobs under that id, no longer deadlock: both add paths lock the queue row, then the rows they meet by `seq`, before inserting. Before, the one-statement add inserted the new row first and then waited on the old one, so the server broke tens of deadlocks a second.
- A stored value with an unknown kind byte (a damaged or hand-edited row) is read back as bytes instead of failing the read, so core fails only that job, for good with `DESERIALIZATION_FAILED`. Before, it failed every claim that picked it up, and the jobs claimed with it became poison pills without running.
- Docs: the "Run a queue" example waits for its job before it closes, so it prints the job's line.
- A pooler that refuses the store's connection settings (PgBouncer's `unsupported startup parameter`, `08P01`) fails `open()` at once with a non-retryable `StoreError` that says to pass your own `pool`. Before, it read as an outage, and `ready()` gave up after 30 s without saying why.
- Docs: a "Behind PgBouncer" section, checked against PgBouncer 1.26 in transaction and session mode: your own `pool`, timeouts on the runtime role, `listen` on a direct URL, `migrate` on a direct URL, and pool size in session mode. The migrations page says to give `--url` a direct connection.
- A namespace, queue name, worker id or claim id over 255 UTF-8 bytes, or text with U+0000 or an unpaired surrogate in any of them or in a claim's job names, is refused with a `StoreRequestError` before it reaches SQL. Before, a long queue name failed every write with a non-retryable driver error, and two names that differed only in a lone surrogate read the same rows.
- Stricter options: `schema` must be a plain identifier (letters, digits, `_`, `$`; a quote, space or newline is refused), `wakeCoalesceMs` is at most 60 000, `finalsTtlMs` at least 60 000, and `null` for `statementTimeoutMs`, `wakeCoalesceMs`, `finalsTtlMs`, `schema` or `applicationName` is refused instead of meaning the default. An `applicationName` over 63 bytes is cut on a character boundary. The test-only `clock` is no longer in the public options type.
- `clean` checks its age and `keepLast` rules again once it holds each row's lock, so a job finished again while the clean ran (now inside the age, or among the newest `keepLast`) is kept. Before, only `retainExpired` did.
- The `sureq-postgres` bin: `migrate` (with `--dry-run`), `status` and `print`.
- `migrate`, `status`, `verify` and `printSql` throw `InvalidOptionError` on an unknown option, a `null`, or a value of the wrong type, before anything connects. Before, `dryRun: null` or `dryRun: 0` ran the real migration, `schema: null` migrated the default schema, and `schema: true` threw a raw `TypeError`. `open()` refuses a `publish` that is not a boolean with `StoreRequestError` (before, `publish: 'yes'` published nothing), and the constructor refuses an `applicationName` with U+0000 (before, `open()` failed with `StoreUnavailableError`).
- The package ships its `CHANGELOG.md`.
- `@types/pg` is a peer dependency: the store's type declarations use `pg`'s `Pool`, so a TypeScript project without it failed with `TS7016` even when it passed only `connectionString`. npm and pnpm install it with the store.
- Changed: the `pg` peer range is `^8.11.0`, not `>=8.11`. The store reads pg-pool internals and exact pg messages, so a new major is not accepted until it is checked.
- `migrate` stops with a `StoreError` that says to run migrate on a direct or session-mode connection when its statements leave the session that holds the migration lock, or when another run holds the lock on the same session, as through a pooler in transaction mode. It discards its own connection; the pooler's server connection can still hold the lock until the pooler closes it. Before, runs started together through PgBouncer in transaction mode failed with constraint errors.
- `schemaCompat.supportedMax` equals `writes`, so a build opens the schema its own migrations write, a breaking one included. Before, it was fixed at 1.
- A migration file must carry `-- sureq:additive` or `-- sureq:breaking`; one with neither is refused instead of read as additive. A `-- sureq:no-transaction` file with dollar quotes (`$$` or `$tag$`) is refused, since its statements are split at each `;` that ends a line.
- `migrate`, `status`, `verify`, `print` and the `--schema` flag refuse a schema name that is not a plain identifier, the same rule the store applies, so you can no longer migrate a schema the store cannot open. A schema name an earlier build accepted, such as one with a hyphen, is now refused: rename the schema.
- Docs: a getting-started page, a migrations and permissions page with the runtime role's exact `GRANT` script
  (a test runs the store under a role granted exactly that script), and the README links to them. The README now says
  the first `migrate` (and the SQL from `print`) needs `CREATE` on the database even when the schema exists, and later
  runs need only ownership of the schema or `CREATE` on it. It states the 1.0 status: within 1.x every migration is
  additive. The migrations page says what `schemaCompat` holds, and its `supportedMax` is documented as the newest
  schema version the build knows, with a newer additive schema still accepted.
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
  so a record goes out only when the write commits. The channel is named from the schema, namespace and queue, so two
  installs in different schemas of one database never hear each other's records or wake-ups. A record names the job, op, states, revision, attempt, pod and
  worker, never job data, a result or an error; a progress value that would reach 8000 bytes is left out.
  `subscribeEvents` runs over the listener connection the wake-ups use, and reports a gap when it reconnects.
  `changedSince` reads `jobs_changed`, an index on each job's last change time and id, with an opaque cursor that
  never expires. With `listen: false` the store's queues get cluster events by polling, and it still publishes.
  `open` refuses a `podId` over 200 UTF-8 bytes. A listener that stops reading fills the server's notification queue,
  and then every write that notifies fails at commit: the README says how to watch `pg_notification_queue_usage()`.
- Adds inside your transaction: the store declares `externalTransaction`, and `add`/`addBulk` with `transaction` (a
  `pg` client or pool client that already began a transaction) run under the savepoint `sureq_add` on that handle. The
  job, its event records and its wake-up commit or roll back with your transaction; SureQ never begins, commits or
  rolls back it and sets nothing on the connection. Adds on one handle run one at a time. The first add on a handle
  checks it sees the store's schema on the store's database (`InvalidTransactionError` `foreign-transaction`); a
  handle outside a transaction is `InvalidTransactionError` `no-transaction`, an already aborted transaction a
  `StoreError`. A failure rolls the savepoint back and leaves your transaction usable; a timeout of yours
  (`57014`, `55P03`), a serialization failure or a deadlock is a retryable `StoreError`, not retried inside your
  transaction: roll back and run your transaction again. A
  missing queue row is created on the store's own pool, so other adds to the queue do not wait on your transaction;
  when the pool has no client free within a second (your handle may be its last), or its insert waits a second on
  a lock (a row your own transaction inserted, say), it is created on your handle, and later adds on that handle
  do not go to the pool for it again. The queue row is locked `FOR KEY SHARE` until your transaction ends, so a
  pause or resume of the queue does not wait for it and an obliterate does; job rows an add meets (a duplicate id,
  an active singleton holder) stay locked `FOR UPDATE` until then. Under REPEATABLE READ or SERIALIZABLE the first
  add to a brand-new queue can fail once with a retryable `StoreError` (40001); run the transaction
  again. A job's change order is set at insert, so a transaction that commits late can be missed by the
  change-feed polling fallback after its lookback window; NOTIFY delivery and claiming are not affected.
- `obliterate` counts the superseded records it deletes, so a queue that reused one id more times than the page size can be obliterated. Before, a page that removed only superseded records threw "obliterate removed nothing and is not done". The `removed` total now includes those records.
- A redrive request that repeats an id, and schedule template options that are not JSON (a BigInt, a circular object), are refused with `StoreRequestError`. Before, the repeat got a `not-failed` outcome and the options a raw driver error.
