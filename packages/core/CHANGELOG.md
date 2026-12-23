# Changelog

All notable changes to `@sureq/core`. From 1.0, semver applies to the public API and the stored job format: a breaking change needs a major release.
The store contract is frozen at `contractVersion` 1: within 1.x it only gains what an existing store can leave out (see "Store contract versioning" in `CONTRIBUTING.md`).
1.0.0 is the first published release;

## 1.2.1 - unreleased

**Fixed**
- Retention by count keeps up with a busy queue. A cleanup pass deleted one page (500 jobs) per count, so a worker that
  completed more than about 8 jobs a second on the default settings left finished jobs piling up without limit. A pass
  now deletes up to 10 pages per count, as it did for ages, and goes on at the next sweep when more are left.
- A batch worker no longer strands a job that was cancelled, added again under the same id and claimed again while its
  batch was still forming. When it was the batch's only job, the job stayed active with its lease renewed and its handler
  never ran.
- The memory store's retention by count now also deletes superseded records, the finished records of ids that were used
  again. It keeps the newest N of them, apart from the newest N jobs. Before, only an age deleted them, so with the
  default `completed` count a queue that reuses ids kept every old record. Dead letters stay, as before.
- `countDeadLetters()` without a `reason` takes the total from the store's `stats` instead of reading every dead letter.
  With 60 000 of them on Postgres it took seconds. With a `reason` it takes the store's new total per reason, the
  optional `deadLettersByReason` of `stats`; from a store without it, it still reads the matching dead letters.

## 1.2.0 - 2026-12-22

**Changed**
- The memory store lists schedules, and orders due schedules with the same run time, by code point, the order the
  store contract now names and Postgres `COLLATE "C"` uses. It compared keys as JavaScript strings, by UTF-16 code
  unit, which put a key with a character above U+FFFF, such as an emoji, before one from U+E000 to U+FFFF. Keys
  without such characters list as before.

## 1.1.0 - 2026-12-10

The store contract grows with fields and rules that later features and database stores need. Every new field is optional on the types a custom store builds, and `contractVersion` stays `1`: a queue run on the memory store behaves as before, and a store written against 1.0 still compiles (see the note for one request type that widens).

**Added**
- Reserved job fields `tags`, `context`, `codec`, `meta`, `ext` and `missedTicks` on `NewJob` and `JobRecord`, and `snoozeCount` on `JobRecord`. All are optional, so a record built without them still compiles; core reads a missing field as `null` (`snoozeCount` as `0`). A store that implements them keeps each unchanged, defaults it to `null`, and keeps it through claim, retry, release, sweep and redrive. `ext` is JSON, at most `EXT_MAX_BYTES` (16 KiB) once serialized; a bigger or malformed value is a `StoreRequestError`.
- Release reasons `shutdown`, `pause`, `gate`, `rate-limit`, `snooze` and `data-version`, recorded on the attempt. Only `snooze` increments `snoozeCount`; an unknown reason is a `StoreRequestError`.
- `update` can patch `dataVersion` on a waiting job.
- `pausedMs` on every request that closes an attempt (`complete`, `fail`, `release`, `cancel`, `sweep`), and optional `reason` and `pausedMs` on attempt records.
- Schedule fields `missed`, `toleranceMs`, `catchUp`, `startAt`, `endAt`, `limit`, `endedReason` and `ext`, kept unchanged by every store.
- `firstJob` on `putSchedule`: the schedule and its first job are inserted together; with `expectedRev` set it is a `StoreRequestError`.
- `FireScheduleBatchRequest`: `fireSchedule` also takes `jobs` (any number, including none), `bypassOverlap`, and `nextRunAt: null` with `endedReason` to end the schedule, even when the overlap policy skips or queues that tick (ticks already queued still fire in backlog mode, and `listDueSchedules` lists an ended schedule until they have). The result can be `advanced` (the tick moved on without a job) and reports `jobIds`. The single-job request is unchanged.
- The capability flag `listIds`. A store written before it exists may leave it out; core reads a missing flag as `false`, a present one must be a boolean, and `defineCapabilities` sets it to `false` when not given.
- `list(scope, { ids })` with the new `ListByIdsRequest` and `MAX_LIST_IDS` (1000): the current records of the ids that exist, in any state and in no promised order, for a store that declares `listIds`. `ids` holds 1 to 1000 distinct ids and nothing else is sent with it; anything else is a `StoreRequestError`. `MemoryStore` declares `listIds`.
- `job.finished(opts?)`: wait for a job's outcome from any pod, on queues and producers. It resolves with the result (`undefined` when the handler returned nothing, `null` when it returned `null`), and rejects `JobFailedError` (dead-lettered jobs too), `JobCancelledError`, or `JobNotFoundError` when no record is left or the id is now held by a later job. It settles from the stored record; events and a safety poll only trigger reads. `FinishedOptions`: `timeoutMs` (no default; a whole number from 1 to 2147483647) and `signal`; any other `timeoutMs`, or a `signal` that is not an `AbortSignal`, rejects `InvalidOptionError`. A timeout rejects `FinishedTimeoutError` and does not cancel the job; an aborted signal rejects with its reason.
- `job.on`, `job.once` and `job.off` for the events `active`, `progress`, `completed` and `failed` of one job from any pod (`JobEvent`, `JobEventName`). A job's handlers are removed after its terminal event reaches this pod. A read on registration, when the event subscription comes up and after a `resync` catches a job that already ended: its handlers get its `completed` or `failed` event once, built from the stored job, and are then removed (nothing for a cancelled job or one with no record left). The same read gives `active` handlers on a job already running its `active` event, once per attempt. Handlers match the job id only. A handler that is not a function throws `InvalidOptionError` at once. A throwing handler becomes a queue `error` event with `context.event` `job.<name>`. With `events.subscribe: false` they never run, stay until removed or closed, and one warning is logged.
- The errors `JobFailedError` (`JOB_FAILED`; `jobId`, `error`, with the stored error rebuilt as `cause`) and `FinishedTimeoutError` (`FINISHED_TIMEOUT`; `jobId`, `timeoutMs`, `state`).
- The option `events.finishedPollMs` on queues and producers (at least 250 ms). Not set: 10 s while live events are connected, else 1 s, with 20 % jitter. A producer's `events`, which took `publish`, now also accepts `pollIntervalMs` and `finishedPollMs`.
- Closing a queue or producer rejects its pending `finished()` calls with `QueueClosedError` and drops its `job.on` handlers; `finished()` and `on()` on a closed one reject or throw it.
- Core reads the jobs it waits for with `list({ ids })` when the store declares `listIds`, else with one `get` per id.
- `StoreVersionError` (`STORE_VERSION`, a `StoreError`; `found`, `minimum`), `MigrationChecksumError` (`MIGRATION_CHECKSUM`; `version`) and `MigrationLockTimeoutError` (`MIGRATION_LOCK_TIMEOUT`; `waitedMs`), and the `'schema'` record kind for `StoreFormatError`.
- `queue.cluster`: `on`, `once`, `off` and `status()` for job changes from every pod on the queue, this pod's own included (once). The events are `added`, `duplicate`, `active`, `progress`, `retrying`, `completed`, `failed`, `deadLettered`, `cancelled`, `stalled`, `paused`, `resumed` and `resync`. Each is a slim `ClusterEvent` (`eventId`, `event`, `queue`, `jobId`, `state`, `attempt`, `reason`, `progress`, `at`, `origin`) with no job data, result or error: events are hints, and `getJob` gives certainty. Repeats are dropped by `eventId` for 60 s. A `resync`, delivered only to `'*'` and `'resync'` listeners, says events may have been missed: after a reconnect, after a subscription that recovered from failed attempts, after more than 10 000 undelivered events (the oldest are dropped), and after an expired change-feed cursor. A failing cluster listener is an `error` event with `source: 'listener'` and `context.event` `'cluster.<name>'`. Types `QueueCluster`, `ClusterEvent`, `ClusterEventName`, `ClusterListener` and `ClusterStatus`.
- The queue option `events`: `publish` (default `true`), `subscribe` (`'auto'`, `true` or `false`; default `'auto'`, listening while cluster listeners exist), `pollIntervalMs` (default 2 s, at least 250 ms) and `progressThrottleMs` (default 1 s). A producer takes `events: { publish }` and publishes its adds and duplicates. `publish` is one value per store object; a queue or producer that gives another value throws `InvalidOptionError` at `events.publish`. `pollIntervalMs` is one value per store object and queue name: the first queue sets it (2 s when it leaves it out), a producer sets it only when it gives it, and once the last queue or producer on the store has closed, the next one sets it again.
- Polling: on a store with a change feed and no live events, or while its event channel has been down for longer than `pollIntervalMs`, the queue reads the change feed and reports state changes (`active`, `completed`, `failed`, `cancelled`, and `added` or `retrying`), with an empty `origin.podId`. It cannot report `progress`, `duplicate`, `stalled`, `deadLettered`, `paused` or `resumed`, and may miss short-lived states.
- Progress events: a worker publishes at most one per `progressThrottleMs` per job, and always the final value.
- Cluster event ids are `namespace:queue:jobId:rev:at:event` (`at` the write's store time in ms), so a job id removed and added again is delivered again. Repeats are dropped for 60 s among the last 100 000 ids. A polling round reads at most 20 pages, and ends early when the change feed's cursor does not move. Batch progress (`ctx.batchProgress`) never publishes. A store that declares `changeFeed` without a `changedSince` method is treated as having no change feed.
- `StoreOpenOptions.podId` may be at most 200 UTF-8 bytes; `MemoryStore.open` refuses a longer one with `StoreRequestError`. `publish` defaults to `false` (core always passes it). `MemoryStore`'s change feed leaves out progress writes.
- The health warning `CLUSTER_EVENTS_UNAVAILABLE`: the queue has cluster listeners but the store has neither live events nor a change feed. It is logged once and makes `health()` `'degraded'` while such listeners exist.
- Store contract: the optional `subscribeEvents` (with the `events` capability) and `changedSince` (with `changeFeed`), `open(opts)` with `StoreOpenOptions` (`publish`, `podId`), and the types `StoreEvent`, `StoreEventOp`, `StoreEventHandlers`, `JobChange`, `ChangedSinceRequest` and `ChangedSinceResult`. `events` is a later flag: a store that leaves it out is read as `false`. `open` may be called again; the later options apply and subscriptions stay live. `setProgress` takes `publish`, sent only to a store that declares `events`. The store contract page lists the record each write publishes.
- `MemoryStore` declares `events` and `changeFeed`: it publishes a record for each write to subscribers on the same store object, and keeps a change log of up to 10 000 entries per queue.
- `AddOptions.transaction` and `BulkOptions.transaction` (`SqlExecutor`): add a job, or every job of an `addBulk` call, inside the caller's own database transaction. A `pg` client inside `BEGIN` fits; a pool does not. The job is durable when the caller commits and gone when it rolls back. `SqlExecutor` is `{ query(text, values?): Promise<{ rows: unknown[]; rowCount: number | null }> }`, a structural type; core imports nothing from `pg`. Checks run in this order, and a refused call sends nothing to the store: option validation (the handle must be an object with a `query` function; an `addBulk` item that carries `transaction` refuses the whole call at `items[i].opts.transaction`; a merge function as `onDuplicate`, on the add or as the queue default, is refused at `onDuplicate`), then the store's `externalTransaction` flag (else `CapabilityError` with capability `'externalTransaction'`), then filter, prepare and store. A transactional add emits no local `added` or `duplicate` event, does not count in `sureq_jobs_added_total`, does not wake this pod's workers, is not held or resent by the outage gate, is not cut off by `storeCallTimeout`, and never marks the store disconnected. A rejected duplicate still throws `DuplicateJobError`. Every error it throws has `outcomeUnknown: false`.
- `InvalidTransactionError` (`INVALID_TRANSACTION`, extends `SureQError`): `reason` is `'foreign-transaction'` (the handle is on another database) or `'no-transaction'` (it is not inside a transaction).
- Capability flag `externalTransaction` is now used: a store that declares it takes `add(scope, jobs, { atomic?, transaction? })` and inserts inside the caller's transaction. `Store.add` gains the optional `transaction` field.
- Producers take `transaction` on `add` and `addBulk` too.

**Changed**
- The store contract is frozen at `contractVersion` 1 and its declarations (`Store`, `StoreCapabilities`, the request, result and record types, `SqlExecutor`, `MemoryStore`'s contract methods, the `store` option and the `transaction` options) move from beta to public. From now on a contract addition is gated by a capability flag, emulated by core, or carried in a reserved field; no required method or required flag is added before a major release, and `contractVersion` changes only in one.
- `maxAttempts`, worker `concurrency` and `maxCrashes` accept whole numbers up to 2147483647 (the signed 32-bit range `priority` already had), down from `Number.MAX_SAFE_INTEGER`; a larger value is an `InvalidOptionError`. The memory store applies the same range to the counts and versions in store requests (`priority`, `maxAttempts`, `dataVersion`, `formatVersion`, `missedTicks`, `concurrency`, `activeJobs`, `pid`, `maxCrashes`), so a value that works on it works on every store. A schedule's `version` still takes any safe integer. No realistic setting is affected: 2147483647 attempts at one a second take 68 years.
- The README states the 1.1 status.
- Ids, singleton keys and idempotency keys with U+0000 or an unpaired surrogate are an `InvalidOptionError` on `add`. A store refuses such text in any id, name, key, `tags` or `codec` entry, or `ext` key or string, with `StoreRequestError`; the memory store now does, and the conformance suite checks it.
- The sweeper refreshes the cached `stats` that `health()` reads at most every 15 s, not on every tick, so a large queue on a database store is not counted every few seconds by every pod. The `DEAD_LETTERS_HIGH` count can be up to 15 s older than the last sweep.
- A queue with cluster listeners (or `events.subscribe: true`) on a store with events can now see `ready()` reject with `StoreNotReadyError` when the store's subscription does not start, and the queue cannot fall back to polling, within `timeoutMs`. Before, `ready()` resolved once the store answered. With a change feed and a subscription that is down, `ready()` waits until polling starts, about `events.pollIntervalMs`.
- A worker's `workerId` must be at most 255 UTF-8 bytes, and it and its `labels` must not contain U+0000 or an unpaired surrogate, the rule job ids follow; anything else is an `InvalidOptionError` when the worker is created. Before, core took it and a database store refused every call of that worker, so it retried forever.
- `logger: null` and `retention: null` are an `InvalidOptionError`. Before, `null` was read as the default.
- A `backoffStrategies` name must be 1 to 64 characters, the same rule as `backoff.type`; an empty or longer name is an `InvalidOptionError`. Before, it was accepted but could never be used.
- `retention.byName.<name>.failed` set to keep none while dead letters are on is an `InvalidOptionError`, as the queue-wide `retention.failed` already was.
- The option types now refuse at compile time a bare number other than `0` in a job's `keep` (`JobKeep` takes `true`, `false`, `0`, a duration string or `{ age }`) and `delay` together with `runAt` (`AddOptions` is now `AddJobOptions & AddTiming`), which `add` already refused at run time, and schedule template data that does not match the queue's data type (`upsertSchedule<T extends D>`), which no run-time check catches. On a queue that declares job names (`Queue<D, R, Names>`) and leaves `D` as `unknown`, `add` without a `name` no longer compiles: such a job stays `waiting`, because no handler of that queue runs it. Under `exactOptionalPropertyTypes`, every top-level `QueueOptions` field, `alerts.interval`, the `alerts` rules and each `keep` outcome accept an explicit `undefined`. This is a compile-time break for some code that compiled on 1.0.x; nothing changes at run time. To migrate: `interface X extends AddOptions` becomes `extends AddJobOptions`; a wrapper parameter typed `Omit<AddOptions, …>` or `Pick<AddOptions, 'delay' | 'runAt'>` and passed on to `add` becomes `AddOptions` (or `AddJobOptions & AddTiming`); an options variable annotated with both an optional `delay` and `runAt` becomes `AddOptions`; an explicit type argument `upsertSchedule<Other>(…)` whose type is not the queue's data type, or a subtype of it, is dropped or changed to one that is; an unnamed `add` on a queue with job names gets its `name`, or the queue declares the unnamed jobs' data type as `D`.
- The package ships its `CHANGELOG.md`; before, the tarball left it out.
- A `redrive` request to a store must not repeat an id: a store refuses a repeat with `StoreRequestError`. `MemoryStore` and the store kit now do. `queue.redrive` still answers one outcome per id given, and sends each id to the store once.

**Fixed**
- The scheduler counts a store failure with an unknown outcome as an outage even when the store marks it not retryable (a full disk, for one): reported once per outage, not as a broken schedule.
- A worker `host` with U+0000 or an unpaired surrogate is an `InvalidOptionError` when the worker is created, like `workerId` and `labels`. Stores refuse such text, so before, the worker's registration failed on every heartbeat.
- `MemoryStore.obliterate` counts the superseded records of reused ids in `removed`, as Postgres does. Before, a queue where an id was added and finished three times reported 1. The conformance suite checks it.
- The memory store refuses a worker registration the way Postgres does: a queue, name or worker id over 255 UTF-8 bytes, text with U+0000 or an unpaired surrogate in a queue, name, host or label, and labels beyond core's own limits (10 labels, 1 to 64 characters each) are a `StoreRequestError`. Before, only the type was checked.
- `health()` reports `store.state` as `'closed'`, not `'connected'`, when the application closed the store itself and the store refuses the probe. `store.ok` and `ready` were already `false`.
- `ready()` waits out a retryable `StoreError` that is no outage, such as a conflict a store reports as a plain `StoreError`, trying again every 250 ms until `timeoutMs`; before, it rejected with it. The background pause-flag read drops such an error quietly, as it does an outage, instead of reporting it on `error`.
- `InvalidTransactionError` has `retryable: false` and `outcomeUnknown: false`, as the errors reference says. Before, both were `undefined`.
- `getJob`, `cancel` and `remove` refuse an empty id with `InvalidOptionError` (path `id`) before any store call. Before, the store refused it with `StoreRequestError`. `getAttempts` already threw `InvalidOptionError`; only the issue code and message changed. `redrive` names an empty id: "expected non-empty job ids".
- `upsertSchedule` with a `null` or non-object definition reports one issue, path `definition`. Before, it listed the missing cron and template.
- An error whose stack does not fit `maxErrorBytes` keeps the start of its stack, cut to fit. Before, the whole stack was dropped.
- A fire request with `jobs: undefined` is now the single form, like a request that leaves `jobs` out.
- `MemoryStore.registerWorker` keeps an existing record's `startedAt` when a worker registers again under the same id, as the contract's upsert says; everything else is still replaced. A worker whose record was purged still starts over with a new `startedAt`.
- The `retrying` event describes the attempt that failed: its job shows that attempt, `waiting` or `delayed`, and the new `runAt`, even when another slot has already claimed the job again. Before, it could show the next attempt as `active`.
- `queue.ready()` resolves only once the queue's cluster listeners hear events: the store's subscription is up, or the queue has fallen back to polling. Before, it resolved first, and the next write from another pod could go unreported. A queue without cluster listeners, a store that cannot report events, and `events: { subscribe: false }` resolve as before.

- `getJobs` and `getDeadLetters` list a job whose stored data, result or error cannot be deserialized with that field empty (`data: null`) instead of failing the whole page. Such a job is dead-lettered with a `DESERIALIZATION_FAILED` error, so it can now be listed and removed. `getJob` still throws `DeserializationError` for it.
- A queue that sets both `retention.failed` and `deadLetter.keep` no longer logs the warning that dead letters are kept until `deadLetter.keep` is set.
- `MemoryStore` stores a job that fails with `retryInMs: 0` as `waiting`, as it does for a release that is due at once, so its store event's `to` and its change-feed state match a database store's.
- `new Queue` refuses a `pollMin` above `pollMax` with `InvalidOptionError`, as it does for `reconnect`. Before, the queue was built and every `process()` threw. The default `pollMax` (5 s) counts: a queue `pollMin` above 5 s needs its own `pollMax`.

**Docs**
- `connectionState` reflects SureQ's connection to the store and does not detect a store the application closed itself; `health().store.state` does.
- Under `order: 'lifo'`, `first: true` has no effect: the newest job already runs first.
- A queue `retention` of keep none or a count is accepted with `uniqueWhile: 'retained'`; jobs that hold their id skip those rules and are kept for `retainedAge`.
- `FinishedTimeoutError.state` is the state the call last read, up to one `finishedPollMs` period old; the guide says to read the job when the current state matters.
- For a job added with `transaction`, attach `job.on` and call `job.finished()` after the transaction commits. Before the commit, core reads the job through the store's own connections, which cannot see it yet: `job.finished()` may reject `JobNotFoundError` or settle after the commit, depending on timing, and `job.on` handlers may be dropped. The transactional-enqueue guide, the skill's outbox recipe and the TSDoc of `job.on`, `job.finished`, `AddOptions.transaction` and `BulkOptions.transaction` say so.
- The TSDoc of `StoreCapabilities.externalTransaction` describes what the flag means instead of calling it reserved.

**Note:** `Job` gains the members `finished`, `on`, `once` and `off`. A `Job` object you build by hand, such as a fake in a test, needs them to type-check. The producer bundle is larger because producers carry the waiting code.

**Note:** a custom store written against 1.0 must keep the reserved fields and reject unknown request and `NewJob` fields to pass the new conformance suite. Code that builds a wrapper from `Parameters<Store['fireSchedule']>` now sees a union of the single and batch requests. `ReleaseRequest.reason`, which a store reads, widens from `'shutdown' | 'pause'` to every release reason above: an exhaustive `switch` over it in a custom store stops compiling, although core itself still sends only `shutdown` and `pause`.

**Note:** a custom store that declares `externalTransaction` must follow the rules in the store contract page and pass the new `txenqueue` conformance group; a store without the flag must refuse a `transaction` option on `add` with `StoreRequestError`.

## 1.0.3 - 2026-11-24

Fixes from an end-to-end review of 1.0.2. No stored job format or store contract changes.

**Fixed**
- A merge function (`onDuplicate: fn`) that throws makes `queue.add()` and `producer.add()` reject with `InvalidMergeResultError`, with the thrown value as its `cause`, as documented and as `addBulk` already did. Before, the raw value escaped (a bare string for `throw 'x'`), so `isSureQError` was `false`. A SureQ error thrown inside the merge function is wrapped too: read it from `cause`. An atomic `addBulk`'s `BulkAddError` now has that `InvalidMergeResultError` as its `cause`, not the raw value.
- After the store was unreachable at start-up, `ready()` could resolve while the connection was still `reconnecting`: adds failed with `STORE_UNAVAILABLE` and `health().ready` stayed `false` until the next reconnect probe, up to `reconnect.maxDelay` later. When `ready()` gets an answer from the store, the outage now ends at once and `storeReconnected` fires before `ready()` resolves.
- The registry check behind the `NO_SCHEDULER_RUNNING` warning and the `versionSkew` event runs when a queue's first worker starts, then every 60 s. Before, the first answer came 60 s after `process()`. The check counts this queue object's own running scheduler, so it does not warn while its worker is still registering, and when the first check finds no scheduler it checks again 5 s later, since other pods' workers may still be registering during a rollout.
- Event listeners may return any value: `queue.on('completed', ({ job }) => ids.push(job.id))` compiles. The listener return type of `on`, `once` and `off` (and of the exported worker `Listener` type) was `void | Promise<void>`, which rejected arrows that return a value (TS2322); it is now `unknown`. The return value is still ignored, and a returned promise that rejects is still reported as an `error` event.
- `consoleLogger()` validates its options like every other options object: an unknown `level` (such as `'warning'`) or option throws `InvalidOptionError`. Before, it was accepted and wrote every level.
- `serializeError` keeps the name of an `Error` whose `message` cannot be read (the name, else the constructor's name, with message `'[unserializable error]'`), not `NonErrorThrown`. An `Error` whose `message` is not a string keeps it as text (`42` reads `'42'`, an object as its JSON). Called from plain JavaScript without options, it uses the queue defaults instead of falling back to `'[unserializable error]'`.

**Docs**
- The filter's `operation` is the requested mode: `'replace'` even when the id is free, and an `onDuplicate` function filters the incoming data as `'add'`, then the merged result as `'merge'`.
- A retention count (`completed: n`) never removes a job finished less than `resultGrace` ago, and the cleanup pass runs at most once per worker `sweepInterval`.
- `NO_SCHEDULER_RUNNING` is raised only by pods that run a worker.
- `upsertSchedule`'s `'unchanged'` still records a higher `version`; the `Schedule` table no longer lists `createdAt` and `updatedAt` twice.
- The delays guide's example starts its clock before the delayed add, so it prints `late Reminder` on every run; the guides' outputs show the in-memory store's startup warning.

## 1.0.2 - 2026-11-22

Job data and results are stored as JSON, but their types claimed the handler got back exactly what was added: `new Queue<{ sendAt: Date }>` compiled, `job.data.sendAt.getTime()` threw on every attempt, and the job became a dead letter. No runtime behaviour, stored job format or store contract changes, except what the queue `filter` sees (below).

**Fixed**
- Job data and results are typed as read back from JSON: `job.data` is `Jsonify<D>` and `job.result` is `Jsonify<R>`, in handlers, `getJob`/`getJobs`, dead letters, events (the `completed` event's `result` too), the `filter`, the `onDuplicate` merge's arguments and a schedule's template data. A `Date` field reads as `string`, so `job.data.sendAt.getTime()` is a compile error instead of a runtime crash; `new Date(job.data.sendAt)` compiles. Objects with `toJSON()` read as what it returns; `Map` and `Set` as `{}`; typed arrays as an object of their indexes; a property that may hold a function or `undefined` as optional; `undefined` data as `null`. What `add()`, `addBulk()`, a handler's return and a merge's return accept is unchanged.
- The queue `filter` sees the data as stored, the same shape the handler and the merge get. Before, it got a `structuredClone`, so it saw a real `Date` while the handler got a string. The job stores the JSON the filter saw, so a `toJSON()` method runs once per add. Data that cannot be serialized (a `bigint`, a cycle) still reaches the filter as a frozen copy, and the add is rejected right after unless the filter rejects it first.

**Added**
- The `Jsonify<T>` type: what `T` becomes after a JSON round trip.

**Note:** code that passes `job.data` (or `job.result`) where the original type is expected no longer compiles when that type holds a `Date`, `Map`, `Set`, `toJSON` object, class instance, or a property that may be `undefined` (it reads as optional), even if it happened to work. Type that parameter as `Jsonify<D>` or `Job<D>`, or convert the field (`new Date(job.data.sendAt)`). A filter's data parameter is no longer typed `Readonly`; the data is still frozen at runtime.

## 1.0.1 - 2026-11-20

No code or behaviour changes; the stored job format and the store contract are unchanged.

**Changed**
- The npm packages list keywords, so `@sureq/core` and `@sureq/store-test` show up in npm search.
- The `@sureq/core` and `@sureq/store-test` READMEs show npm, CI, license, Node, security-policy, Snyk and docs badges; the core README states the 1.0 status and the security policy, and links the documentation site.

**Added**
- The documentation site serves [llms.txt](https://sureq-js.github.io/sureq/llms.txt), [llms-full.txt](https://sureq-js.github.io/sureq/llms-full.txt) and a plain Markdown copy of every page, for AI tools and coding agents.

## 1.0.0 - 2026-11-17

**Upgrading from 0.3**
- 0.3 and 1.0 store jobs in the same format, so pods on 0.3.x and 1.0 can share one store during a rolling deploy, and neither goes into degraded mode.
- A store adapter built for 0.3 declares contract version 2, which 1.0 refuses. Set its `contractVersion` to `STORE_CONTRACT_VERSION` (now 1) before the rollout; the contract itself did not change (see Changed).
- Releases with different major versions are never adjacent, so while both run, every pod with a running worker emits `versionSkew` (`{ workers }`) naming the other release's workers. The event is advisory and blocks nothing; it stops once every pod runs 1.0. Finish the rollout instead of leaving both releases running.

**Changed (API decisions before 1.0)**
- The store contract (`Store`, its request and result types, `STORE_CONTRACT_VERSION`, `MemoryStore`'s contract methods and the `store` option) is marked beta: experimental until 1.1, as the docs say.
- `Schedule` is its own type with the fields the docs list. It no longer exposes the store's `rev`; `createdAt` and `updatedAt` are documented.
- A bare number is refused as a job's `keep` (`keep: { completed: 1000 }` was 1000 milliseconds, while the queue `retention` reads a number as a count). Write a duration per outcome, such as `keep: { completed: '1000ms' }` or `keep: { completed: { age: 1000 } }`.

**Added**
- An agent skill, `skills/sureq`, installable with `npx skills add sureq-js/sureq --skill sureq`.
- New error class `UnsupportedRuntimeError` (`UNSUPPORTED_RUNTIME`), thrown on first use (constructing a `Queue` or `Producer`) on a runtime it does not support; importing the package does not throw. Its default message is "SureQ requires Node.js; this runtime is not supported".
- New queue option `storeCallTimeout` (default `30s`): every store call has a deadline. A call that has not answered by then fails with a retryable `StoreUnavailableError` (`outcomeUnknown` for a write) and starts reconnecting, so a hung store call no longer stalls the sweeper, a worker or an admin call for good; its late answer is ignored.
- A versioning and deprecation policy in the `@sureq/core` README: semver applies to the public API; the store contract may change in a minor release until it is declared stable; a deprecated API stays for at least one minor release before removal and is listed here.
- `SECURITY.md` (how to report a vulnerability privately) and `CONTRIBUTING.md` (setup, commands and rules).
- User documentation in the `user-docs` folder: getting started, guides, the API reference, writing a store and operations notes. The package READMEs now link to it.

**Changed**
- Only a running worker's poll loop, an active job's lease and handler timeout, a running scheduler, and a call still waiting on SureQ (an add waiting for the store or its filter, `ready()`, `health()`, `close()`) keep the process alive; every other SureQ timer is unref'd. A running scheduler now keeps the process alive until it stops.
- The built packages use Node built-ins and globals (`node:` modules, `Buffer`, `process`, `setImmediate`) only in a separate `platform-node` chunk; lint and the dist tests fail the build if any appear elsewhere.
- The types that public signatures use are now exported, type-only, so they can be named: from `@sureq/core`, `JobDefaults`, `LeaseOptions`, `PollingOptions`, `ReconnectOptions`, `TimeoutOptions`, `SerializeOptions`, `StoreErrorOptions`, `StoredBackoff`, `Jitter`, `FormatReason`, `RecordKind`, `ProducerEvent`, `Listener`, `NameData`, `NameResult` and `QueueBase` (the shared base of `Queue` and `Producer`; it cannot be constructed or extended); `@sureq/core/producer` re-exports the ones its own types use, including `QueueOptions` and the store contract's request and result types. Internal types and test-only members are no longer in the published declarations: `queue.internals`, the worker constructors, the worker's internal members, `MemoryStore`'s `faults` option, `dump()` and `unsafeMutate()`, and the `random` test seam on queue, worker and producer options. Runtime behaviour is unchanged.
- `new Queue` and `new Producer` check the store's `capabilities` as `defineCapabilities` builds them: a missing or mistyped flag or limit, or an object that is not deeply frozen, throws `InvalidOptionError` with paths under `store.capabilities`. Before, an incomplete object failed with a plain `TypeError` at the first call that read it.
- `health()` on a queue or producer whose store is not open yet opens it first, within the same `timeoutMs`, so the first readiness probe reports the real state. Before, a fresh queue reported `ready: false`, `status: 'degraded'` and `STORE_RECONNECTING` until its first store call.
- A job whose stored data, result or error is not valid JSON now raises `DeserializationError` (`DESERIALIZATION_FAILED`), which was declared but never thrown. A worker fails such a job for good without running the handler, and runs the other jobs it claimed with it; a batch worker leaves it out of the batch. Before, the worker reported `InternalError` "worker claim failed" and every job of that claim stayed active until its lease ran out, again on each retry. Reads throw it instead of a `SyntaxError` that could quote the stored text.
- The default `shutdownTimeout` is 25 s (was 30 s), so a default `close()` (about 28 s with `shutdownAbortGrace` and the releases) fits Kubernetes' default 30 s grace period. Set `shutdownTimeout: '30s'` to keep the old wait.
- **Breaking:** `Worker.running` is renamed `inFlight`. It counts concurrency slots in use (a batch takes one), not jobs, and the old name was easy to confuse with `isRunning()`. Replace `worker.running` with `worker.inFlight`.
- **Breaking (store contract):** `STORE_CONTRACT_VERSION` is 1 (was 2) and `SUPPORTED_CONTRACT_VERSIONS` is `[1, 1]` (was `[2, 2]`). No earlier version was published, so the first public contract is numbered 1. The contract itself did not change. A store that declares 2 is refused with `StoreContractVersionError`; set its `contractVersion` to `STORE_CONTRACT_VERSION`.
- `queue.formatVersion` and `producer.formatVersion` are typed `number` (were the literal `1`), `STORE_CONTRACT_VERSION` is typed `number` (was the literal `2`), `SUPPORTED_CONTRACT_VERSIONS` is typed `readonly [number, number]` (was `readonly [2, 2]`), and `@sureq/store-test`'s `SUITE_VERSION` is typed `string` (was `'1'`). A later version no longer changes these types.
- `runStoreConformance` throws `InvalidOptionError` for a `groups` entry that is not a group, with the closest group name as the suggestion. Before, a misspelt name such as `'stres'` quietly ran nothing extra.
- **Store contract:** a repeated `complete`, `fail` or `release` answers from the earlier job's tombstone even after a new job took its id (removed and added again, or superseded by a new add); before, it answered `not-active`, and a worker whose first answer was lost reported an unconfirmed outcome. A finished job superseded by a new add now leaves a tombstone. A new conformance test checks it; the store template does it.
- `reconnect.maxDelay` above 2^31 - 1 ms (about 24.8 days) throws `InvalidOptionError`, and the probe wait is capped there. Before, such a delay made Node fire the probe after 1 ms, so probes ran without pause and never reconnected.

**Removed**
- The `@sureq/memory` package. It only re-exported `MemoryStore`, which `@sureq/core` exports and uses by default; import `MemoryStore` from `@sureq/core` instead. Its conformance run, stress group included, now runs in `@sureq/store-test`.
- The queue and producer option `logPayloads`. No log line SureQ writes carries job data, so it did nothing but log a warning; passing it now throws `InvalidOptionError` (`unknown option`). To log job data, log it from the job events.

**Fixed**
- A batch worker holding a job whose stored data is not valid JSON no longer crashes the process when that job's lease is lost: the `leaseLost` event's job is built without its unreadable data.
- A claimed job whose stored error is not valid JSON is failed for good with `DeserializationError`, like one with unreadable data. Before, it stayed `active` with a renewed lease and the jobs claimed with it never started (a batch worker also lost a slot).
- A job with unreadable data deleted as it fails (no dead letter, `retention.failed: 0`) still emits `failed`, with no internal errors.
- `close()` while buffered adds are being sent after an outage lets the add already sent settle from the store; only the adds not yet sent are refused with `QueueClosedError`. Before, a stored add could be reported as not sent.
- `pause()` and `resume()` called together on one queue or producer are sent one at a time, so this pod's pause flag ends up agreeing with the store.
- `serializeError` keeps the result within `maxErrorBytes` when `name` or `code` hold many multi-byte characters, and shortens a non-ASCII message to fit instead of emptying it.
- `addBulk` with something that is not an array throws `InvalidOptionError` instead of a `TypeError`.
- The `retrying` event's job shows `waiting`, not `delayed`, for a retry with no delay, on stores that keep a due job `delayed` until it is claimed.
- `SerializationError.cause` for a value that cannot be serialized (a circular reference or a `bigint`) is a `TypeError` with a fixed message; it no longer carries the native message, which could name the value's properties, and an error thrown by a user's `toJSON` is no longer kept as the cause either.

**Tooling**
- Every public declaration and member of `@sureq/core`, `@sureq/core/producer` and `@sureq/store-test` has a doc comment, so editors show it on hover; a hygiene test fails when the API reports list one as undocumented.
- The public API of each package entry point (`@sureq/core`, `@sureq/core/producer`, `@sureq/store-test`) is recorded in an API Extractor report under `etc/`; `npm run api:check` (run in CI) fails when the built types differ from the committed report or a report uses `any`, and `npm run api:update` rewrites the reports.
- `npm run check:licenses` (run in CI and before publishing) fails when a published package has a licence outside MIT, ISC, Apache-2.0, BSD-2-Clause and BSD-3-Clause, a runtime dependency, or a peer dependency outside `@sureq`.
- A publish workflow, run by hand only, builds and checks the packages and publishes them to the public npm registry with provenance; a prerelease version is published under the `next` dist-tag, never `latest`.
