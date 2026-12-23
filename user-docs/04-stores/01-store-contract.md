# Store contract

A store is where jobs live. SureQ talks to every store through one interface, `Store`, exported by `@sureq/core`. The built-in [MemoryStore](../03-reference/10-memory-store.md) implements it, and so does any store adapter for a database.

> **Frozen at `contractVersion` 1.** Within this major version the contract only gains what an existing store can leave out, and `STORE_CONTRACT_VERSION` stays `1`. See [A frozen contract](#a-frozen-contract).

You only need this page to write or check a store. To use one, pass it as the queue's `store` option.

```ts
import { MemoryStore, Queue, type Store } from '@sureq/core'

const store: Store = new MemoryStore()
const queue = new Queue('emails', { store })
```

## Contract version

| Export | Value | Meaning |
|---|---|---|
| `STORE_CONTRACT_VERSION` | `1` | The contract version this core implements. A store sets its `contractVersion` to this. |
| `SUPPORTED_CONTRACT_VERSIONS` | `[1, 1]` | The inclusive range of store versions this core accepts. |

A queue checks the store's `contractVersion` before its first `open()`. A version outside the range throws `StoreContractVersionError`, and the store is never opened.

```ts
import { STORE_CONTRACT_VERSION, SUPPORTED_CONTRACT_VERSIONS } from '@sureq/core'

console.log(STORE_CONTRACT_VERSION, SUPPORTED_CONTRACT_VERSIONS) // 1 [ 1, 1 ]
```

### A frozen contract

The contract is frozen at `contractVersion` 1. A store written against it keeps working with every later core of this major version, because a change to the contract follows these rules:

- **Only what a store can leave out is added.** A new method or request field is gated by a new capability flag (core reads a flag missing from a store's capabilities as `false`), emulated by core from existing methods, or carried in a [reserved field](#reserved-fields) that stores already keep.
- **No new required method or required flag** before the next major version.
- **`contractVersion` changes only in a major version.** Removing a method, changing what one means, or making an optional field required needs a new major core and a new contract version.
- **Stores reject unknown fields.** A request or `NewJob` field a store does not know is refused with `StoreRequestError`, never ignored, so a field core relies on cannot be dropped silently.

Each change to the contract is listed in the [core changelog](https://github.com/sureq-js/sureq/blob/main/packages/core/CHANGELOG.md), with its conformance test in `@sureq/store-test`.

### A store written before the freeze

The freeze kept `contractVersion` at 1 but added required behaviour, so a store written for the first release of the contract loads on a newer core and still has five things to add before it is conformant:

1. **Keep the reserved fields:** see [Reserved fields](#reserved-fields).
2. **Reject unknown fields** with `StoreRequestError`, in every request and in `NewJob`, before anything changes.
3. **Take the new request shapes:** the release reasons, `dataVersion` in `update`'s patch, `pausedMs` on the closers, `firstJob` on `putSchedule`, and the batch form of `fireSchedule`.
4. **Refuse bad names and text:** a queue, name or worker id over 255 UTF-8 bytes, and text with U+0000 or an unpaired surrogate, in `registerWorker` and `listWorkers` (queues, names, host, labels; at most 10 labels of 1 to 64 characters) as in every other request.
5. **Count superseded records in `obliterate`:** `removed` includes the superseded records of reused ids.

The conformance kit's `reserved` group checks the first three, and the `workers` and `admin` groups check the last two. All run for every store; the groups of the flags that now have a meaning (`events`, `changefeed`, `listids`, `txenqueue`) run only for a store that declares the flag `true`. `events` and `listIds` are new, and a store may leave them out; `changeFeed` and `externalTransaction` are flags every store already declares, which a store sets to `true` only when it implements them. [UPGRADING.md](https://github.com/sureq-js/sureq/blob/main/UPGRADING.md#the-store-contract) lists the change by release.

## The Store interface

A store has two properties, 37 methods and three optional methods. Every method is async.

Most methods take a `Scope`, `{ namespace: string; queue: string }`: one queue in one namespace. The worker registry and the format record are per namespace and take a `NamespaceScope`, `{ namespace: string }`.

### Properties

| Property | Type | Meaning |
|---|---|---|
| `contractVersion` | `number` | The contract version the store implements. |
| `capabilities` | `StoreCapabilities` | What the store can do. Build it with `defineCapabilities`. See [Capabilities](#capabilities). |

### Life cycle and clock

| Method | Returns | Does |
|---|---|---|
| `open(opts?)` | `void` | Connects and checks the schema. Calls before `open` throw `StoreRequestError`. `opts` is `StoreOpenOptions`: `publish` (only `true` publishes event records; the default is `false`, and core always passes it) and `podId` (the process name in the records it publishes). `open` may be called again: the later options apply, and subscriptions made earlier stay live. |
| `close()` | `void` | Stops serving calls. Calls after `close` throw `StoreRequestError`. Closing twice is harmless. |
| `now()` | `StoreTime` | The store's own clock, in integer epoch ms. Leases, delays and schedules all use it, never a pod's clock. |
| `subscribe?(scope, onWake)` | `() => Promise<void>` | Optional. Calls `onWake` soon after a job becomes ready. Resolves to an unsubscribe function. Only with the `notify` capability. |
| `subscribeEvents?(scope, handlers)` | `() => Promise<void>` | Optional. Delivers the scope's event records to `handlers.onEvent`, and the channel's state to `handlers.onStatus`. Resolves to an unsubscribe function. Only with the `events` capability. See [Events and the change feed](#events-and-the-change-feed). |
| `changedSince?(scope, req)` | `ChangedSinceResult` | Optional. One page of the scope's job changes after a cursor. Only with the `changeFeed` capability. See [Events and the change feed](#events-and-the-change-feed). |

### Jobs

| Method | Returns | Does |
|---|---|---|
| `add(scope, jobs, opts?)` | `AddOutcome[]` | Inserts jobs in input order under the duplicate rules. `opts.atomic`: one refused input writes nothing. `opts.transaction`: insert inside the caller's transaction (`externalTransaction` only). |
| `claim(scope, req)` | `ClaimResult` | Atomically leases up to `limit` due jobs (`waiting`, and `delayed` whose `runAt` has passed) to one worker, best first. |
| `renew(scope, req)` | `RenewResult` | Extends a lease, if the caller's token still holds it. |
| `complete(scope, req)` | `CompleteResult` | Finishes an active job with its result. Fenced by token. |
| `fail(scope, req)` | `FailResult` | Records a failed attempt: retry later, or fail for good. Fenced by token. |
| `release(scope, req)` | `ReleaseResult` | Gives a claimed job back without finishing it. Fenced by token. |
| `sweep(scope, req)` | `SweepResult` | Finds expired leases, counts a crash, and requeues or fails each job. |
| `cancel(scope, req)` | `CancelResult` | Cancels a job that has not finished. |
| `remove(scope, { id })` | `RemoveResult` | Deletes a job that is not active. |
| `update(scope, req)` | `UpdateResult` | Edits a waiting or delayed job, guarded by its revision. |
| `get(scope, id)` | `JobRecord \| null` | One job. |
| `list(scope, req)` | `JobRecord[]` | One page of jobs in one state. With `{ ids }` and the `listIds` capability: the current records of those ids that exist, in any state and in no promised order. |
| `counts(scope)` | `JobCounts` | Jobs per state, plus `blocked`. |
| `stats(scope, {})` | `StatsResult` | Counts, the oldest waiting job's due time and the dead-letter count, in one read. The optional `deadLettersByReason` splits that count by reason; without it, `countDeadLetters({ reason })` reads every matching dead letter. |
| `setProgress(scope, req)` | `SetProgressResult` | Writes an active job's progress. Fenced by token. |
| `getAttempts(scope, req)` | `GetAttemptsResult` | One page of a job's attempt records, oldest first. |

### Pause, admin and dead letters

| Method | Returns | Does |
|---|---|---|
| `setPaused(scope, paused)` | `{ changed: boolean }` | Sets or clears the queue's pause flag. |
| `isPaused(scope)` | `boolean` | Reads the pause flag. `claim` must read the same flag. |
| `clean(scope, req)` | `CleanResult` | Deletes up to `limit` jobs in one state, each with its attempt records. |
| `obliterate(scope, req)` | `ObliterateResult` | Deletes a queue's jobs, schedules and pause flag in batches. |
| `redrive(scope, req)` | `RedriveOutcome[]` | Moves failed jobs back to waiting or delayed, by id or by a dead-letter filter. |

### Schedules

| Method | Returns | Does |
|---|---|---|
| `putSchedule(scope, req)` | `PutScheduleResult` | Creates or replaces a schedule, guarded by its revision. |
| `getSchedule(scope, { key })` | `ScheduleRecord \| null` | One schedule. |
| `listSchedules(scope, req)` | `ListSchedulesResult` | One page of schedules in key order. |
| `deleteSchedule(scope, req)` | `DeleteScheduleResult` | Deletes a schedule, optionally guarded by its revision. |
| `listDueSchedules(scope, { limit })` | `ListDueSchedulesResult` | Unpaused schedules due at store time, earliest first, including an ended schedule that still holds queued ticks. |
| `fireSchedule(scope, req)` | `FireScheduleResult` | Inserts a schedule's job for its due tick and advances the schedule, in one atomic step. With `nextRunAt: null` it ends the schedule even when the overlap policy skips or queues the tick; queued ticks still fire in backlog mode. The schedule's `runCount` grows by the number of jobs the fire asked for, also those the store ignored because their id already existed. |

### Workers and format

| Method | Returns | Does |
|---|---|---|
| `registerWorker(ns, req)` | `RegisterWorkerResult` | Creates or replaces a worker's registry record. |
| `heartbeatWorker(ns, req)` | `{ ok: boolean }` | Refreshes a worker's record. `ok: false` when it is gone. |
| `unregisterWorker(ns, { workerId })` | `void` | Deletes a worker's record. |
| `listWorkers(ns, { queue? })` | `ListWorkersResult` | Worker records, optionally only those serving one queue, with store now. |
| `purgeWorkers(ns, { staleIntervals, limit })` | `{ removed: number }` | Deletes up to `limit` records not heard from for `staleIntervals` of their own heartbeat interval. `staleIntervals: 0` purges every record whose last heartbeat is before store now, so every worker not heard from this instant. |
| `ensureNamespaceMeta(ns, req)` | `EnsureNamespaceMetaResult` | Creates the namespace's format record or raises its version, refusing a version this pod cannot read. |
| `getNamespaceMeta(ns)` | `StoreMeta \| null` | The namespace's format record. |

## Reserved fields

Some fields are reserved for later features. A store keeps them without reading them: it stores each one as it is given, returns it unchanged, and defaults it when it is not given.

| Where | Fields | Default |
|---|---|---|
| `NewJob` and `JobRecord` | `tags` (`string[]`), `context`, `codec` (`string[]`), `meta`, `ext`, `missedTicks` | `null` |
| `JobRecord` | `snoozeCount`: incremented only by a `release` with reason `'snooze'` | `0` |
| Schedule records | `missed`, `toleranceMs`, `catchUp`, `startAt`, `endAt`, `limit`, `endedReason`, `ext` | `null` |

- The fields survive claim, a retrying fail, release, sweep and redrive. A `replace` writes only the reserved fields the caller set.
- `ext` is a JSON object of at most `EXT_MAX_BYTES` (16 KiB) once serialized. A bigger or malformed value is a `StoreRequestError`, and so is a malformed value of any other reserved field.
- `release` takes the reasons `'shutdown'`, `'pause'`, `'gate'`, `'rate-limit'`, `'snooze'` and `'data-version'`, and records the reason on the attempt. Any other reason is a `StoreRequestError`.

## Rules every store follows

- **One store clock.** Every time the store writes (a lease, a due time, a finish time) comes from its own clock, read inside the same atomic step. Never the caller's clock.
- **Atomic claims.** Two claimers never get the same job.
- **Fencing tokens.** Each claim issues a token larger than any before it for that job id, even across a delete and re-add. `renew`, `complete`, `fail`, `release` and `setProgress` succeed only for the current token and an unexpired lease; otherwise they return a `FencedRejection`, `{ ok: false, reason: 'superseded' | 'expired' | 'not-active' }`.
- **Repeats are safe.** A `complete`, `fail` or `release` repeated with the same token returns the first outcome with `repeated: true` and changes nothing. That holds after the job was deleted, and after a new job took its id (removed and added again, or superseded by a new add): keep the last write as a tombstone under the id, and answer a repeat from it whenever its token matches. Keep a tombstone at least as long as the longest lease a claim gives: core repeats a finishing write until that attempt's lease ends. The memory store keeps it for `finalsTtl` and the Postgres store for `finalsTtlMs` (10 minutes by default). Tokens are unique per queue, so a matching tombstone can only be that earlier job's. Any other write with the old token is refused, and the new job is never touched. A `claim` repeated with the same `claimId` returns the same jobs with `recovered: true`.
- **Unique ids.** Two adds of one id leave exactly one job.
- **Opaque payloads.** Job data, results, errors, backoff, timeout, `keep` and progress are a `Payload`, `string | Uint8Array`. The store keeps them as they are and never reads them.
- **Check first.** A malformed request throws `StoreRequestError` before anything changes. That includes text with U+0000 or an unpaired surrogate in an id, name, key, `tags` or `codec` entry, or in a key or string inside `ext`: many databases refuse the first and silently rewrite the second. Payloads are bytes to the store and are not checked. Any other failure should throw a `StoreError`; SureQ turns anything else a store throws into a retryable `StoreUnavailableError`.
- **Superseded records.** When an add reuses the id of a finished job that no longer holds it, the old record moves to the key `id#seq`, and `get`, `list`, `counts` and `claim` no longer see it. A superseded dead letter stays a dead letter: `stats` counts it and the dead-letter `list` filter returns it.

The step-by-step rules for each method, and the database operations that meet them, are in [Writing your own store](02-writing-your-own.md). The [conformance kit](03-conformance-kit.md) checks all of them.

## Capabilities

`StoreCapabilities` tells core what the store can do. Core reads it before it uses a feature.

| Flag | Meaning when `true` | Core uses it |
|---|---|---|
| `transactions` | An `add` with `atomic: true` is all or nothing. Without it, `atomic` must throw `CapabilityError`. | `addBulk` with `atomic: true` |
| `externalTransaction` | `add(scope, jobs, { transaction })` inserts inside the caller's own database transaction, on the `SqlExecutor` handle core passes through. Needs `transactions` too. Without it, a `transaction` on `add` must be refused with `StoreRequestError`; core refuses it first with `CapabilityError`. | `add` and `addBulk` with `transaction` |
| `skipLocked` | Many claimers do not block each other. | Without it, workers claim fewer jobs per call and spread their polls more. |
| `notify` | The store has `subscribe`, and a wake arrives within about two seconds of an add. | Workers wake at once instead of waiting for the next poll. |
| `durable` | An acknowledged write survives a restart. | `health().store.durable`; without it, the first `process()` logs a warning. |
| `shared` | Several store objects, even in several processes, can use one backend. | Checked by the conformance kit. |
| `events` | The store has `subscribeEvents` and publishes a record for each write. | `queue.cluster` gets events by push. |
| `changeFeed` | The store has `changedSince`. Core ignores the flag when the method is missing. | `queue.cluster` polls it when the store cannot push events, or while its push channel is down. |
| `listIds` | `list(scope, { ids })` reads the current records of up to 1000 distinct ids. A store without it is never sent `ids`. | Core reads many jobs by id with one call instead of one `get` each. |

| Limit | Default | Meaning |
|---|---|---|
| `limits.maxIdBytes` | `255` | Longest job id the store takes, in UTF-8 bytes. At least 36. |
| `limits.maxClaimLimit` | `1000` | Most jobs one `claim` may return. At least 1. |

The other flags, `ttl`, `claimConstraints`, `boundedAdd`, `flows`, `logs`, `archive`, `audit`, `metricsHistory`, `migrations`, `singleNode`, `patch`, `deadlines` and `queueRecords`, are reserved. This release does not use them; leave them `false`.

### externalTransaction

A store that declares `externalTransaction` takes `add(scope, jobs, { transaction })`, where `transaction` is a `SqlExecutor`: `{ query(text, values?): Promise<{ rows: unknown[]; rowCount: number | null }> }`. Core has already checked the handle's shape and the flag. The store must:

- insert the jobs, and write their event records, through the handle, so the caller's commit or rollback decides them. Publish wake-ups and notifications in the same transaction, so they go out only at commit;
- never begin, commit or roll back the caller's transaction, and never change its settings. Savepoints around its own work are the only transaction control it may send;
- leave the caller's transaction usable after a failed add: undo only its own work, then raise the error;
- refuse a handle that is outside a transaction or on another database with `InvalidTransactionError` (`'no-transaction'`, `'foreign-transaction'`), before it writes;
- give every error `outcomeUnknown: false`, because a lost connection aborts the caller's transaction;
- run adds on one handle one at a time.

[Writing your own store](02-writing-your-own.md#capabilities) and the [conformance kit](03-conformance-kit.md) cover the rest.

### defineCapabilities

`defineCapabilities(input)` builds a complete, deeply frozen `StoreCapabilities`. A left-out flag is `false` and a left-out limit gets its default. A value of the wrong type throws `InvalidOptionError`.

`CapabilitiesInput` is what it takes: any flag may be left out, and so may either limit.

```ts
import { defineCapabilities } from '@sureq/core'

const capabilities = defineCapabilities({ transactions: true, skipLocked: true, durable: true, limits: { maxClaimLimit: 500 } })
```

Always build `capabilities` with `defineCapabilities`. `new Queue` and `new Producer` check the store's `capabilities` the same way: an object that misses a flag or a limit, has a value of the wrong type, or is not deeply frozen throws `InvalidOptionError`, with each problem under the path `store.capabilities`.

## Request and result types

Each store method has its own request and result types, all exported from `@sureq/core` and `@sureq/core/producer`. You need them only to write a store. They are listed here by group; the fields are in the type definitions, and the comments in the [working examples](02-writing-your-own.md#working-examples) explain each one.

| Group | Types |
|---|---|
| Common | `Scope`, `NamespaceScope`, `StoreTime`, `Payload`, `JobState`, `JobCounts` |
| Jobs | `JobRecord`, `NewJob`, `AddOutcome`, `DeadLetterInfo`, `DeadLetterReason`, `StoredProgress`, `RetentionDirective`, `HistoryOption`, `ClaimHistoryOption`, `FencedRejection` |
| Claim and leases | `ClaimRequest`, `ClaimResult`, `ClaimBlocked`, `RenewRequest`, `RenewResult`, `CompleteRequest`, `CompleteResult`, `FailRequest`, `FailResult`, `ReleaseRequest`, `ReleaseReason`, `ReleaseResult`, `SetProgressRequest`, `SetProgressResult` |
| Sweep | `SweepRequest`, `SweepResult`, `SweptJob` |
| Control | `CancelRequest`, `CancelResult`, `RemoveResult`, `UpdateRequest`, `UpdateResult`, `ListRequest`, `ListByIdsRequest`, `StatsResult` |
| History | `GetAttemptsRequest`, `GetAttemptsResult`, `StoredAttempt`, `AttemptOutcome` |
| Admin and dead letters | `CleanRequest`, `CleanResult`, `CleanableState`, `ObliterateRequest`, `ObliterateResult`, `RedriveRequest`, `RedriveOutcome` |
| Schedules | `ScheduleRecord`, `NewSchedule`, `OverlapPolicy`, `PutScheduleRequest`, `PutScheduleResult`, `ListSchedulesRequest`, `ListSchedulesResult`, `DeleteScheduleRequest`, `DeleteScheduleResult`, `ListDueSchedulesResult`, `FireScheduleRequest`, `FireScheduleBatchRequest`, `FireScheduleResult` |
| Workers | `RegisterWorkerRequest`, `RegisterWorkerResult`, `HeartbeatWorkerRequest`, `WorkerRecord`, `ListWorkersResult`, `WorkerStatus` |
| Format | `EnsureNamespaceMetaRequest`, `EnsureNamespaceMetaResult`, `StoreMeta` |
| Transactions and limits | `SqlExecutor`, `MAX_LIST_IDS`, `EXT_MAX_BYTES` |
| Events and change feed | `StoreOpenOptions`, `StoreEvent`, `StoreEventOp`, `StoreEventHandlers`, `JobChange`, `ChangedSinceRequest`, `ChangedSinceResult` |

A few that shape every store:

- `AddOutcome` is `{ status: 'added', job }`, `{ status: 'duplicate', action: 'ignored' | 'replaced' | 'rejected', by, existingState, job }` or `{ status: 'not-applied' }` (an `atomic` add that another input refused).
- `ClaimResult` is `{ jobs, now, nextRunAt, paused, blocked?, recovered? }`. `nextRunAt` is the next due time, so an idle worker knows how long to sleep.
- `FailResult` is `{ ok: true, state: 'delayed' | 'failed', runAt?, now, repeated? }` or a `FencedRejection`.
- `StoreMeta` is `{ formatVersion, createdBy, lastRaisedBy, updatedAt }`: the namespace's format record, which lets pods of adjacent releases share one store.

## Events and the change feed

Both are optional. A store that has neither still works: `queue.cluster` then gets no events, and says so once. Correctness never depends on them; core uses them only to tell listeners what changed.

`events` was added after the first release. A store written before it may leave it out of its capabilities, and core reads it as `false`. `defineCapabilities` always sets it.

### Event records

With `events`, every write that changes a job (or the queue's pause flag) publishes one `StoreEvent` per changed job, after the write commits. A write that does not commit, or is refused, publishes nothing. A store object opened with `publish: false` publishes nothing.

`subscribeEvents(scope, handlers)` delivers every record of the scope, from every store object on the backend, its own included. The records of one job arrive in the order its writes committed. There is no order across jobs. `handlers.onStatus` gets `{ connected: true, gap: false }` once at the start, `{ connected: false, gap: true }` when the channel drops, and `{ connected: true, gap: true }` when it is back.

A record is `{ queue, jobId?, op, from?, to?, reason?, rev, attempt?, at, podId, workerId?, progress? }`. It never carries job data, a result, an error or a snapshot. `rev` is the job's revision after the write (the queue record's for `setPaused`); `remove` carries the revision before the delete. `attempt` is the attempt after the write. `at` is store time. `podId` is the one given to `open`.

| Write | `op` | `from` → `to` | `reason` |
|---|---|---|---|
| new job | `add` | – → `waiting`/`delayed` | – |
| add that met a holder | `add` | holder's state → holder's state | `duplicate:<action>` (`ignored`, `replaced` or `rejected`) |
| `putSchedule` that makes the first job | `add` | – → `waiting`/`delayed` | – |
| claim | `claim` | `waiting` → `active` (a due `delayed` job is reported as `waiting` too) | – |
| complete | `complete` | `active` → `completed` | – |
| fail | `fail` | `active` → `waiting`/`delayed`/`failed` | `dead-letter` when the write made a dead letter |
| release | `release` | `active` → `waiting`/`delayed` | the release reason |
| sweep, per job | `sweep` | `active` → `waiting`/`delayed`/`failed` | `dead-letter` as for fail |
| cancel | `cancel` | old → `cancelled` | – |
| remove | `remove` | old → – | – |
| update | `update` | state → state | – |
| setProgress (unless `publish: false`) | `setProgress` | `active` → `active` | – (`progress` set) |
| setPaused, only when the flag changed | `setPaused` | – | `paused` or `resumed` (no `jobId`) |
| redrive, per job | `redrive` | `failed` → `waiting`/`delayed` | – |
| fireSchedule, per inserted job | `fireSchedule` | – → `waiting`/`delayed` | – |

`workerId` is the lease owner for `claim`, `complete`, `fail`, `release` and `setProgress`, and the swept job's last owner for `sweep`. `clean`, `obliterate`, `renew` and a delayed job becoming due publish nothing. A store may leave `progress` out when it does not fit its channel.

Core sends `setProgress` a `publish` field only to a store that declares `events`, since stores refuse unknown request fields.

### The change feed

With `changeFeed`, `changedSince(scope, { cursor, limit, lookbackMs })` returns the scope's job changes in change order: `{ expired: false, changes, cursor, more }`. Each change is a `JobChange`, `{ jobId, state, attempt, rev, updatedAt }`.

- The cursor is opaque: only the store reads it. `cursor: null` starts at store now minus `lookbackMs`. Any other cursor resumes after the last change it covered, moved back by `lookbackMs`.
- `limit` is 1 to 1000. `more` is `true` when the page was full.
- Core asks with a 5 s `lookbackMs` on the first page of each round and with 0 on the pages after it, so a write that committed late is still seen.
- A store may report every change of a job, or only its latest one.
- A cursor the store can no longer resume from answers `{ expired: true }`. A malformed cursor throws `StoreRequestError`.

The conformance kit checks both with the `events` and `changefeed` groups. They run only for a store that declares the flag, so leaving them out keeps a run conformant. See [Conformance kit: gated groups](03-conformance-kit.md#gated-groups).

## Store errors

| Throw | When |
|---|---|
| `StoreRequestError` | A malformed request, or a call before `open` or after `close`. Never retried. |
| `StoreUnavailableError` | The backend cannot be reached. Retried by core. |
| `StoreError` | Any other store failure. Set `retryable` and `outcomeUnknown` honestly. |
| `CapabilityError` | A request needs a capability the store does not declare, such as `atomic` without `transactions`. |
| `QueueObliteratingError` | A write to a queue that is being obliterated. |
| `QueueNotIdleError` | `obliterate` without `force` while jobs are active. |
| `StoreFormatError` | A record in a format the caller cannot read. |

See [Errors](../03-reference/08-errors.md#store) for each class.

## Next

- [Writing your own store](02-writing-your-own.md): the walk-through, from primitives to publishing.
- [Conformance kit](03-conformance-kit.md): the test suite that checks a store against this contract.
