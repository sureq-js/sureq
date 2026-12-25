# Writing your own store

This page walks you through writing a store adapter: a `Store` over your own database, so that pods in several processes share one set of jobs. You do not need to know SureQ's code. You need the [store contract](01-store-contract.md), the [working examples](#working-examples) and the [conformance kit](03-conformance-kit.md).

> **The contract is frozen at `contractVersion` 1.** Within this major version it only gains what your store can leave out, so an adapter that passes the suite keeps working with later cores. Your adapter states the `contractVersion` it implements, and core refuses a store whose version it does not support.

## Before you start

- A store is 37 methods plus the optional `subscribe`, `subscribeEvents` and `changedSince`. The list is in [The Store interface](01-store-contract.md#the-store-interface).
- Most databases do not need all 37: [Writing a store with createStore](06-create-store.md) builds the full store from 13 functions and a transaction, and [Using a key-value database](07-key-value-store.md) does the same over compare-and-set. Write the full contract when you need the speed of database-native claims.
- Required: an atomic claim, fencing tokens, a store clock and unique ids. Everything a capability flag describes is optional.
- Plan for days, not hours, for a first adapter. Most of the time goes into the atomic operations and into running the race tests against a real database.
- Stop here if your database cannot change a single record only when it still has the value you read, or cannot read its own clock inside the atomic step that writes a lease. A store that falls back to the pod's clock fails the `clock:` tests and is not conformant.

## The six primitives

Check that your database gives you these before you write code:

1. **Compare-and-set**: change a record only if it still has the value you read (a revision, a token).
2. **Claim without double-take**: two callers that pick the same waiting job must not both get it.
3. **Unique insert**: two inserts of one id leave exactly one record.
4. **A server clock** you can read in the same atomic step that writes a lease or a due time.
5. **Strong reads**: a read right after a write sees the write. No replica lag.
6. **Integers of at least 53 bits** for times, `seq`, tokens, revisions and a schedule's `definitionVersion` (a deploy may
   use a millisecond timestamp). Counts and versions need only signed 32 bits: core never sends `priority`,
   `maxAttempts`, `dataVersion`, `formatVersion`, `missedTicks`, `concurrency`, `activeJobs`, `pid` or `maxCrashes`
   outside -2147483648 to 2147483647, and the conformance suite checks that a store keeps the ends of that range.

## How each operation maps to a database

| Operation | SQL (Postgres, MySQL 8+) | Redis, Valkey | MongoDB | Key-value with compare-and-set |
|---|---|---|---|---|
| claim | `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING` | Lua over a sorted set and a hash | `findOneAndUpdate` per job with `state: waiting` in the filter | read candidates, conditional put on the revision |
| fenced write (and the repeat check on `lastFinal`) | `UPDATE ... WHERE id=? AND state='active' AND lease_token=? AND lease_expires_at > clock_timestamp()`, then check the row count | Lua: compare the token and `TIME` | `$expr` filter (`{ $expr: { $gt: ['$leaseExpiresAt', '$$NOW'] } }`) in `findOneAndUpdate`, or an update pipeline with `$cond` and `$$NOW`; check the returned document | conditional put on the revision, clock from a time authority |
| token and seq counters | a counter row, `UPDATE scope SET last_token = last_token + n RETURNING`, in the claim transaction, or a sequence (unique and increasing is enough; gaps are fine) | `INCRBY` inside the claim script | a counter document updated with `$inc` in the claim transaction | a counter item with a conditional update |
| add and unique ids | a unique index (partial for pending ids) and `INSERT ... ON CONFLICT` | `HSETNX` or Lua | a unique index and upsert | conditional put if absent |
| sweep | `UPDATE ... WHERE state='active' AND lease_expires_at <= clock_timestamp()` | Lua over an expiry sorted set | a conditional update per job | scan an expiry index, conditional put per job |
| store clock | `clock_timestamp()` or `NOW(3)` | `TIME` | `$$NOW` (inside `$expr` or an update pipeline) | needs a time authority; a store with no clock readable inside the conditional write (DynamoDB, for example) is not conformant |

## Build order

Build in this order. Each step ends with a part of the conformance suite that must pass. Run a part with your test runner's title filter, for example `vitest run -t "claim:"`.

| Step | Build | Tests that must pass |
|---|---|---|
| 1 | `open`, `close`, `now` and `capabilities` | the `contract:`, `capabilities:` and `clock:` basics |
| 2 | `add`, `get`, `list` and `counts` | the `contract:` tests for records, add, list and counts |
| 3 | duplicates and singleton keys | `dedup:`, `singleton:`, `idem:` and `merge:` |
| 4 | `claim` | `claim:` and `lease-config:` |
| 5 | `renew`, `complete`, `fail` and `release`, with one shared fence check | `lease:`, `fencing:` and `release:` |
| 6 | `sweep` | `sweep:` and `poison:` |
| 7 | `cancel`, `remove`, `update` and pause | `cancel:`, `gpause:` and the rest of `contract:` |
| 8 | optional, gated groups | `capabilities:notify`, `capabilities:transactions`, `capabilities:durable` |

The rest of the suite is in the groups `stats`, `history`, `admin`, `dlq`, `retention`, `progress`, `batch`, `workers`, `meta` and `schedule`, one per remaining area of the contract. Test titles start with the group name, with two exceptions: the `stats` group also has `age:` and `metrics:` titles, and the `schedule` group's titles start with `schedule-store:` and `schedule-fire:`. So run that group with `vitest run -t "schedule-"`.

## Atomicity checklist

One row per method: what must happen as one atomic step, and which two things must never interleave.

| Method | Must be atomic | Must not interleave |
|---|---|---|
| `open` | connect and verify the schema | a call served before the schema is checked |
| `close` | stop serving calls | a call served after close |
| `now` | one clock read | a time that goes backwards |
| `add` | duplicate check, singleton check, seq and insert for each input; the whole call only with `atomic` | two adds of one id both succeeding; an atomic batch half written |
| `claim` | select, lease, token and attempt for every job taken | two claimers taking one job; a claim and a cancel or replace |
| `renew` | fence check and lease extension | a renew and a sweep or a newer claim |
| `complete` | fence check, state change and recording `lastFinal` | a stale complete and a fresh claim; a complete and a cancel |
| `fail` | fence check, retry or fail decision and recording `lastFinal` | a stale fail and a fresh claim |
| `release` | fence check, state change and recording `lastFinal` | a release and a sweep |
| `sweep` | find expired leases, count the crash, requeue or fail | two sweepers counting one crash; a sweep and a renew or complete |
| `cancel` | state change and lease clear | a cancel and a claim or a complete |
| `remove` | delete and leave the tombstone | a remove and a claim |
| `update` | revision check and write | two updates both succeeding on one revision |
| `get` | one consistent read | a half-written record |
| `list` | one consistent page | a job listed twice or missing across the page |
| `counts` | one consistent read of all states | counts that drift from the lists |
| `setPaused` | flip the flag | a claim that ignores a pause already acknowledged |
| `isPaused` | read the flag | a flag that differs from the one `claim` reads |
| `stats` | counts, oldest waiting due time and dead-letter count in one read | numbers taken from different moments |
| `getAttempts` | one consistent page of a job's attempt records | a record listed twice or missing across the page |
| `clean` | select and delete each batch | a clean deleting a job a claim just took |
| `obliterate` | idle check, mark and each delete batch | an add or claim landing in a queue being obliterated |
| `redrive` | failed check, state change and attempt reset per job | two redrives of one job both succeeding |
| `setProgress` | fence check and progress write | a stale worker's progress after a newer claim |
| `registerWorker` | create or replace the worker record | two records for one worker id |
| `heartbeatWorker` | find and refresh the worker record | a heartbeat recreating a purged record |
| `unregisterWorker` | delete the worker record | a heartbeat after unregister bringing it back |
| `listWorkers` | one consistent read of the registry | a worker listed twice |
| `purgeWorkers` | stale check and delete | purging a worker whose heartbeat just landed |
| `ensureNamespaceMeta` | read, compare and create or raise the format record | two pods both creating it, or a raise past a version a pod cannot read |
| `getNamespaceMeta` | one consistent read | a half-written format record |
| `putSchedule` | revision check and write | two puts both succeeding on one revision |
| `getSchedule` | one consistent read | a half-written schedule |
| `listSchedules` | one consistent page in key order | a schedule listed twice or missing across the page |
| `deleteSchedule` | revision check and delete | a delete and a put both succeeding on one revision |
| `listDueSchedules` | one consistent read of due schedules | a due schedule missing from the list |
| `fireSchedule` | revision check, job insert and schedule advance | two pods firing one tick; a job inserted without the schedule advancing |

Keep `stats` cheap. Core reads it on every alert tick, at most every 15 s on each pod's sweeper, and on every `metrics()` call, so keep the per-state and dead-letter counts up to date in the writes that change them, or answer from an index. Do not scan every job.

## Common mistakes

Each one has a symptom and the test that catches it.

| Mistake | What goes wrong | Caught by |
|---|---|---|
| Claim as a `SELECT`, then an `UPDATE` with no lock or condition | Two workers get one job. | `claim: concurrent claimers never receive the same job` |
| The fence check in a separate statement from the write | A stale worker completes a re-claimed job. | `fencing: concurrent stale complete and fresh claim — exactly one wins` |
| Using the pod's clock, or the transaction start time, for leases and delays | Leases and delays drift with pod clocks. | `clock: store time is unaffected by pod clock skew +1h` |
| A phantom in the unique-id check at READ COMMITTED | Two adds of one id both succeed. | `dedup: concurrent adds of the same id create exactly one job` |
| Forgetting to keep `token` after a lease ends | A re-claim reuses an old token. | `fencing: re-claim after sweep issues a larger token than the first claim` |
| A per-job token counter that restarts for a re-added id | A stale worker of the old job writes to the new one. | `fencing: stale token from a previous incarnation of a reused id is rejected` |
| `complete`, `fail` or `release` refusing a repeat with the same token | A worker whose answer was lost sees an error. | `contract: complete, fail and release repeated with the same token return the original outcome with repeated true and change nothing, not even rev` |
| A `claim` that ignores `claimId` | A lost answer loses jobs. | `contract: claim repeated with the same claimId returns the same jobs with recovered true and claims nothing new` |
| A `replace` that resets fields the caller did not set | A replaced job loses its settings. | `contract: replace overwrites only specified fields, never lowers maxAttempts below attempt and keeps a retry job's runAt` |
| Reusing `seq` after a delete (`max(seq) + 1`, `min(seq) - 1`) | Jobs run out of order. | `contract: first true after deleting the lowest job still gets a seq below every seq ever issued` |
| Checking a request half way through the write | A bad request leaves a half-done change. | `contract: invalid arguments throw StoreRequestError before any change` |
| A separate counter that drifts from the data | `getCounts` disagrees with `getJobs`. | `contract: counts equal list totals per state after a mixed workload` |
| Stale reads in `claim` or in a fenced write | Races count a crash twice, or lose a write. | the race tests, such as `sweep: concurrent sweepers count each crash exactly once` |

The phantom read cannot show up while transactions never overlap, as on a single connection. Use a unique index or a conditional write, and run the suite against your real database with `iterations: 1000`.

## Capabilities

Declare each flag from what your store really does, with `defineCapabilities`. A left-out flag is `false`. See [Capabilities](01-store-contract.md#capabilities) for what each flag means.

```ts
import { defineCapabilities } from '@sureq/core'

export const capabilities = defineCapabilities({ transactions: true, skipLocked: true, durable: true })
```

A flag you declare is tested, so declaring a capability you do not have fails the suite. Skipping a gated group, such as `skip: ['capabilities:notify']`, keeps the run conformant; skipping any other group does not.

Two flags give `queue.cluster` its events. Both are optional, and a store without them is still conformant:

- `events`: declare it when your store has `subscribeEvents` and publishes a record for every write in the [op table](01-store-contract.md#event-records), after the write commits. Your database needs a channel that delivers a message only when the write commits, such as Postgres `NOTIFY` in the same transaction. The `events` group checks it.
- `changeFeed`: declare it when your store has `changedSince`. It needs a way to read jobs in the order of their last change, such as an index on the change time. The `changefeed` group checks it.
- `listIds`: declare it when `list(scope, { ids })` works. It returns the current record of each id that exists, in any state and in no promised order, for 1 to 1000 distinct ids, and refuses anything else, such as no ids, 1001 ids, a repeated id or another field next to `ids`, with `StoreRequestError`. Core uses it to read every job a pod waits for in one call. Without the flag it reads one `get` per id, 16 at a time, which is correct but slower. The `listids` group checks it, and runs only for a store that declares the flag.

If you can, declare both. With `events` alone, listeners get nothing while your channel is down, and a `resync` when it is back. With `changeFeed` alone, they get only polled state changes. With both, core pushes and falls back to polling while the channel is down. A store written before `events` existed may leave it out; core reads it as `false`.

```ts
import { defineCapabilities } from '@sureq/core'

export const withEvents = defineCapabilities({ transactions: true, skipLocked: true, durable: true, events: true, changeFeed: true })
```

One more optional flag lets callers add jobs inside their own transaction:

- `externalTransaction`: declare it when `add(scope, jobs, { transaction })` can insert inside the caller's own database transaction. Every store has the flag; set it to `true` only when the store can do this. It needs `transactions` too (the `capabilities` group checks that). Declaring it means:
  - The handle is a `SqlExecutor` the caller opened a transaction on. Insert the jobs and their event records through it, and send wake-ups through it too, so they go out only at commit.
  - Never begin, commit or roll back that transaction, and never `SET` anything on it. Wrap your own work in a savepoint, release it on success, and roll back to it on any error, so a failed add leaves the caller's transaction usable.
  - Refuse a handle outside a transaction with `InvalidTransactionError` (`'no-transaction'`) and one on another database with `'foreign-transaction'`, before you write.
  - Give every error `outcomeUnknown: false`. A lost connection aborts the caller's transaction, so the job can never commit.
  - Run adds on one handle one at a time, because interleaved savepoints undo each other.
  - Create the queue row, or whatever your add needs besides the job, outside the caller's transaction when you can, so other adds do not wait for it.
  - A store that does not declare the flag must refuse a `transaction` option with `StoreRequestError`. A store that silently ignores it fails the suite, because the job would then be stored outside the caller's transaction.
  - Give the harness `externalTransactions` in the conformance options (see [the kit](03-conformance-kit.md#externaltransactions)). The `txenqueue` group checks all of this.

`open(opts)` receives `{ publish, podId }` from core. Keep them for the records you publish: publish only when `publish` is `true`. Absent means `false`; core always passes it.

## Working examples

Two stores in the SureQ repository pass the whole suite. Read them side by side: the first shows what each method must do, the second how a real database does it.

**The rules, in plain TypeScript.** [`packages/store-builder/src/rules`](https://github.com/sureq-js/sureq/tree/main/packages/store-builder/src/rules) is the logic behind `createStore`: every method of the contract as reads and writes inside one transaction, with the reason for each step.

| File | What it is |
|---|---|
| [`store.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/store.ts) | The store methods. Each rule block starts with `SUREQ-CONTRACT: <method>` and has `WHY:` lines. |
| [`fence.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/fence.ts) | `fenceCheck`, the one helper behind `renew`, `complete`, `fail` and `release`. |
| [`check.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/check.ts) | The request checks every method runs first. Unknown fields are refused. |
| [`replace.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/replace.ts) | How `add` with `onDuplicate: 'replace'` rewrites the existing record. |
| [`attempts.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/attempts.ts) | Attempt records: the claim opens one per attempt and the call that ends it closes it, in the same transaction. |
| [`dlq.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/dlq.ts) | Dead letters: the marker written when a job fails for good, the `list` filters, and `redrive`. |
| [`retention.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/retention.ts) | The finishing write that deletes a job or stamps when it may be deleted, and the rules `clean` deletes by. |
| [`admin.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/admin.ts) | `stats`, `clean`, `obliterate`, and the check that refuses writes to a queue being obliterated. |
| [`schedules.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/schedules.ts) | The schedule records, with a `rev` compare-and-set. |
| [`workers.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/workers.ts) | The worker registry. |
| [`namespace.ts`](https://github.com/sureq-js/sureq/blob/main/packages/store-builder/src/rules/namespace.ts) | The per-namespace format record. |

**A database-native store.** [`packages/postgres/src`](https://github.com/sureq-js/sureq/tree/main/packages/postgres/src) is written by hand against the full contract. `store.ts` has the methods, `ops/` the SQL behind them, such as `ops/claim.ts` and `ops/finish.ts`, and `migrations/` the tables and indexes.

A good way to start:

1. Build your store with [`createStore`](06-create-store.md) first, and get the suite to pass. You may find it is fast enough.
2. If it is not, write the full contract in the [build order](#build-order). Take the logic of each method from the rules, and turn its reads and writes into your database's own atomic operation: a single `UPDATE ... RETURNING` is much better than a read and a write.
3. Declare your real capabilities in the `defineCapabilities` call.
4. Run the suite and paste its report into your README.

## Running the suite

Run the [conformance kit](03-conformance-kit.md) against your real database, in CI as well, with more than one connection. That is where isolation mistakes show.

```ts
import type { Store } from '@sureq/core'
import { runStoreConformance } from '@sureq/store-test'

// Stand-in for your adapter: a store over a database, with its own clock and a way to reopen it.
declare function connect(opts: { prefix: string; clock?: () => number }): { store: Store; reopen(): Promise<Store>; drop(): Promise<void> }

runStoreConformance({
  name: 'sureq-store-mydb',
  report: './conformance-report.json',
  createStore: async (ctx) => {
    const clock = ctx.clock
    const db = connect({ prefix: ctx.scopeId, ...(clock && { clock: () => clock.now() }) })
    return { store: db.store, reopen: db.reopen, cleanup: db.drop }
  },
})
```

- A failing race test is a real bug, not flakiness. Re-run with `iterations: 1000` before you release.
- You may not skip a required test: the report then says `conformant: false`.

## Publishing

- Official adapters are named `@sureq/<store>`. Community adapters are `sureq-store-<backend>` or `@<scope>/sureq-store-<backend>`. There is no registry yet.
- Put `@sureq/core` in `peerDependencies` with a range, and the suite in `devDependencies`:

```json
{
  "name": "sureq-store-mydb",
  "peerDependencies": { "@sureq/core": "^1.1.0" },
  "devDependencies": { "@sureq/store-test": "^1.1.0" }
}
```

- Export your store factory, the `contractVersion` you implement, and your capabilities:

```ts
import { defineCapabilities, STORE_CONTRACT_VERSION, type Store } from '@sureq/core'

export const contractVersion = STORE_CONTRACT_VERSION
export const capabilities = defineCapabilities({ transactions: true, skipLocked: true, durable: true })
export declare function createMyStore(opts: { url: string }): Store
```

- Version your adapter with semver on its own. Its README states the contract version, the suite version and the capabilities, and pastes the conformance report. That report is the certification; it is self-reported.

## When the contract changes

The contract is frozen at `contractVersion` 1 (see [A frozen contract](01-store-contract.md#a-frozen-contract)). Within this major version a change only adds what your store can leave out: a method or field behind a new capability flag, which core reads as `false` when your capabilities lack it, or a [reserved field](01-store-contract.md#reserved-fields) you already keep. No required method or flag is added, and `STORE_CONTRACT_VERSION` changes only in a major version. Core lists the versions it accepts in `SUPPORTED_CONTRACT_VERSIONS`, and a store outside them is refused with `StoreContractVersionError` when a queue opens it.

Read the [core changelog](https://github.com/sureq-js/sureq/blob/main/packages/core/CHANGELOG.md) before you upgrade: every change to the store contract is listed there. To take up a new optional flag, implement it, declare it, and pass its gated group.

### An adapter written before the freeze

The freeze added required behaviour without raising `contractVersion`. An adapter written for the first release of the contract still loads, but it is conformant only once it:

- keeps the reserved fields: `tags`, `context`, `codec`, `meta`, `ext` and `missedTicks` on jobs (default `null`), `snoozeCount` on job records (default `0`), and `missed`, `toleranceMs`, `catchUp`, `startAt`, `endAt`, `limit`, `endedReason` and `ext` on schedules, each stored and returned unchanged, through claim, retry, release, sweep and redrive;
- rejects every unknown request field and `NewJob` field with `StoreRequestError`, before it changes anything;
- takes the new request shapes: the release reasons (only `'snooze'` increments `snoozeCount`), `dataVersion` in `update`'s patch, `pausedMs` on the closers, `firstJob` on `putSchedule`, and `fireSchedule` with `jobs`, `bypassOverlap` and `nextRunAt: null`;
- refuses over-long names and bad text in `registerWorker` and `listWorkers` (255 UTF-8 bytes, no U+0000 or unpaired surrogate, at most 10 labels of 1 to 64 characters);
- counts the superseded records of reused ids in `obliterate`'s `removed`.

The suite's `reserved` group checks all of it and runs for every store, so upgrade `@sureq/store-test`, run it, fix what fails, and publish a new version with the new report. [UPGRADING.md](https://github.com/sureq-js/sureq/blob/main/UPGRADING.md#the-store-contract) lists the change by release.

## Getting help

Open an issue on the SureQ repository with your report and the failing test title. Adapters that pass are welcome to be listed in the SureQ docs; open an issue to ask.
