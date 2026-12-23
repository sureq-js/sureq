# Upgrade notes

This page covers rolling deploys, the upgrades from 1.0 to 1.1 and from 1.1 to 1.2, and the changes since 0.x for teams that ran a build from source.
The checklist for every release, with its schema versions and manual steps, is [UPGRADING.md](https://github.com/sureq-js/sureq/blob/main/UPGRADING.md).

## 1.1 to 1.2

| Question | Answer |
|---|---|
| Schema versions added | None. |
| Migration before rollout | No. |
| Oldest release for a rolling upgrade | 1.1.x. |
| Manual steps | None, unless you need old runs of reused ids. |

From `@sureq/core` 1.2.1 and `@sureq/postgres` 1.0.2, [retention](../03-reference/01-queue.md#retention) by count also deletes old records of reused ids past the newest N. The first cleanup passes delete what has piled up. To keep more of them, raise the count, or set an age or `true` instead, before you roll the pods.

## 1.0 to 1.1

| Question | Answer |
|---|---|
| Schema versions added | Postgres `0001`, the initial schema of the new `@sureq/postgres` package. |
| Migration before rollout | Yes for `@sureq/postgres`; none for `MemoryStore`. |
| Oldest release for a rolling upgrade | 1.0.x. |
| Manual steps | Remove `logger: null`, `retention: null`, and a `retention.byName.<name>.failed` that keeps none while dead letters are on; rename a `backoffStrategies` key that is empty or longer than 64 characters; lower a `maxAttempts`, `concurrency` or `maxCrashes` above 2147483647; shorten a worker `workerId` over 255 UTF-8 bytes, and remove U+0000 or an unpaired surrogate from a `workerId`, `host` or `labels` entry: 1.1 throws `InvalidOptionError` on them, so the pod crashes at start: when the queue is built, or for `backoffStrategies`, `workerId`, `host` and `labels`, at `process()`. Make a start-up check that awaits `ready()` handle `StoreNotReadyError`: on a queue with cluster listeners it can now reject when the listeners hear no events within `timeoutMs`. Fix the TypeScript code below. A custom store must add the reserved fields, reject unknown fields, and refuse over-long names and bad text in `registerWorker`; see [A store written before the freeze](../04-stores/01-store-contract.md#a-store-written-before-the-freeze). |

For every release, do it in this order:

1. Read the release's section in [UPGRADING.md](https://github.com/sureq-js/sureq/blob/main/UPGRADING.md).
2. Run the migrations once, from a deploy job, for example `npx sureq-postgres migrate`. It is safe while old pods run.
3. Roll the pods. Old and new pods of adjacent releases can share the store meanwhile.
4. That is all: there is no finalise step.

Rolling pods first and migrating afterwards is the wrong order: the new pods refuse the old schema with `StoreFormatError` until the migration runs. See [When a pod refuses the schema](../04-stores/05-postgres-migrations-and-permissions.md#when-a-pod-refuses-the-schema).

To start on Postgres, see [Postgres](../04-stores/04-postgres.md). The store contract is now frozen at `contractVersion` 1, which does not change, so a 1.0 store adapter still loads on 1.1.

The 1.1 option types are stricter, so some TypeScript code that compiled on 1.0 fails to compile. Nothing changes at run time. To fix it:

- `interface X extends AddOptions` becomes `interface X extends AddJobOptions`.
- A wrapper parameter typed `Omit<AddOptions, …>` or `Pick<AddOptions, 'delay' | 'runAt'>` and passed on to `add` becomes `AddOptions`, or `AddJobOptions & AddTiming`.
- An options variable whose own type has both an optional `delay` and an optional `runAt` becomes `AddOptions`.
- An explicit type argument such as `upsertSchedule<Other>(…)` must be the queue's data type or a subtype of it. Drop it, or change it to one that is.
- On a queue that declares job names, such as `new Queue<unknown, unknown, Names>(…)`, an `add` without a `name` no longer compiles: no handler of that queue ran such a job, so it stayed `waiting`. Give it its `name`. A queue that also runs unnamed jobs with `process(handler)` declares their data type as its first type argument.

Some behaviour changed in ways a check of yours may notice:

- `pollMin` above `pollMax` is refused when the queue is built, not at `process()`.
- An id, singleton key or idempotency key with U+0000 or an unpaired surrogate makes `add` throw `InvalidOptionError`.
- `getJob('')`, `cancel('')`, `remove('')`, `redrive('')` and `getAttempts('')` throw `InvalidOptionError`, not `StoreRequestError` (`STORE_BAD_REQUEST`).
- `ready()` waits through a retryable store error that is no outage, such as a conflict, instead of rejecting with it.
- `health().store.state` is `'closed'`, not `'connected'`, after the application closes the store while the queue still uses it.

## Mixed-version pods

During a rolling deploy, old and new pods share one store for a while. That works between adjacent releases: the same major version, and minor versions at most one apart. The patch number does not matter. So 1.0 and 1.1 can share a store, but 1.0 and 1.2 should not.

Every 60 seconds, a queue with a running worker lists the live workers of its queue. When some of them run a release that is not adjacent to its own, it logs one warning and emits `versionSkew` once for that set of workers. It is a warning only: it never stops anything.

```ts
queue.on('versionSkew', ({ workers }) => {
  for (const w of workers) console.warn('old pod still running', w.workerId, w.sureqVersion)
})
```

- If you see it, finish the deploy so that every pod runs the same major and minor release.
- Pods on 0.3.x beside pods on 1.0.0 emit `versionSkew`, because the major versions differ. Do not mix them for longer than the deploy takes.
- A pod refuses a store written in a format it cannot read, with `StoreFormatError`. A running pod whose store moves to a newer format stops claiming and reports `STORE_FORMAT_AHEAD`. See [Troubleshooting](02-troubleshooting.md#a-pod-stopped-claiming-after-a-deploy).

See [Events: store and pods](../03-reference/06-events.md#store-and-pods) for the payload.

## Coming from 0.x

If you built 0.x from source, these are the changes you may notice in 1.0:

- **Node.js only, checked on first use.** Constructing a `Queue` or `Producer` on a runtime without Node's `process` throws `UnsupportedRuntimeError`. Importing the package still works.
- **Every store call has a deadline.** The new queue option `storeCallTimeout` (default `30s`) fails a hung call with a retryable `StoreUnavailableError` and starts reconnecting.
- **Fewer timers keep the process alive.** Only running workers, active jobs, a running scheduler and calls still waiting on SureQ do. See [Troubleshooting](02-troubleshooting.md#the-process-does-not-exit).
- **Test-only members are gone from the types.** `queue.internals`, `MemoryStore`'s `dump()`, `unsafeMutate()` and `faults` option, and the `random` option are no longer in the published types. Test through the public API instead. See [Testing your jobs](../02-guides/15-testing-your-jobs.md).
- **The store format and store contract did not change, but the contract version is now 1.** Both 0.3 and 1.0 write store format 1, and the contract itself is the same. 0.3 numbered it 2; 1.0, the first published release, numbers it 1. A store adapter built for 0.3 must set `contractVersion` to `STORE_CONTRACT_VERSION` (1), or 1.0 refuses it at start-up with `StoreContractVersionError`.

The full list is in the CHANGELOG.

## Before each upgrade

- Read the CHANGELOG entry for the new version.
- Run your store's migrations before you roll the pods, never after.
- From core 1.1 on, the store contract is frozen at `contractVersion` 1, so a store adapter that passes the 1.1 conformance suite keeps working across later minor releases. A contract version mismatch, which only a major release brings, fails at start-up with `StoreContractVersionError`. See [Contract version](../04-stores/01-store-contract.md#contract-version).
- Deploy one minor version at a time, so every pair of pods is adjacent.
