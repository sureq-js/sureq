# Upgrading SureQ

One section per `@sureq/core` release, newest first; a store package's own version is named where it is meant. Each answers the same four questions: which schema versions the release adds, whether a migration must run before the rollout, the oldest release you can roll from, and any manual step.

Day-to-day notes on mixed-version pods are in [Upgrade notes](user-docs/05-operations/01-upgrade-notes.md). Every change is listed in each package's CHANGELOG.

## The order of a rolling upgrade

This order holds for every 1.x release of `@sureq/core`:

1. Read the section below for the release you are going to.
2. Run the migrations once, from a deploy job: `npx sureq-postgres migrate` for `@sureq/postgres`. It is safe while pods of the old release keep running, and many runners at once are safe too: they take a lock.
3. Roll the pods, with any strategy. Old and new pods may run side by side during the rollout.
4. Nothing else. There is no "finalise" step in 1.x.

**Rolling pods first, then migrating, is the wrong order.** New pods refuse a schema older than they need: they fail at start-up with `StoreFormatError` (`reason: 'too-old'`, or `'missing'` on a fresh database) until the migration runs.

Within `@sureq/postgres` 1.x (the store package's own major version, not core's) every migration is additive (expand only: no drop, rename or narrowing), so pods of the previous release keep working on the migrated schema. A release that changes this says so in its section.

**Skipping releases.** You can upgrade from any 1.x straight to any later 1.y when no section in between lists a manual step; otherwise the sections say where to stop. A rolling upgrade, with old and new pods side by side, is supported only between adjacent minor versions of `@sureq/core` (1.0 and 1.1, not 1.0 and 1.2). To skip a minor version, stop all old pods before you start the new ones.

## 1.2

Core 1.2 (`@sureq/core` 1.2.x), with `@sureq/postgres` 1.0.1 and 1.0.2, `@sureq/store-test` 1.2, `@sureq/store-builder` 1.1 and 1.2, and the first `@sureq/sqlite`, 1.0.0.

| Question | Answer |
|---|---|
| Schema versions added | None. Postgres stays at `0001`. |
| Migration required before rollout | No. `npx sureq-postgres migrate` finds nothing to apply on a schema from 1.0.0. |
| Minimum previous version for a rolling upgrade | `@sureq/core` 1.1.x. |
| Manual steps | None, unless you need old runs of reused ids: see [Old runs of reused ids are deleted](#old-runs-of-reused-ids-are-deleted). Authors of a custom store: see [Custom stores and the 1.2 kit](#custom-stores-and-the-12-kit). |

### Old runs of reused ids are deleted

When a job is added again under the id of a finished job, the old record is kept as a superseded record. From `@sureq/core` 1.2.1 (memory store) and `@sureq/postgres` 1.0.2, retention by count, such as the default newest 1000 completed jobs, also deletes superseded records past the newest N. Before, only an age deleted them, so they piled up.

The first cleanup passes after the upgrade delete what has piled up, a few thousand records per pass. To keep more of them, raise the count, or set an age or `true` instead of a count, before you roll the pods. Dead letters stay, as before.

### `@sureq/sqlite`

`@sureq/sqlite` 1.0.0 is new, so there is nothing to upgrade from. It needs `@sureq/core` 1.2.1 or later. See [SQLite](user-docs/04-stores/08-sqlite.md).

### Custom stores and the 1.2 kit

The store contract stays at `contractVersion` 1, and a store that works on core 1.1 works on 1.2. `@sureq/store-test` 1.2 adds one test: `listSchedules` orders keys by code point, also above U+FFFF. A store that sorts keys with JavaScript's `<` fails it. A `createStore` backend that sorts side records in JavaScript can use `compareKeys` from `@sureq/store-builder` 1.1; in Postgres, use `COLLATE "C"`.

## 1.1

Core 1.1 (`@sureq/core` 1.1.0), with `@sureq/store-test` 1.1.0 and the first `@sureq/postgres`, 1.0.0.

| Question | Answer |
|---|---|
| Schema versions added | Postgres `0001`, the initial schema of the new `@sureq/postgres` package. The memory store has no schema. |
| Migration required before rollout | Yes for `@sureq/postgres`: run `npx sureq-postgres migrate` before the first pod opens a store. None for the memory store. |
| Minimum previous version for a rolling upgrade | `@sureq/core` 1.0.x. |
| Manual steps | Fix the settings and TypeScript code listed in [Before you roll the pods](#before-you-roll-the-pods): a setting core 1.0 accepted can crash a 1.1 pod at start. Authors of a custom store: see [The store contract](#the-store-contract) below. |

### Before you roll the pods

These settings worked on core 1.0 and throw `InvalidOptionError` when the queue is built on 1.1, so a pod that has one crashes at start. Fix the config before you upgrade:

- `logger: null` and `retention: null`. Leave the option out for the default. Before, `null` was read as the default.
- `retention.byName.<name>.failed` set to keep none while dead letters are on. Queue-wide `retention.failed` was already refused.
- A `backoffStrategies` name that is empty or longer than 64 characters.
- A worker `workerId` over 255 UTF-8 bytes, or a `workerId`, `host` or `labels` entry with U+0000 or an unpaired surrogate.

`ready()` can now reject with `StoreNotReadyError` on a queue with cluster listeners (or `events.subscribe: true`) when its listeners never start hearing events within `timeoutMs`. Before, it resolved once the store answered. A start-up check that awaits `ready()` should handle the rejection, or check the store's event channel (for Postgres, the listening connection).

The 1.1 option types are stricter, so some TypeScript code that compiled on 1.0 fails to compile. Nothing changes at run time. To fix it:

- `interface X extends AddOptions` becomes `interface X extends AddJobOptions`.
- A wrapper parameter typed `Omit<AddOptions, …>` or `Pick<AddOptions, 'delay' | 'runAt'>` and passed on to `add` becomes `AddOptions`, or `AddJobOptions & AddTiming`.
- An options variable whose own type has both an optional `delay` and an optional `runAt` becomes `AddOptions`.
- An explicit type argument such as `upsertSchedule<Other>(…)` must be the queue's data type or a subtype of it. Drop it, or change it to one that is.
- On a queue that declares job names, such as `new Queue<unknown, unknown, Names>(…)`, an `add` without a `name` no longer compiles. Give it its `name`, or declare the unnamed jobs' data type as the queue's first type argument.

### `@sureq/postgres`

`@sureq/postgres` 1.0.0 is first released with core 1.1, so there is nothing to upgrade from. Set it up in this order:

1. Create the schema with a role that may create it: `npx sureq-postgres migrate --url "$DATABASE_URL"` (add `--schema <name>` for another schema than `sureq`). For your own migration tool, `npx sureq-postgres print` writes the SQL.
2. Grant the app's role read and write on the schema with the script in [Postgres migrations and permissions](user-docs/04-stores/05-postgres-migrations-and-permissions.md#grants-for-the-runtime-role).
3. Start the pods with `new PostgresStore({ connectionString, schema })`. See [Postgres](user-docs/04-stores/04-postgres.md).

### Queues on the memory store

Nothing to do beyond [Before you roll the pods](#before-you-roll-the-pods). The store format is unchanged. A memory store lives inside one process, so each pod has its own and there is nothing shared to upgrade: mixing core 1.0 and 1.1 pods during the rollout is safe.

### The store contract

From core 1.1 the store contract is frozen at `contractVersion` 1. `STORE_CONTRACT_VERSION` stays `1`, so a store written for core 1.0 still loads on core 1.1, and from now on the contract only gains what an existing store can leave out (see [Store contract](user-docs/04-stores/01-store-contract.md#a-frozen-contract)).

Core 1.1 also adds required behaviour that a store written against core 1.0 does not have. To pass `@sureq/store-test` 1.1, such a store must:

- **Keep the reserved fields.** Store and return unchanged `tags`, `context`, `codec`, `meta`, `ext` and `missedTicks` on `NewJob` and `JobRecord`, defaulting each to `null`, and keep them through claim, retry, release, sweep and redrive. Return `snoozeCount` on `JobRecord` (default `0`). `ext` is JSON of at most `EXT_MAX_BYTES` (16 KiB); refuse a bigger or malformed value with `StoreRequestError`. Keep the schedule fields `missed`, `toleranceMs`, `catchUp`, `startAt`, `endAt`, `limit`, `endedReason` and `ext` the same way.
- **Reject unknown fields.** A request field or `NewJob` field the store does not implement throws `StoreRequestError` and changes nothing. Ignoring it is no longer allowed.
- **Take the new request shapes:** the release reasons `shutdown`, `pause`, `gate`, `rate-limit`, `snooze` and `data-version` (recorded on the attempt; only `snooze` increments `snoozeCount`; any other reason is `StoreRequestError`), `dataVersion` in `update`'s patch, `pausedMs` on the requests that close an attempt, `firstJob` on `putSchedule`, and the batch form of `fireSchedule` (`jobs`, `bypassOverlap`, and `nextRunAt: null` with `endedReason`).
- **Refuse a repeated redrive id.** A `redrive` request that names one id twice throws `StoreRequestError` and changes nothing. The kit's new test `admin: redrive refuses a repeated id` checks it, and `dlq: redrive of a non-failed job is skipped not-failed` no longer sends a repeated id.
- **Count superseded records in `obliterate`.** `removed` is the live jobs plus the superseded records of reused ids, which go with the last page. The kit's new test `admin: obliterate counts the superseded records of a reused id` checks it.
- **Refuse bad text.** Text with U+0000 or an unpaired surrogate in any id, name, key, `tags` or `codec` entry, or `ext` key or string throws `StoreRequestError`. The same holds for the queues, names, host and labels of `registerWorker`: a queue, name or worker id is at most 255 UTF-8 bytes, and labels are at most 10, each key and value 1 to 64 characters. The kit's new test `workers: names and text follow the same rules as other names` checks it.

`@sureq/store-test` 1.1 checks all of this in its new `reserved` group, which every store must pass. A 1.0 store fails it until it makes these changes. Two capability flags are new, `events` and `listIds`: a store may leave them out, and core reads a missing one as `false`. Two flags every store already declares (they are required since core 1.0), `changeFeed` and `externalTransaction`, now have a meaning: a store that sets one to `true` must implement it. The groups of all four run only for a store that declares the flag `true`.
