# Changelog

All notable changes to `@sureq/store-test`, the conformance suite for SureQ stores. It is versioned on its own; its
`@sureq/core` peer dependency says which core versions it works with. Core's own changes are in
[packages/core/CHANGELOG.md](../core/CHANGELOG.md).

## 1.2.1 - 2026-12-24

**Added**
- A test of the optional `deadLettersByReason` in `stats`. A store that leaves it out passes.

**Fixed**
- `SUITE_VERSION`, and `suite` in the report, is the version of this package. It was `'1'` in every release, also when
  tests had been added, so a report did not say which tests the store passed.

## 1.2.0 - 2026-12-22

**Added**
- `schedule-store: list orders keys by code point, also above U+FFFF`: `listSchedules` pages keys by code point, so
  U+FFFD comes before an emoji. A store that sorts keys with JavaScript's `<` fails it; sort by code point, as
  Postgres `COLLATE "C"` and UTF-8 bytes do. The memory store of `@sureq/core` 1.2.0 passes it; 1.1's does not.

**Fixed**
- `timeScale` now also stretches each test's time limit for stores that run under the suite's fake clock. It used to
  stretch the limit only under `realTime`, so a store with slow durable commits could fail on time with every answer
  right whatever `timeScale` it set.
- Under the real clock, a test's wait now lasts the whole time by the wall clock. A Node timer can fire a millisecond
  early by `Date.now`, so a store that reads the wall clock could see a little less time pass than the test waited and
  fail a check such as `progress: write with current token is stored with store-time updatedAt`.

## 1.1.0 - 2026-12-10

**Added**
- `workers: re-register keeps the first startedAt`: registering again under the same id keeps the record's `startedAt` and replaces everything else; a record that is gone starts over.
- The `reserved` group: reserved job and schedule fields and `ext` kept unchanged, release reasons, `dataVersion` patch, `pausedMs` on attempts, schedule `firstJob`, batch and ending fires (an ending fire ends the schedule even when its tick is skipped or queued), and unknown request fields and text with U+0000 or an unpaired surrogate rejected with `StoreRequestError`. A store written against 1.0 must keep the reserved fields and reject unknown fields to pass it.
- The `events` group, run only for a store that declares `capabilities.events`: a record reaches a subscriber on another store object after the write, with the `op`, `from`, `to`, `reason`, `rev`, `attempt`, `workerId` and `podId` the store contract lists for each write; nothing for a refused write, a store opened with `publish: false`, or a `setProgress` with `publish: false`; and only the subscriber's own queue.
- The `changefeed` group, run only for a store that declares `capabilities.changeFeed`: `changedSince` in change order, a cursor that resumes after what it covered, `lookbackMs`, paging that ends with `more: false`, and a malformed cursor refused with `StoreRequestError`.
- Every `changefeed` test first checks that the store has a `changedSince` method, so a store that declares `changeFeed` without one fails with a clear message.
- The `listids` group, run only for a store that declares `capabilities.listIds`: `list({ ids })` returns the current jobs of the given ids in every state, leaves unknown ids out, takes 1000 ids, and refuses 1001 ids, a repeated id or no id with `StoreRequestError`. `capabilities:listIds` can be named in `skip`.
- The `txenqueue` group, run only for a store that declares `capabilities.externalTransaction`: `add` on a caller transaction opened by the harness is invisible before commit and claimable after, leaves nothing after a rollback, keeps the transaction usable after a rejected duplicate, makes a second transaction's add of the same id wait and then apply the duplicate rule, measures `delayMs` from the add, writes none of an atomic batch with a rejected duplicate, refuses a handle outside a transaction or on another database with `InvalidTransactionError`, and publishes event records only after commit. No statement sent on the handle may begin, commit or roll back the transaction (savepoints aside) or `SET` anything. `capabilities:externalTransaction` can be named in `skip`.
- `ConformanceOptions.externalTransactions` with the `ExternalTransactions` and `TestTransaction` types: how the harness opens transactions on the store's database, outside one, and on another database. A store that declares `externalTransaction` without it fails `capabilities: externalTransaction true — the harness provides externalTransactions`.
- `capabilities: externalTransaction true — transactions is true too`: a store declaring `externalTransaction` must also declare `transactions`, which the atomic adds of the `txenqueue` group need.
- `capabilities: externalTransaction false rejects a transaction`: a store without the flag refuses `add` with a `transaction` with `StoreRequestError`. A store that silently ignores unknown `add` options, and so stores the job outside the caller's transaction, now fails this test, also when it refuses only a handle of the wrong shape.
- The `events`, `changefeed` and `listids` groups are gated: for a store without the flag their tests are skipped as not applicable, and the run can still be conformant.

**Changed**
- `admin: obliterate counts the superseded records of a reused id`: `removed` counts the live record and every superseded record of an id added and finished several times. A store that counts only live records fails it.
- `workers: names and text follow the same rules as other names`: `registerWorker` and `listWorkers` must refuse a queue, name or worker id over 255 UTF-8 bytes, U+0000 or an unpaired surrogate in a queue, name, host or label, and labels beyond 10 entries or 1 to 64 characters each, with `StoreRequestError`. A store that accepts them fails it.
- `admin: redrive refuses a repeated id` is new: a `redrive` request that repeats an id must be refused with `StoreRequestError`. A store that answered the repeat with a `not-failed` outcome fails it.
- `dlq: redrive of a non-failed job is skipped not-failed` no longer sends one id twice in a request; it redrives the job, then sends a second request for the same id and expects `not-failed`.

**Note:** the suite now types its handles with `SqlExecutor`, which needs `@sureq/core` 1.1.0. Raise the `@sureq/core` version you test against before you update this package.

**Fixed**
- The package ships its `CHANGELOG.md`; before, the tarball left it out.
- A run with `realTime: true` no longer fails on exact-millisecond assertions (progress `now`, batch `heldMs`) or on boundary waits (live lease, retention expiry), which now hold exact values only on the injected clock. The six tests that race two actions at the exact moment a lease expires (claim and sweep, concurrent sweepers, sweep and complete, sweep and release, fencing, poison) are skipped under `realTime`, without costing conformance: they need a clock the test controls, because on the real clock each iteration waits out a full lease and the run passes the kit's timeout. A run with a fake clock (the default) covers them.
- A test skipped because the store lacks the flag it needs is listed in the report's `skippedGroups` as `capabilities:<flag>` whatever group it belongs to. Before, only skips in the `capabilities` group were listed, so a store without `events`, `changeFeed` or `listIds` had those groups skipped without the report naming them.
- `dlq: list filters by reason, age and name in dead-letter order` failed now and then on stores whose concurrent adds can commit out of order, such as SQL stores. It added its five jobs at once and then labelled them by `seq`, so the labels could stop matching the names and priorities. It now adds them one at a time.
- `lease: renew and sweep race — exactly one wins` could fail against a correct store whose claims were slow. Its renews asked for one lease length, and the final sweeps wait for the last claim's lease to run out, so when the claims took longer than about three quarters of a lease, a renewed lease ran out before those sweeps and was swept. The renews now ask for a lease that outlives the final sweeps, and the test fails with `harness too slow` if one still runs out.

## 1.0.2 - 2026-11-22

**Fixed**
- `runStoreConformance` detects Jest. It looked for a global `jest` object, which Jest does not put on `globalThis` (it injects `jest` into each test file's scope), so under Jest it threw `InvalidOptionError` asking for `runner`. It now also recognises Jest by `JEST_WORKER_ID`. Passing `runner` explicitly still works.

## 1.0.1 - 2026-11-20

No code or behaviour changes.

**Changed**
- The npm package lists keywords, so it shows up in npm search.
- The README shows npm, CI, license, Node, security-policy, Snyk and docs badges.

## 1.0.0 - 2026-11-17

First published release.

**Added**
- `runStoreConformance`: checks a store against the store contract (claims, leases, fencing tokens, sweeping, release, cancel, pause, the store clock and the duplicate rules), registering its tests with node:test, Vitest or Jest.
- Every public declaration has a doc comment, and the public API is recorded in an API Extractor report.
