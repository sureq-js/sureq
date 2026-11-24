# Changelog

All notable changes to `@sureq/store-test`, the conformance suite for SureQ stores. It is versioned on its own; its
`@sureq/core` peer dependency says which core versions it works with. Core's own changes are in
[packages/core/CHANGELOG.md](../core/CHANGELOG.md).

## Unreleased

**Added**
- `workers: re-register keeps the first startedAt`: registering again under the same id keeps the record's `startedAt` and replaces everything else; a record that is gone starts over.
- The `reserved` group: reserved job and schedule fields and `ext` kept unchanged, release reasons, `dataVersion` patch, `pausedMs` on attempts, schedule `firstJob`, batch and ending fires, and unknown request fields rejected with `StoreRequestError`. A store written against 1.0 must keep the reserved fields and reject unknown fields to pass it.

**Fixed**
- `dlq: list filters by reason, age and name in dead-letter order` failed now and then on stores whose concurrent adds can commit out of order, such as SQL stores. It added its five jobs at once and then labelled them by `seq`, so the labels could stop matching the names and priorities. It now adds them one at a time.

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
