# @sureq/store-builder

## 1.2.0 - Unreleased

**Added**
- `StoreTx.countJobs(scope, scan)`, optional: how many jobs match a scan. Core asks for counts after every finished
  job, and a backend without it answers by reading every job of the queue, which limits a worker to tens of jobs a
  second on a queue of a few thousand. A backend without `countJobs` works as before.
- `StoreTx.scanRetention(scope, scan)` and the type `RetentionScan`, optional: the finished jobs a retention pass may
  delete. A backend without it works as before, and reads every finished job of the state for each page.
- `stats` also counts dead letters per reason, with one more `countJobs` per reason while there are any.
- `StoreBackend.read(lock, fn)`, optional: runs the calls that only read (`get`, `list`, `counts`, `stats`, `isPaused`,
  attempts, schedules, workers) without the queue's lock, so they do not wait for writers. A backend without it works
  as before.

**Fixed**
- The README's links to the guide pages.
- One call moves at most 200 due delayed jobs to waiting, not all of them. A large backlog in one transaction held the
  queue's lock for longer than a lease lasts, so jobs that were running ran again elsewhere. The due jobs not moved yet
  still count, list and are claimed as waiting, in the same order.
- Retention by count now also deletes superseded records, the finished records of ids that were used again. It keeps the
  newest N of them, apart from the newest N jobs; before, only an age deleted them. A backend needs no change.

## 1.1.0 - 2026-12-22

**Added**
- `compareKeys(a, b)`: compares keys by code point, for a backend that sorts side records in JavaScript.

**Changed**
- The builder orders schedules by code point, the order the store contract names. It compared keys as JavaScript
  strings, which put a key with a character above U+FFFF before one from U+E000 to U+FFFF. A backend's `scanRecords`
  must order keys by code point too: `COLLATE "C"` in SQL, `compareKeys` in JavaScript.

## 1.0.0 - 2026-12-14

First release of the store builder.

- `createStore(backend)`: a full SureQ store from a backend of 13 functions (jobs by id, a filtered scan, three
  counters, side records by key, and `transact`). The builder keeps the contract's rules: claims, leases, fencing
  tokens, retries, schedules, workers, attempt history and the reserved fields. It passes the full conformance suite
  of the frozen store contract with a plain backend and with an optimistic key-value backend.
- Helpers for backend authors: `matchJobs`, `jobColumns`, `encodeJob` and `decodeJob`.
