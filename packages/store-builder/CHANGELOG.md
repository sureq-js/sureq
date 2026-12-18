# @sureq/store-builder

## 1.1.0 - unreleased

**Added**
- `compareKeys(a, b)`: compares keys by code point, for a backend that sorts side records in JavaScript.

**Changed**
- The builder orders schedules by code point, the order the store contract names. It compared keys as JavaScript
  strings, which put a key with a character above U+FFFF before one from U+E000 to U+FFFF. A backend's `scanRecords`
  must order keys by code point too: `COLLATE "C"` in SQL, `compareKeys` in JavaScript.

## 1.0.0 - unreleased

First release of the store builder.

- `createStore(backend)`: a full SureQ store from a backend of 13 functions (jobs by id, a filtered scan, three
  counters, side records by key, and `transact`). The builder keeps the contract's rules: claims, leases, fencing
  tokens, retries, schedules, workers, attempt history and the reserved fields. It passes the full conformance suite
  of the frozen store contract with a plain backend and with an optimistic key-value backend.
- Helpers for backend authors: `matchJobs`, `jobColumns`, `encodeJob` and `decodeJob`.
