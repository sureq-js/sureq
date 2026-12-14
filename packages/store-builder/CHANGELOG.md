# @sureq/store-builder

## 1.0.0 - unreleased

First release of the store builder.

- `createStore(backend)`: a full SureQ store from a backend of 13 functions (jobs by id, a filtered scan, three
  counters, side records by key, and `transact`). The builder keeps the contract's rules: claims, leases, fencing
  tokens, retries, schedules, workers, attempt history and the reserved fields. It passes the full conformance suite
  of the frozen store contract with a plain backend and with an optimistic key-value backend.
- Helpers for backend authors: `matchJobs`, `jobColumns`, `encodeJob` and `decodeJob`.
