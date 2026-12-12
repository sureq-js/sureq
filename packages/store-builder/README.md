# @sureq/store-builder

Builds a full SureQ store from a small backend. You write the storage: jobs by id, a filtered scan, three counters,
side records by key, and a transaction that commits or rolls back. The builder adds the store contract's rules on
top: claims, leases, fencing tokens, retries, schedules, workers and the rest.

> **Experimental until 1.1.** The backend interface may change in a minor release before 1.1, like the store
> contract. Every change is listed in the CHANGELOG.

```
npm install @sureq/store-builder @sureq/core
```

```ts
import { createStore, type StoreTx } from '@sureq/store-builder';

// Stand-ins for your database code. Inside a transaction, a StoreTx has 10 operations: now, the job calls,
// nextCounter and the side record calls.
declare function connect(): Promise<void>;
declare function disconnect(): Promise<void>;
declare function inTransaction<T>(lockKey: string, fn: (tx: StoreTx) => Promise<T>): Promise<T>;

export const store = createStore({
  capabilities: { durable: true, shared: true },
  open: connect,
  close: disconnect,
  // Run fn as one all-or-nothing unit, one at a time per lock.
  transact: (lock, fn) => inTransaction(`${lock.namespace}|${lock.queue ?? ''}`, fn),
});
```

`store` is a full `Store`: pass it as a queue's `store` option, and run `@sureq/store-test` against it.

The package also exports the helpers a first backend needs: `matchJobs`, the reference filter, order and paging for a
job scan; `jobColumns`, the flat fields a scan filters and orders on; and `encodeJob` / `decodeJob`, a job record to and
from text with byte arrays kept.

## Documentation

The full guide, with a Postgres backend, the tables and the rules `transact` must keep, is
[Writing a store with createStore](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/04-create-store.md).
For a key-value database, see [Using a key-value database](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/05-key-value-store.md).
The store contract is in [Stores](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/01-store-contract.md),
and the guide to writing a store by hand is
[Writing your own store](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/02-writing-your-own.md).
