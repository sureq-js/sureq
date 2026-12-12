import type { Store } from '@sureq/core';
import { BuiltStore } from './rules/store.js';
import type { StoreBackend } from './types.js';

/**
 * A full SureQ store, with every method of the store contract, built from a small backend. The store keeps every rule
 * (fencing, duplicates, retention, sweep, dead letters, schedules, the worker registry); the backend only stores records
 * and runs transactions. Each call is one `backend.transact`, under its queue's lock (namespace-wide calls lock the
 * namespace), and reads the clock once with `tx.now()`.
 *
 * Capabilities: `transactions` is always true; `notify` is true when the backend has both `subscribe` and `notify`;
 * `durable`, `shared`, `skipLocked` (default false) and `limits` come from `backend.capabilities`.
 */
export function createStore(backend: StoreBackend): Store {
  return new BuiltStore(backend);
}
