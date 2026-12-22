import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createStore } from '@sureq/store-builder';
import { runStoreConformance } from '@sureq/store-test';
import { afterAll, beforeAll, describe, it, vi } from 'vitest';
import { sqliteBackend } from '../src/backend.js';

// The whole conformance suite on a real file. Excluded from `npm test`; run with `npm run test:conformance`.
// Pods of one test must share a backend, so every store of the run opens the same file; tests keep apart by namespace.
// Above the kit's own longest limit: the kit enforces each test's time and reports it.
vi.setConfig({ testTimeout: 660_000, hookTimeout: 120_000 });

const dir = mkdtempSync(join(tmpdir(), 'sureq-sqlite-conf-'));
afterAll(() => rmSync(dir, { recursive: true, force: true }));

runStoreConformance({
  name: '@sureq/sqlite',
  runner: { describe, it, before: beforeAll, after: afterAll },
  createStore: async ({ clock }) => {
    const open = () => createStore(sqliteBackend({ path: join(dir, 'jobs.db'), busyTimeoutMs: 30_000, ...(clock && { clock: () => clock.now() }) }));
    const stores = [open()];
    return {
      store: stores[0]!,
      reopen: async () => {
        const store = open();
        stores.push(store);
        return store;
      },
      cleanup: async () => void (await Promise.all(stores.map((s) => s.close()))),
    };
  },
});
