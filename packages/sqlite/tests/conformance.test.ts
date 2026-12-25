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
// GitHub's Windows machines are over ten times slower on the file, so there the kit runs a fifth of the repeats (20k jobs
// instead of 100k) with longer leases and limits.
const slow = process.platform === 'win32';
vi.setConfig({ testTimeout: slow ? 1_860_000 : 660_000, hookTimeout: 120_000 });

const dir = mkdtempSync(join(tmpdir(), 'sureq-sqlite-conf-'));
afterAll(() => rmSync(dir, { recursive: true, force: true }));

runStoreConformance({
  name: '@sureq/sqlite',
  ...(slow && { iterations: 40, timeScale: 3 }),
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
