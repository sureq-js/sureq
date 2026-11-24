import { Queue } from '@sureq/core';
import { runStoreConformance } from '@sureq/store-test';
import { afterAll, beforeAll, describe, it, vi } from 'vitest';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// The whole conformance suite against Postgres. Excluded from `npm test`; run with `npm run test:conformance`.
// Pods of one test must share a backend, so every store of this run works on one migrated schema; tests keep apart by
// namespace, which the suite makes unique per test. The schema is dropped after the last test.
vi.setConfig({ testTimeout: 120_000, hookTimeout: 120_000 });

let shared: Promise<{ url: string; schema: string }> | undefined;

function backend(): Promise<{ url: string; schema: string }> {
  shared ??= (async () => {
    const url = await pgUrl();
    const schema = freshSchema('conf');
    await migrate({ connectionString: url, schema });
    return { url, schema };
  })();
  return shared;
}

afterAll(async () => {
  if (!shared) return;
  const { url, schema } = await shared;
  await dropSchema(url, schema);
});

function conformance(name: string, listen: boolean, groups: string[]): void {
  runStoreConformance({
    name,
    runner: { describe, it, before: beforeAll, after: afterAll },
    groups,
    createStore: async (ctx) => {
      const { url, schema } = await backend();
      const make = (): PostgresStore =>
        new PostgresStore({
          connectionString: url,
          schema,
          ...(!listen && { listen: false }),
          ...(ctx.clock && { clock: () => ctx.clock!.now() }),
        });
      const store = make();
      await store.open();
      const reopened: PostgresStore[] = [];
      return {
        store,
        reopen: async () => {
          const next = make();
          reopened.push(next);
          return next;
        },
        cleanup: async () => {
          await Promise.all([store, ...reopened].map((s) => s.close()));
        },
      };
    },
    core: (store, { namespace, queue }) => new Queue(queue, { store, namespace, logger: false }),
  });
}

// wake-ups over LISTEN/NOTIFY, with the opt-in stress group too
conformance('PostgresStore', true, ['stress']);
// polling only
conformance('PostgresStore (listen: false)', false, []);
