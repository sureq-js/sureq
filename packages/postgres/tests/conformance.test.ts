import { randomBytes } from 'node:crypto';
import { Queue } from '@sureq/core';
import { runStoreConformance, type ExternalTransactions, type TestTransaction } from '@sureq/store-test';
import pg from 'pg';
import { afterAll, beforeAll, describe, it, vi } from 'vitest';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// The whole conformance suite against Postgres. Excluded from `npm test`; run with `npm run test:conformance`.
// Pods of one test must share a backend, so every store of this run works on one migrated schema; tests keep apart by
// namespace, which the suite makes unique per test. The schema is dropped after the last test.
// Above the kit's own longest limit (600 s, the 100k claim): the kit enforces each test's time and reports it; a runner
// limit below it cut that test off on GitHub's slower runners.
vi.setConfig({ testTimeout: 660_000, hookTimeout: 120_000 });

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

// The database the foreign-transaction test opens its transaction on: created once per run, dropped after the last test.
let foreignDb: Promise<string> | undefined;

function foreignUrl(): Promise<string> {
  foreignDb ??= (async () => {
    const { url } = await backend();
    const name = `sureq_foreign_${randomBytes(4).toString('hex')}`;
    await withAdmin(url, (c) => c.query(`CREATE DATABASE ${c.escapeIdentifier(name)}`));
    const out = new URL(url);
    out.pathname = `/${name}`;
    return out.toString();
  })();
  return foreignDb;
}

async function withAdmin<T>(url: string, run: (c: pg.Client) => Promise<T>): Promise<T> {
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  try {
    return await run(c);
  } finally {
    await c.end();
  }
}

// Every client the transaction factory opened; the ones a test did not end are ended after the last test.
const clients = new Set<pg.Client>();

async function connect(url: string): Promise<pg.Client> {
  const c = new pg.Client({ connectionString: url });
  // a backend terminated under a test must not crash the worker
  c.on('error', () => {});
  clients.add(c);
  try {
    await c.connect();
  } catch (err) {
    clients.delete(c);
    throw err;
  }
  return c;
}

async function end(c: pg.Client): Promise<void> {
  if (!clients.delete(c)) return;
  await c.end();
}

/** A transaction on `url`; commit or rollback ends its client, which also ends a transaction left open. */
async function beginOn(url: string, isolation: 'read committed' | 'serializable' = 'read committed'): Promise<TestTransaction> {
  const c = await connect(url);
  try {
    await c.query(`BEGIN ISOLATION LEVEL ${isolation === 'serializable' ? 'SERIALIZABLE' : 'READ COMMITTED'}`);
  } catch (err) {
    await end(c);
    throw err;
  }
  const finish = (sql: string) => async (): Promise<void> => {
    try {
      await c.query(sql);
    } finally {
      await end(c);
    }
  };
  return { handle: c, commit: finish('COMMIT'), rollback: finish('ROLLBACK') };
}

const externalTransactions: ExternalTransactions = {
  begin: async (opts) => beginOn((await backend()).url, opts?.isolation),
  async autocommit() {
    const c = await connect((await backend()).url);
    return { handle: c, close: () => end(c) };
  },
  foreign: async () => beginOn(await foreignUrl()),
};

afterAll(async () => {
  await Promise.all([...clients].map((c) => end(c).catch(() => {})));
  // a foreign database that failed to be created has nothing to drop, and the shared schema is still dropped
  const foreign = foreignDb ? await foreignDb.catch(() => null) : null;
  if (foreign !== null) {
    const { url } = await backend();
    const name = new URL(foreign).pathname.slice(1);
    await withAdmin(url, async (c) => {
      await c.query('SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()', [name]);
      await c.query(`DROP DATABASE IF EXISTS ${c.escapeIdentifier(name)}`);
    });
  }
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
    externalTransactions,
  });
}

// wake-ups over LISTEN/NOTIFY, with the opt-in stress group too
conformance('PostgresStore', true, ['stress']);
// polling only
conformance('PostgresStore (listen: false)', false, []);
