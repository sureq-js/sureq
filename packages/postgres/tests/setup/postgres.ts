import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { TestProject } from 'vitest/node';

declare module 'vitest' {
  export interface ProvidedContext {
    pgUrl: string;
  }
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      const port = typeof address === 'object' && address ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

/**
 * No test connection may wait without bound: a test that times out leaves its statements and transactions running, and
 * a client of it left open in a transaction would otherwise make the next test (or the schema drop) wait on its locks
 * for ever, so the run never ends. These are database defaults; a store's own connection settings take precedence.
 */
async function boundWaits(url: string): Promise<void> {
  const { default: pg } = await import('pg');
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    await client.query(`ALTER DATABASE postgres SET statement_timeout = '60s'`);
    await client.query(`ALTER DATABASE postgres SET idle_in_transaction_session_timeout = '120s'`);
  } finally {
    await client.end();
  }
}

// Uses SUREQ_PG_URL when set; otherwise starts one throwaway embedded Postgres for the whole run and removes it
// afterwards. Test files read the URL through pgUrl() in tests/helpers/pg.ts.
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  const external = process.env['SUREQ_PG_URL'];
  if (external) {
    project.provide('pgUrl', external);
    return async () => {};
  }
  const { default: EmbeddedPostgres } = await import('embedded-postgres');
  const dir = await mkdtemp(join(tmpdir(), 'sureq-pg-'));
  let server: InstanceType<typeof EmbeddedPostgres> | undefined;
  let port: number;
  try {
    port = await freePort();
    server = new EmbeddedPostgres({
      databaseDir: join(dir, 'data'),
      user: 'postgres',
      password: 'postgres',
      port,
      persistent: false,
      // test files run in parallel and the suite peaks near 300 connections; twice that leaves room, the default of 100 is too few
      postgresFlags: ['-c', 'max_connections=600'],
      onLog: () => {},
      onError: () => {},
    });
    await server.initialise();
    await server.start();
    await boundWaits(`postgresql://postgres:postgres@127.0.0.1:${port}/postgres`);
  } catch (error) {
    await server?.stop().catch(() => {});
    await rm(dir, { recursive: true, force: true });
    throw error;
  }
  const started = server;
  project.provide('pgUrl', `postgresql://postgres:postgres@127.0.0.1:${port}/postgres`);
  return async () => {
    try {
      await started.stop();
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  };
}
