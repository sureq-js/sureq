import pg from 'pg';
import type { Pool, PoolClient } from 'pg';
import { InvalidOptionError } from '@sureq/core';

/** Where to connect: an existing pool or a connection string, exactly one. */
export interface ConnectionOptions {
  pool?: Pool;
  connectionString?: string;
}

/** A client held for one operation; always call `release`. */
export interface Lease {
  client: pg.ClientBase;
  /** Hands the connection back (pool) or ends it (own client). `broken` discards it instead of reusing it. */
  release(broken?: boolean): Promise<void>;
}

export function checkConnectionOptions(opts: ConnectionOptions): void {
  if ((opts.pool === undefined) === (opts.connectionString === undefined)) {
    throw new InvalidOptionError('@sureq/postgres', [
      { path: 'pool', code: 'conflict', message: 'Give exactly one of pool or connectionString' },
    ]);
  }
}

/** Takes a dedicated connection. */
export async function lease(opts: ConnectionOptions): Promise<Lease> {
  checkConnectionOptions(opts);
  if (opts.pool) {
    const client: PoolClient = await opts.pool.connect();
    return { client, release: async (broken = false) => client.release(broken) };
  }
  const client = new pg.Client({ connectionString: opts.connectionString });
  // A dropped connection must not become an unhandled 'error' event; the pending query rejects instead.
  client.on('error', () => {});
  await client.connect();
  return { client, release: () => client.end().catch(() => {}) };
}

/** Runs `work` on a leased connection and always releases it. */
export async function withLease<T>(opts: ConnectionOptions, work: (client: pg.ClientBase) => Promise<T>): Promise<T> {
  const held = await lease(opts);
  try {
    return await work(held.client);
  } finally {
    await held.release();
  }
}
