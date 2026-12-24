import { randomBytes } from 'node:crypto';
import pg from 'pg';
import { inject } from 'vitest';
import { retryConflict } from '../../src/sql/query.js';

/** URL of the Postgres this run uses: SUREQ_PG_URL, else the embedded server started by the global setup. */
export async function pgUrl(): Promise<string> {
  return inject('pgUrl');
}

/** A new schema name that no other test uses. */
export function freshSchema(prefix = 't'): string {
  return `sq_${prefix}_${randomBytes(4).toString('hex')}`;
}

async function withClient<T>(url: string, run: (client: pg.Client) => Promise<T>): Promise<T> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    return await run(client);
  } finally {
    await client.end();
  }
}

const TEST_SCHEMA = /^sq_[a-z0-9_]+_[0-9a-f]{8}$/;

/** Test-only cleanup. Refuses any name freshSchema could not have produced: SUREQ_PG_URL may point at a shared database. */
export async function dropSchema(url: string, schema: string): Promise<void> {
  if (!TEST_SCHEMA.test(schema)) throw new Error(`Refusing to drop schema ${JSON.stringify(schema)}: not a freshSchema name`);
  await withClient(url, async (client) => {
    // a statement whose client a test closed can still be ending on the server, and deadlock with the drop
    await retryConflict(() => client.query(`DROP SCHEMA IF EXISTS ${client.escapeIdentifier(schema)} CASCADE`));
  });
}

export async function serverVersionNum(url: string): Promise<number> {
  return withClient(url, async (client) => {
    const result = await client.query<{ server_version_num: string }>(`SHOW server_version_num`);
    return Number(result.rows[0]?.server_version_num);
  });
}
