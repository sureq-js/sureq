import { randomBytes } from 'node:crypto';
import pg from 'pg';
import { inject } from 'vitest';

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

/** Test-only cleanup. */
export async function dropSchema(url: string, schema: string): Promise<void> {
  await withClient(url, async (client) => {
    await client.query(`DROP SCHEMA IF EXISTS ${client.escapeIdentifier(schema)} CASCADE`);
  });
}

export async function serverVersionNum(url: string): Promise<number> {
  return withClient(url, async (client) => {
    const result = await client.query<{ server_version_num: string }>(`SHOW server_version_num`);
    return Number(result.rows[0]?.server_version_num);
  });
}
