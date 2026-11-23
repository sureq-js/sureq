import type { Pool } from 'pg';
import type { JobRecord, Scope } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { clockCte } from '../sql/clock.js';
import { quoteIdent } from '../sql/ident.js';
import { jobColumnsAt, toJobRecord } from './rows.js';
import { HISTORY_KEY, checkId, checkScope } from './validate.js';

/** What the reads need from the store. */
export interface ReadContext {
  pool: Pool;
  schema: string;
  clock?: (() => number) | undefined;
}

/**
 * One job by id, or null: the live row under that id, one statement over `jobs_id_lookup`. A superseded record lives
 * under `id#<seq>`, an id no job can have, so asking for one finds nothing.
 */
export async function get(ctx: ReadContext, scope: Scope, id: string): Promise<JobRecord | null> {
  checkScope('get', scope);
  checkId('get', id);
  if (HISTORY_KEY.test(id)) return null;
  const params: unknown[] = [scope.namespace, scope.queue, id];
  const sql = `WITH ${clockCte(params, ctx.clock)}
    SELECT ${jobColumnsAt('(SELECT t FROM c)')} FROM ${quoteIdent(ctx.schema)}.jobs
    WHERE namespace = $1 AND queue = $2 AND id = $3 ORDER BY seq DESC LIMIT 1`;
  let row: Record<string, unknown> | undefined;
  try {
    row = (await ctx.pool.query(sql, params)).rows[0];
  } catch (error) {
    throw mapPgError(error, 'get', false);
  }
  return row ? toJobRecord(row, 'get') : null;
}
