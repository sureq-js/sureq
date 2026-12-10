import type { Pool } from 'pg';
import type { ChangedSinceRequest, ChangedSinceResult, JobChange, JobState, Scope } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { query } from '../sql/query.js';
import { clockCte } from '../sql/clock.js';
import { quoteIdent } from '../sql/ident.js';
import { bad, checkChangedSince } from './validate.js';

/** What the change feed needs from the store. */
export interface ChangesContext {
  pool: Pool;
  schema: string;
  clock?: (() => number) | undefined;
}

const CURSOR = /^p:(\d{1,16}):([A-Za-z0-9_-]*)$/;
const decoder = new TextDecoder('utf-8', { fatal: true });

/** `p:<epochMicros>:<base64url(id)>`: the exact `updated_at` and id of the last change a page covered. */
function encodeCursor(us: number, id: string): string {
  return `p:${us}:${Buffer.from(id, 'utf8').toString('base64url')}`;
}

function parseCursor(cursor: string): { us: number; id: string } {
  const m = CURSOR.exec(cursor);
  const us = m ? Number(m[1]) : NaN;
  if (!m || !Number.isSafeInteger(us)) return bad('changedSince', 'cursor is not a cursor of this store');
  let id: string;
  try {
    id = decoder.decode(Buffer.from(m[2]!, 'base64url'));
  } catch {
    return bad('changedSince', 'cursor is not a cursor of this store');
  }
  if (encodeCursor(us, id) !== cursor) return bad('changedSince', 'cursor is not a cursor of this store');
  return { us, id };
}

/** An instant as integer epoch microseconds, rounded down. */
const micros = (expr: string): string => `floor(extract(epoch from ${expr}) * 1000000)::bigint`;

/**
 * One page of the jobs changed since `cursor`, each job once at its latest state, over `jobs_changed`. Rows are read in
 * index order, `(updated_at, id)`, after `(cursor time - lookbackMs, id)` at microsecond precision: with no lookback the
 * cursor's id too, so paging moves on across rows of one instant; with a lookback the whole instant is read again (a
 * start before the epoch is the epoch). A null cursor starts at store now minus `lookbackMs`. `updatedAt` is reported
 * in whole milliseconds. Superseded records are left out, and a deleted job leaves no row, so the feed does not report
 * it. Never expires: the feed is read from the rows themselves.
 */
export async function changedSince(ctx: ChangesContext, scope: Scope, req: ChangedSinceRequest): Promise<ChangedSinceResult> {
  checkChangedSince(scope, req);
  const from = req.cursor === null ? null : parseCursor(req.cursor);
  const params: unknown[] = [scope.namespace, scope.queue];
  const arg = (v: unknown): string => {
    params.push(v);
    return `$${params.length}`;
  };
  const clock = clockCte(params, ctx.clock);
  const start = arg(from?.us ?? null);
  const after = arg(from && req.lookbackMs === 0 ? from.id : '');
  const lookback = arg(req.lookbackMs);
  const limit = arg(req.limit);
  const sql = `WITH ${clock},
    b AS MATERIALIZED (SELECT GREATEST(COALESCE(${start}::numeric, ${micros('c.t')}) - ${lookback}::numeric * 1000, 0)::bigint AS us FROM c)
    SELECT r.id, r.state, r.attempt, r.rev, r.us, ${micros('(SELECT t FROM c)')} AS now FROM b LEFT JOIN LATERAL (
      SELECT id, state, attempt, rev, ${micros('updated_at')} AS us, updated_at FROM ${quoteIdent(ctx.schema)}.jobs
      WHERE namespace = $1 AND queue = $2 AND NOT superseded
        AND (updated_at, id) > (timestamptz 'epoch' + b.us * interval '1 microsecond', ${after}::text)
      ORDER BY updated_at, id LIMIT ${limit}) r ON true
    ORDER BY r.updated_at, r.id`;
  let rows: Record<string, unknown>[];
  try {
    rows = (await query(ctx.pool, sql, params)).rows;
  } catch (error) {
    throw mapPgError(error, 'changedSince', false);
  }
  const found = rows.filter((r) => r['id'] !== null);
  const changes: JobChange[] = found.map((r) => ({
    jobId: r['id'] as string,
    state: r['state'] as JobState,
    attempt: Number(r['attempt']),
    rev: Number(r['rev']),
    updatedAt: Math.floor(Number(r['us']) / 1000),
  }));
  const last = found.at(-1);
  const cursor = last ? encodeCursor(Number(last['us']), last['id'] as string) : (req.cursor ?? encodeCursor(Number(rows[0]?.['now']), ''));
  return { expired: false, changes, cursor, more: changes.length === req.limit };
}
