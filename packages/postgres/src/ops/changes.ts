import type { Pool } from 'pg';
import type { ChangedSinceRequest, ChangedSinceResult, JobChange, JobState, Scope } from '@sureq/core';
import { mapPgError } from '../errors.js';
import { query } from '../sql/query.js';
import { clockCte, epochMs } from '../sql/clock.js';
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

/** `p:<epochMs>:<base64url(id)>`: the store time and id of the last change a page covered. */
function encodeCursor(ms: number, id: string): string {
  return `p:${ms}:${Buffer.from(id, 'utf8').toString('base64url')}`;
}

function parseCursor(cursor: string): { ms: number; id: string } {
  const m = CURSOR.exec(cursor);
  const ms = m ? Number(m[1]) : NaN;
  if (!m || !Number.isSafeInteger(ms)) return bad('changedSince', 'cursor is not a cursor of this store');
  let id: string;
  try {
    id = decoder.decode(Buffer.from(m[2]!, 'base64url'));
  } catch {
    return bad('changedSince', 'cursor is not a cursor of this store');
  }
  if (encodeCursor(ms, id) !== cursor) return bad('changedSince', 'cursor is not a cursor of this store');
  return { ms, id };
}

/**
 * One page of the jobs changed since `cursor`, each job once at its latest state, over `jobs_changed`. Rows after
 * `(cursor time - lookbackMs, id)`: with no lookback the cursor's id too, so paging moves on across rows of one
 * millisecond; with a lookback the whole millisecond is read again. A null cursor starts at store now minus
 * `lookbackMs`. Superseded records are left out. Never expires: the feed is read from the rows themselves.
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
  const start = arg(from?.ms ?? null);
  const after = arg(from && req.lookbackMs === 0 ? from.id : '');
  const lookback = arg(req.lookbackMs);
  const limit = arg(req.limit);
  // `b.ms` is the millisecond to read from. `updated_at >= ...` bounds the index range; the row comparison, in the epoch
  // milliseconds a record reports, trims it to the cursor. The lateral join keeps one row, with store now, when nothing matched.
  const sql = `WITH ${clock},
    b AS MATERIALIZED (SELECT COALESCE(${start}::bigint, ${epochMs('c.t')}) - ${lookback}::bigint AS ms, ${epochMs('c.t')} AS now FROM c)
    SELECT b.now, r.id, r.state, r.attempt, r.rev, r.at FROM b LEFT JOIN LATERAL (
      SELECT id, state, attempt, rev, ${epochMs('updated_at')} AS at, updated_at FROM ${quoteIdent(ctx.schema)}.jobs
      WHERE namespace = $1 AND queue = $2 AND NOT superseded
        AND updated_at >= to_timestamp(b.ms / 1000.0)
        AND (${epochMs('updated_at')}, id) > (b.ms, ${after}::text)
      ORDER BY updated_at, id LIMIT ${limit}) r ON true
    ORDER BY r.updated_at, r.id`;
  let rows: Record<string, unknown>[];
  try {
    rows = (await query(ctx.pool, sql, params)).rows;
  } catch (error) {
    throw mapPgError(error, 'changedSince', false);
  }
  const changes: JobChange[] = rows
    .filter((r) => r['id'] !== null)
    .map((r) => ({
      jobId: r['id'] as string,
      state: r['state'] as JobState,
      attempt: Number(r['attempt']),
      rev: Number(r['rev']),
      updatedAt: Number(r['at']),
    }));
  const last = changes.at(-1);
  const cursor = last ? encodeCursor(last.updatedAt, last.jobId) : (req.cursor ?? encodeCursor(Number(rows[0]?.['now']), ''));
  return { expired: false, changes, cursor, more: changes.length === req.limit };
}
