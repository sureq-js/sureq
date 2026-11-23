import type {
  EnsureNamespaceMetaRequest, EnsureNamespaceMetaResult, HeartbeatWorkerRequest, ListWorkersResult, NamespaceScope,
  RegisterWorkerRequest, RegisterWorkerResult, StoreMeta, WorkerRecord, WorkerStatus,
} from '@sureq/core';
import { mapPgError } from '../errors.js';
import { clockCte, epochMs } from '../sql/clock.js';
import { query } from '../sql/query.js';
import { ts } from './add-sql.js';
import type { ReadContext } from './read.js';
import {
  checkEnsureMeta, checkHeartbeatWorker, checkListWorkers, checkNamespace, checkPurgeWorkers, checkRegisterWorker, checkWorkerId,
} from './validate-registry.js';

// The worker registry and the namespace format record. Every operation is one statement in autocommit, on the
// statement clock, and touches only the rows of its own namespace.

const T = '(SELECT t FROM c)';

async function run(ctx: ReadContext, op: string, sql: string, params: unknown[], write: boolean): Promise<Record<string, unknown>[]> {
  try {
    return (await query(ctx.pool, sql, params)).rows as Record<string, unknown>[];
  } catch (error) {
    throw mapPgError(error, op, write);
  }
}

const WORKER_COLUMNS = `worker_id, queues, names, concurrency, active_jobs, status, sureq_version, format_version, host, pid, labels,
  scheduler, ${epochMs('started_at')} AS started_at, ${epochMs('last_heartbeat_at')} AS last_heartbeat_at, heartbeat_interval_ms`;

function toWorkerRecord(r: Record<string, unknown>): WorkerRecord {
  return {
    workerId: String(r['worker_id']),
    queues: r['queues'] as string[],
    names: (r['names'] as (string | null)[] | null) ?? null,
    concurrency: Number(r['concurrency']),
    sureqVersion: String(r['sureq_version']),
    formatVersion: Number(r['format_version']),
    heartbeatIntervalMs: Number(r['heartbeat_interval_ms']),
    host: String(r['host']),
    pid: r['pid'] === null ? null : Number(r['pid']),
    labels: r['labels'] as Record<string, string>,
    scheduler: r['scheduler'] === true,
    activeJobs: Number(r['active_jobs']),
    status: r['status'] as WorkerStatus,
    startedAt: Number(r['started_at']),
    lastHeartbeatAt: Number(r['last_heartbeat_at']),
  };
}

/**
 * Creates or replaces a worker's record at store time. A re-register by the same worker id keeps the first
 * `started_at` and starts the rest over: no active jobs, `running`.
 */
export async function registerWorker(ctx: ReadContext, ns: NamespaceScope, req: RegisterWorkerRequest): Promise<RegisterWorkerResult> {
  checkRegisterWorker(ns, req);
  const params: unknown[] = [
    ns.namespace, req.workerId, req.queues, req.names ?? null, req.concurrency, req.sureqVersion, req.formatVersion, req.host, req.pid,
    JSON.stringify(req.labels), req.scheduler, req.heartbeatIntervalMs,
  ];
  const sql = `WITH ${clockCte(params, ctx.clock)}
    INSERT INTO ${ts(ctx.schema, 'workers')} AS w (namespace, worker_id, queues, names, concurrency, active_jobs, status, sureq_version,
      format_version, host, pid, labels, scheduler, started_at, last_heartbeat_at, heartbeat_interval_ms)
    SELECT $1, $2, $3::text[], $4::text[], $5, 0, 'running', $6, $7, $8, $9, $10::jsonb, $11, t, t, $12 FROM c
    ON CONFLICT (namespace, worker_id) DO UPDATE SET queues = EXCLUDED.queues, names = EXCLUDED.names,
      concurrency = EXCLUDED.concurrency, active_jobs = 0, status = 'running', sureq_version = EXCLUDED.sureq_version,
      format_version = EXCLUDED.format_version, host = EXCLUDED.host, pid = EXCLUDED.pid, labels = EXCLUDED.labels,
      scheduler = EXCLUDED.scheduler, last_heartbeat_at = EXCLUDED.last_heartbeat_at,
      heartbeat_interval_ms = EXCLUDED.heartbeat_interval_ms
    RETURNING ${epochMs('w.started_at')} AS started_at, ${epochMs('w.last_heartbeat_at')} AS now`;
  const [row] = await run(ctx, 'registerWorker', sql, params, true);
  return { startedAt: Number(row!['started_at']), now: Number(row!['now']) };
}

/** Refreshes a worker's record at store time; `ok: false` when there is none (the worker registers again). */
export async function heartbeatWorker(ctx: ReadContext, ns: NamespaceScope, req: HeartbeatWorkerRequest): Promise<{ ok: boolean }> {
  checkHeartbeatWorker(ns, req);
  const params: unknown[] = [ns.namespace, req.workerId, req.activeJobs, req.concurrency, req.status, req.scheduler];
  const sql = `WITH ${clockCte(params, ctx.clock)}
    UPDATE ${ts(ctx.schema, 'workers')} SET active_jobs = $3, concurrency = $4, status = $5, scheduler = $6, last_heartbeat_at = ${T}
    WHERE namespace = $1 AND worker_id = $2 RETURNING 1 AS ok`;
  return { ok: (await run(ctx, 'heartbeatWorker', sql, params, true)).length > 0 };
}

export async function unregisterWorker(ctx: ReadContext, ns: NamespaceScope, req: { workerId: string }): Promise<void> {
  checkWorkerId('unregisterWorker', ns, req);
  const sql = `DELETE FROM ${ts(ctx.schema, 'workers')} WHERE namespace = $1 AND worker_id = $2`;
  await run(ctx, 'unregisterWorker', sql, [ns.namespace, req.workerId], true);
}

/** The namespace's worker records by worker id (only those serving `queue` when given), with store time. */
export async function listWorkers(ctx: ReadContext, ns: NamespaceScope, req: { queue?: string }): Promise<ListWorkersResult> {
  checkListWorkers(ns, req);
  const params: unknown[] = [ns.namespace, req.queue ?? null];
  const sql = `WITH ${clockCte(params, ctx.clock)}
    SELECT ${epochMs(T)} AS store_now, w.* FROM c LEFT JOIN LATERAL (
      SELECT ${WORKER_COLUMNS} FROM ${ts(ctx.schema, 'workers')}
      WHERE namespace = $1 AND ($2::text IS NULL OR $2::text = ANY(queues))) w ON true
    ORDER BY w.worker_id`;
  const rows = await run(ctx, 'listWorkers', sql, params, false);
  return {
    workers: rows.filter((r) => r['worker_id'] !== null).map(toWorkerRecord),
    now: Number(rows[0]!['store_now']),
  };
}

/**
 * Deletes up to `limit` records whose last heartbeat is older than `staleIntervals` of their own heartbeat interval,
 * oldest heartbeat first. A record a concurrent heartbeat holds is left for the next call.
 */
export async function purgeWorkers(ctx: ReadContext, ns: NamespaceScope, req: { staleIntervals: number; limit: number }): Promise<{ removed: number }> {
  checkPurgeWorkers(ns, req);
  const params: unknown[] = [ns.namespace, req.staleIntervals, req.limit];
  const workers = ts(ctx.schema, 'workers');
  const sql = `WITH ${clockCte(params, ctx.clock)},
    stale AS (
      SELECT worker_id FROM ${workers}
      WHERE namespace = $1 AND ${epochMs('last_heartbeat_at')}::numeric < ${epochMs(T)}::numeric - $2::numeric * heartbeat_interval_ms
      ORDER BY last_heartbeat_at, worker_id LIMIT $3 FOR UPDATE SKIP LOCKED),
    del AS (DELETE FROM ${workers} w USING stale WHERE w.namespace = $1 AND w.worker_id = stale.worker_id RETURNING 1)
    SELECT count(*)::int AS removed FROM del`;
  const [row] = await run(ctx, 'purgeWorkers', sql, params, true);
  return { removed: Number(row?.['removed'] ?? 0) };
}

/**
 * Creates the namespace's format record at `current`, or raises a stored format that this pod reads
 * (`minReadable <= stored < current`) to `current`; never lowers it. One `INSERT ... ON CONFLICT DO UPDATE ... WHERE`
 * decides it: concurrent callers serialise on the row, so exactly one creates it and at most one raises it to a given
 * version. When the statement changed nothing, the stored version is read in a second statement (the row is committed
 * by then: the insert waited for it).
 */
export async function ensureNamespaceMeta(ctx: ReadContext, ns: NamespaceScope, req: EnsureNamespaceMetaRequest): Promise<EnsureNamespaceMetaResult> {
  checkEnsureMeta(ns, req);
  const op = 'ensureNamespaceMeta';
  const meta = ts(ctx.schema, 'namespace_meta');
  const params: unknown[] = [ns.namespace, req.current, req.minReadable, req.maxReadable, req.sureqVersion];
  const sql = `WITH ${clockCte(params, ctx.clock)}
    INSERT INTO ${meta} AS m (namespace, format_version, min_readable, max_readable, created_by, last_raised_by, created_at, updated_at)
    SELECT $1, $2, $3, $4, $5, $5, t, t FROM c
    ON CONFLICT (namespace) DO UPDATE SET format_version = EXCLUDED.format_version, min_readable = EXCLUDED.min_readable,
      max_readable = EXCLUDED.max_readable, last_raised_by = EXCLUDED.last_raised_by, updated_at = EXCLUDED.updated_at
    WHERE m.format_version >= $3 AND m.format_version < $2
    RETURNING m.format_version, (m.xmax = 0) AS created`;
  const [row] = await run(ctx, op, sql, params, true);
  if (row) return { formatVersion: Number(row['format_version']), created: row['created'] === true, raised: row['created'] !== true };
  const [stored] = await run(ctx, op, `SELECT format_version FROM ${meta} WHERE namespace = $1`, [ns.namespace], false);
  return { formatVersion: Number(stored!['format_version']), created: false, raised: false };
}

/** The namespace's format record, or null when there is none. */
export async function getNamespaceMeta(ctx: ReadContext, ns: NamespaceScope): Promise<StoreMeta | null> {
  checkNamespace('getNamespaceMeta', ns);
  const sql = `SELECT format_version, created_by, last_raised_by, ${epochMs('updated_at')} AS updated_at
    FROM ${ts(ctx.schema, 'namespace_meta')} WHERE namespace = $1`;
  const [row] = await run(ctx, 'getNamespaceMeta', sql, [ns.namespace], false);
  if (!row) return null;
  return {
    formatVersion: Number(row['format_version']),
    createdBy: String(row['created_by']),
    lastRaisedBy: String(row['last_raised_by']),
    updatedAt: Number(row['updated_at']),
  };
}
