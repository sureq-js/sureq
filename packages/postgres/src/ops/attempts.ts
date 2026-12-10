import { epochMs } from '../sql/clock.js';
import { ts } from './add-sql.js';

// The attempt-history rows every job write shares: opening a running row (claim), closing a row (the finishing writes,
// cancel, sweep) and the cap on rows kept per job. Each builds CTEs for one statement, so the job change and its
// attempt rows commit together. The CTEs of a statement all read the snapshot taken before it, so the cap is computed
// from the rows as they were plus the one row the write opens or closes, never from rows a sibling CTE writes.

/** Attempt rows kept per job when a request does not name a cap. */
export const DEFAULT_MAX_ATTEMPT_ROWS = 50;

/** The `history` field of a request: absent means on with the default cap. */
export type HistoryOption = false | { max?: number | undefined } | undefined;

/** The cap of a `history` option: its `max`, else the default. */
export function historyMax(history: HistoryOption): number {
  return (history ? history.max : undefined) ?? DEFAULT_MAX_ATTEMPT_ROWS;
}

const COLUMNS = `job_seq, token, namespace, queue, job_id, format_version, attempt, cycle, worker_id, host, started_at,
  finished_at, duration_ms, wait_ms, batch_id, held_ms, outcome, ended_by, error, reason, paused_ms, last_renew_at`;

/**
 * `name`: the attempt rows the cap drops, as `(job_seq, token)`. `jobs` names a relation with one row per job the write
 * touches, with columns `seq` (the job) and `token` (the attempt the write opens or closes); `when` is an SQL condition
 * on it (alias `j`) that says whether the cap applies to that job. As the memory store does, the cap counts the job's
 * rows after the write (the old ones plus the opened or closed one) and, while more than `max` remain, drops the oldest
 * closed row by token. A running row is never dropped. With `mode: 'close'` the closed row counts as closed, so it can
 * be the one dropped when every older row is still running; the close must then write nothing (see `closeAttemptCte`).
 */
export function capCte(
  name: string,
  opts: { schema: string; jobs: string; max: string; mode: 'open' | 'close'; when?: string },
): string {
  const attempts = ts(opts.schema, 'attempts');
  const own = opts.mode === 'close' ? 'UNION ALL SELECT j.token' : '';
  return `${name} AS MATERIALIZED (
      SELECT j.seq AS job_seq, d.token
      FROM ${opts.jobs} j
      CROSS JOIN LATERAL (
        SELECT x.token FROM (
          SELECT a.token FROM ${attempts} a WHERE a.job_seq = j.seq AND a.token <> j.token AND a.outcome <> 'running'
          ${own}) x
        ORDER BY x.token
        LIMIT GREATEST(0, (SELECT count(*) FROM ${attempts} a WHERE a.job_seq = j.seq AND a.token <> j.token) + 1 - ${opts.max})
      ) d
      WHERE ${opts.when ?? 'true'})`;
}

/** The number of rows the cap `dropped` takes from the job whose seq is the SQL expression `seq`. */
export function droppedCount(dropped: string, seq: string): string {
  return `(SELECT count(*) FROM ${dropped} d WHERE d.job_seq = ${seq})`;
}

/** `name`: deletes the attempt rows the cap `dropped` chose. */
export function trimCte(name: string, schema: string, dropped: string): string {
  return `${name} AS (
      DELETE FROM ${ts(schema, 'attempts')} a USING ${dropped} d WHERE a.job_seq = d.job_seq AND a.token = d.token)`;
}

/**
 * `name`: inserts the running row of each attempt a claim opened. `source` has one row per claimed job, with the
 * record's columns after the claim (`seq`, `token`, `id`, `format_version`, `attempt`, `redrive_count`) and `run_at` as
 * epoch ms (the time the job waited for). `t` is the statement clock, `workerId` and `host` SQL values.
 */
export function openAttemptCte(
  name: string,
  opts: { schema: string; source: string; scope: [string, string]; t: string; workerId: string; host: string },
): string {
  const { t } = opts;
  return `${name} AS (
      INSERT INTO ${ts(opts.schema, 'attempts')} (${COLUMNS})
      SELECT s.seq, s.token, ${opts.scope[0]}, ${opts.scope[1]}, s.id, s.format_version, s.attempt, s.redrive_count,
        ${opts.workerId}, ${opts.host}, ${t}, NULL, NULL, ${epochMs(t)} - s.run_at, NULL, NULL, 'running', NULL, NULL, NULL,
        NULL, ${t}
      FROM ${opts.source} s)`;
}

/** How an attempt ended, as SQL values. */
export interface AttemptEndSql {
  outcome: string;
  endedBy: string;
  error: string;
  reason: string;
}

/**
 * `name`: closes the row of the attempt each job of `source` held, as every closer does: a missing row is inserted,
 * built from the record, and closed; an open row is closed; a row already closed is left alone. `pausedMs` (SQL, may be
 * NULL) is written only when the row is closed here. A row the cap `dropped` is not written at all. `source` has the
 * record's columns before the close: `seq`, `token`, `id`, `format_version`, `attempt`, `redrive_count`, `lease_owner`,
 * `worker_id`, and `started_at` and `run_at` as timestamps.
 */
export function closeAttemptCte(
  name: string,
  opts: { schema: string; source: string; scope: [string, string]; t: string; end: AttemptEndSql; pausedMs: string; dropped?: string },
): string {
  const { t, end } = opts;
  const now = epochMs(t);
  const started = `COALESCE(s.started_at, ${t})`;
  const kept = opts.dropped ? `AND NOT EXISTS (SELECT 1 FROM ${opts.dropped} d WHERE d.job_seq = s.seq AND d.token = s.token)` : '';
  return `${name} AS (
      INSERT INTO ${ts(opts.schema, 'attempts')} AS a (${COLUMNS})
      SELECT s.seq, s.token, ${opts.scope[0]}, ${opts.scope[1]}, s.id, s.format_version, s.attempt, s.redrive_count,
        COALESCE(s.lease_owner, s.worker_id, ''), NULL, ${started}, ${t}, ${now} - ${epochMs(started)},
        GREATEST(0, ${epochMs(started)} - ${epochMs('s.run_at')}), NULL, NULL, ${end.outcome}, ${end.endedBy}, ${end.error},
        ${end.reason}, ${opts.pausedMs}, ${started}
      FROM ${opts.source} s
      WHERE true ${kept}
      ON CONFLICT (job_seq, token) DO UPDATE SET outcome = EXCLUDED.outcome, ended_by = EXCLUDED.ended_by,
        error = EXCLUDED.error, reason = EXCLUDED.reason, finished_at = ${t}, duration_ms = ${now} - ${epochMs('a.started_at')},
        paused_ms = COALESCE(EXCLUDED.paused_ms, a.paused_ms)
      WHERE a.outcome = 'running')`;
}

/**
 * `name`: closes only an open row of the attempt each job of `source` (columns `seq`, `token`) held; inserts nothing
 * and caps nothing.
 */
export function closeOpenAttemptCte(name: string, opts: { schema: string; source: string; t: string; end: AttemptEndSql }): string {
  const { t, end } = opts;
  return `${name} AS (
      UPDATE ${ts(opts.schema, 'attempts')} a SET outcome = ${end.outcome}, ended_by = ${end.endedBy}, error = ${end.error},
        reason = ${end.reason}, finished_at = ${t}, duration_ms = ${epochMs(t)} - ${epochMs('a.started_at')}
      FROM ${opts.source} s
      WHERE a.job_seq = s.seq AND a.token = s.token AND a.outcome = 'running')`;
}
