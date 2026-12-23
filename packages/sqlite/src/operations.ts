import type Database from 'better-sqlite3';
import type { JobRecord, Scope } from '@sureq/core';
import { decodeJob, encodeJob, jobColumns, type JobScan, type RetentionScan, type StoreTx } from '@sureq/store-builder';

/** runAt -> run_at */
const snake = (name: string): string => name.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`);
/** A namespace-wide record has queue null; stored as '', which no real queue is. */
const q = (queue: string | null): string => queue ?? '';

const JOB = 'namespace = ? AND queue = ? AND id = ?';
const RECORD = 'kind = ? AND namespace = ? AND queue = ? AND key = ?';

/** The WHERE clause of a job scan, exactly as the builder's `matchJobs` filters. */
function where(scope: Scope, scan: JobScan): { sql: string; params: unknown[] } {
  const parts = ['namespace = ?', 'queue = ?'];
  const params: unknown[] = [scope.namespace, scope.queue];
  const add = (sql: string, ...values: unknown[]): void => {
    parts.push(sql);
    params.push(...values);
  };
  if (scan.state !== undefined) add('state = ?', scan.state);
  // one JSON parameter, so the statement text does not depend on how many names there are
  if (scan.names) add(`(name IN (SELECT value FROM json_each(?))${scan.names.includes(null) ? ' OR name IS NULL' : ''})`, JSON.stringify(scan.names));
  if (scan.holdsKey !== undefined) add('singleton_held = 1 AND singleton_key = ?', scan.holdsKey);
  // in claim order the + keeps SQLite on the claim index; the due index would sort every due job for one page
  if (scan.runAtAtMost !== undefined) add(`${scan.order?.by === 'queue' ? '+' : ''}run_at <= ?`, scan.runAtAtMost);
  if (scan.leaseExpiresAtAtMost !== undefined) add('lease_expires_at <= ?', scan.leaseExpiresAtAtMost);
  if (scan.claim) add('lease_owner = ? AND claim_id = ?', scan.claim.owner, scan.claim.claimId);
  if (scan.formatAtMost !== undefined) add('format_version <= ?', scan.formatAtMost);
  if (scan.deadLetter) {
    add('dead_letter_at IS NOT NULL');
    if (scan.deadLetter.reason !== undefined) add('dead_letter_reason = ?', scan.deadLetter.reason);
    if (scan.deadLetter.atAtMost !== undefined) add('dead_letter_at <= ?', scan.deadLetter.atAtMost);
  }
  return { sql: parts.join(' AND '), params };
}

/** The builder's `name` / `excludeNames` filter of a retention scan; an unnamed job is never excluded. */
function namesOf(scan: RetentionScan): { sql: string; params: unknown[] } {
  const parts: string[] = [];
  const params: unknown[] = [];
  if (scan.name !== undefined) {
    parts.push(' AND name IS ?');
    params.push(scan.name);
  }
  if (scan.excludeNames) {
    parts.push(' AND (name IS NULL OR name NOT IN (SELECT value FROM json_each(?)))');
    params.push(JSON.stringify(scan.excludeNames));
  }
  return { sql: parts.join(''), params };
}

/** SQLite sorts NULL lowest in both directions, which is the order the builder asks for. */
function orderBy({ order = { by: 'seq', dir: 'asc' } }: JobScan): string {
  if (order.by === 'queue') return `priority DESC, seq ${order.dir === 'fifo' ? 'ASC' : 'DESC'}`;
  const dir = order.dir === 'asc' ? 'ASC' : 'DESC';
  return `${snake(order.by)} ${dir}, seq ${dir}`;
}

/** The builder's storage operations on one connection; each runs inside the transaction that is open on it. */
export function operations(db: Database.Database, now: () => number): StoreTx {
  const statements = new Map<string, Database.Statement<unknown[]>>();
  const sql = (text: string): Database.Statement<unknown[]> => {
    let statement = statements.get(text);
    if (!statement) statements.set(text, (statement = db.prepare(text)));
    return statement;
  };
  const one = <T>(text: string, ...params: unknown[]): T | undefined => sql(text).get(...params) as T | undefined;

  return {
    now: async () => now(),
    getJob: async (scope, id) => {
      const row = one<{ body: string }>(`SELECT body FROM sureq_jobs WHERE ${JOB}`, scope.namespace, scope.queue, id);
      return row && decodeJob(row.body);
    },
    putJob: async (scope, rec) => {
      const columns = Object.entries({
        ...jobColumns(rec), retainUntil: rec.retainUntil ?? null, ownKeep: (rec.keep ?? null) !== null,
        counted: rec.finishedAt !== null && rec.deadLetter === null && rec.uniqueWhile !== 'retained',
      });
      const names = columns.map(([name]) => snake(name));
      sql(
        `INSERT INTO sureq_jobs (namespace, queue, body, ${names.join(', ')}) VALUES (?, ?, ?, ${names.map(() => '?').join(', ')})
         ON CONFLICT (namespace, queue, id) DO UPDATE SET body = excluded.body, ${names.map((n) => `${n} = excluded.${n}`).join(', ')}`,
      ).run(scope.namespace, scope.queue, encodeJob(rec), ...columns.map(([, v]) => (typeof v === 'boolean' ? Number(v) : v)));
    },
    deleteJob: async (scope, id) => void sql(`DELETE FROM sureq_jobs WHERE ${JOB}`).run(scope.namespace, scope.queue, id),
    scanJobs: async (scope, scan) => {
      const w = where(scope, scan);
      const rows = sql(`SELECT body FROM sureq_jobs WHERE ${w.sql} ORDER BY ${orderBy(scan)} LIMIT ? OFFSET ?`).all(...w.params, scan.limit ?? -1, scan.offset ?? 0);
      return (rows as Array<{ body: string }>).map((r) => decodeJob(r.body));
    },
    countJobs: async (scope, scan) => {
      const { state, ...rest } = scan;
      if (state !== undefined && Object.keys(rest).length === 0) {
        return one<{ n: number }>('SELECT n FROM sureq_totals WHERE namespace = ? AND queue = ? AND state = ?', scope.namespace, scope.queue, state)?.n ?? 0;
      }
      const w = where(scope, scan);
      return one<{ n: number }>(`SELECT count(*) AS n FROM sureq_jobs WHERE ${w.sql}`, ...w.params)!.n;
    },
    scanRetention: async (scope, scan) => {
      const queue = [scope.namespace, scope.queue, scan.state];
      const names = namesOf(scan);
      const counted = `FROM sureq_jobs WHERE namespace = ? AND queue = ? AND state = ? AND counted = 1${names.sql}`;
      const finishedBy = scan.now - (scan.olderThanMs ?? 0);
      const bodies = (rows: unknown[]): JobRecord[] => (rows as Array<{ body: string }>).map((r) => decodeJob(r.body));
      if (scan.keepLast !== undefined) {
        // the newest job past the count: it and every older one may go
        const last = one<{ at: number; seq: number }>(
          `SELECT finished_at AS at, seq ${counted} ORDER BY finished_at DESC, seq DESC LIMIT 1 OFFSET ?`, ...queue, ...names.params, scan.keepLast);
        if (!last) return [];
        return bodies(sql(`SELECT body ${counted} AND (finished_at, seq) <= (?, ?) AND finished_at <= ? ORDER BY finished_at, seq LIMIT ?`)
          .all(...queue, ...names.params, last.at, last.seq, finishedBy, scan.limit));
      }
      const expired = `SELECT body, retain_until AS ex, seq FROM sureq_jobs WHERE namespace = ? AND queue = ? AND state = ? AND retain_until <= ? ORDER BY retain_until, seq LIMIT ?`;
      if (scan.olderThanMs === undefined) return bodies(sql(expired).all(...queue, scan.now, scan.limit));
      const aged = `SELECT body, finished_at + ? AS ex, seq ${counted} AND finished_at <= ? AND retain_until IS NULL AND own_keep = 0 ORDER BY finished_at, seq LIMIT ?`;
      return bodies(sql(`SELECT * FROM (${expired}) UNION ALL SELECT * FROM (${aged}) ORDER BY ex, seq LIMIT ?`)
        .all(...queue, scan.now, scan.limit, scan.olderThanMs, ...queue, ...names.params, finishedBy, scan.limit, scan.limit));
    },
    nextCounter: async (scope, name) =>
      one<{ value: number }>(
        `INSERT INTO sureq_counters VALUES (?, ?, ?, ?)
         ON CONFLICT (namespace, queue, name) DO UPDATE SET value = value + excluded.value RETURNING value`,
        scope.namespace, scope.queue, name, name === 'low' ? -1 : 1,
      )!.value,
    getRecord: async (a) => one<{ sort: number; body: string }>(`SELECT sort, body FROM sureq_records WHERE ${RECORD}`, a.kind, a.namespace, q(a.queue), a.key),
    putRecord: async (a, rec) => {
      sql(
        `INSERT INTO sureq_records (kind, namespace, queue, key, sort, body) VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT (kind, namespace, queue, key) DO UPDATE SET sort = excluded.sort, body = excluded.body`,
      ).run(a.kind, a.namespace, q(a.queue), a.key, rec.sort, rec.body);
    },
    deleteRecord: async (a) => void sql(`DELETE FROM sureq_records WHERE ${RECORD}`).run(a.kind, a.namespace, q(a.queue), a.key),
    scanRecords: async (scan) => {
      const parts = ['kind = ?', 'namespace = ?', 'queue = ?'];
      const params: unknown[] = [scan.kind, scan.namespace, q(scan.queue)];
      if (scan.afterKey !== undefined) {
        parts.push('key > ?');
        params.push(scan.afterKey);
      }
      if (scan.sortAtMost !== undefined) {
        parts.push('sort <= ?');
        params.push(scan.sortAtMost);
      }
      // text compares by UTF-8 bytes (BINARY collation), which is the code point order the contract names
      const order = scan.order === 'sort' ? 'sort, key' : 'key';
      return sql(`SELECT key, sort, body FROM sureq_records WHERE ${parts.join(' AND ')} ORDER BY ${order} LIMIT ?`)
        .all(...params, scan.limit ?? -1) as Array<{ key: string; sort: number; body: string }>;
    },
  };
}
