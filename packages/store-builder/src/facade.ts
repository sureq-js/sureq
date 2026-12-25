// The typed operations the rules use, built on the ten operations of a backend's `StoreTx`. Jobs go straight to the
// job operations; everything else is a side record whose body is text from `encodeBody`. Records go in and out as
// copies, so a rule can edit what it read and a backend may hand out its live objects.
import type { JobRecord, JobState, ScheduleRecord, Scope, StoredAttempt, StoreMeta, WorkerRecord } from '@sureq/core';
import { decodeBody, decodeJob, encodeBody, encodeJob } from './codec.js';
import { compareKeys } from './keys.js';
import { matchJobs, matchRetention } from './match.js';
import type { JobScan, RetentionScan, SideAddress, SideKind, StoreBackend, StoreTx, TxLock } from './types.js';

/** The last finalising write of a job that was deleted; a repeated write still gets its answer. */
export interface Tombstone {
  token: number;
  kind: 'complete' | 'fail' | 'release';
  state: JobState;
  runAt?: number;
  expiresAt: number;
}

/** What `scan` selects: a job scan, and with `history` also the history records (`id#seq`) that match. */
export type ScanFilter = JobScan & {
  /** Also the history records that match; the rules ask this only together with `deadLetter`. */
  history?: true;
};

/**
 * What `scanSchedules` selects: keys after `afterKey`; with `dueAtMost`, only schedules with `nextRunAt <= dueAtMost`
 * or a queued tick, never an ended schedule without one; with `paused: false`, only unpaused ones; with `running`, only
 * ones that have not ended; in `order` (default key), at most `limit`.
 */
export interface ScheduleScan {
  afterKey?: string;
  dueAtMost?: number;
  paused?: false;
  /** Only schedules that have not ended. */
  running?: true;
  order?: 'key' | 'nextRunAt';
  limit?: number;
}

/** The queue's flags: `paused`, and `obliterating` while an obliterate is under way. */
export type Flag = 'paused' | 'obliterating';

/** Everything the rules may do to the data inside one transaction. */
export interface RuleTx {
  /** The backend's clock; the rules read it once per call. */
  now(): Promise<number>;
  get(scope: Scope, id: string): Promise<JobRecord | undefined>;
  put(scope: Scope, rec: JobRecord): Promise<void>;
  delete(scope: Scope, id: string): Promise<void>;
  scan(scope: Scope, filter: ScanFilter): Promise<JobRecord[]>;
  /** How many jobs match, by the backend's `countJobs` or else the length of a scan; history records are not counted. */
  count(scope: Scope, filter: JobScan): Promise<number>;
  /** The finished jobs a retention `clean` may delete, by the backend's `scanRetention` or else from a scan of the state; no history records. */
  retention(scope: Scope, scan: RetentionScan): Promise<JobRecord[]>;
  nextSeq(scope: Scope): Promise<number>;
  lowSeq(scope: Scope): Promise<number>;
  nextToken(scope: Scope): Promise<number>;
  /** Store a finished record under its history key `id#seq`; the job's attempt rows move with it. */
  putHistory(scope: Scope, rec: JobRecord): Promise<void>;
  getHistory(scope: Scope, id: string): Promise<JobRecord | undefined>;
  /** Every history record of the scope, for the ones `clean` deletes. */
  scanHistory(scope: Scope): Promise<JobRecord[]>;
  /** Delete one history record with its attempt rows. */
  deleteHistory(scope: Scope, id: string): Promise<void>;
  /** A job's attempt rows by token, empty when it has none. */
  getAttempts(scope: Scope, jobId: string): Promise<StoredAttempt[]>;
  /** Replace a job's attempt rows; `null` deletes them. */
  setAttempts(scope: Scope, jobId: string, rows: StoredAttempt[] | null): Promise<void>;
  getFlag(scope: Scope, flag: Flag): Promise<boolean>;
  setFlag(scope: Scope, flag: Flag, value: boolean): Promise<void>;
  /** Delete every history record of the scope, with its attempt rows. */
  clearHistory(scope: Scope): Promise<void>;
  putTombstone(scope: Scope, id: string, t: Tombstone): Promise<void>;
  getTombstone(scope: Scope, id: string): Promise<Tombstone | undefined>;
  /** Delete up to `limit` tombstones that expired at or before `now`. */
  purgeTombstones(scope: Scope, now: number, limit: number): Promise<void>;
  getSchedule(scope: Scope, key: string): Promise<ScheduleRecord | undefined>;
  putSchedule(scope: Scope, rec: ScheduleRecord): Promise<void>;
  deleteSchedule(scope: Scope, key: string): Promise<void>;
  scanSchedules(scope: Scope, scan: ScheduleScan): Promise<ScheduleRecord[]>;
  getMeta(namespace: string): Promise<StoreMeta | undefined>;
  putMeta(namespace: string, meta: StoreMeta): Promise<void>;
  getWorker(namespace: string, workerId: string): Promise<WorkerRecord | undefined>;
  putWorker(namespace: string, rec: WorkerRecord): Promise<void>;
  deleteWorker(namespace: string, workerId: string): Promise<void>;
  scanWorkers(namespace: string): Promise<WorkerRecord[]>;
}

/** One transaction for a call that only reads: the backend's `read`, or else `transact`. */
export const readTx = <T>(backend: StoreBackend, lock: TxLock, fn: (tx: StoreTx) => Promise<T>): Promise<T> =>
  backend.read ? backend.read(lock, fn) : backend.transact(lock, fn);

/**
 * `tx` while delayed jobs are due that the call does not move to waiting (it only reads, or they are too many): the due ones still stored as delayed read as
 * waiting, so a rule sees the same states either way.
 */
export function dueAsWaiting(tx: RuleTx, now: number): RuleTx {
  const seen = (rec: JobRecord): JobRecord => (rec.state === 'delayed' && rec.runAt <= now ? { ...rec, state: 'waiting' } : rec);
  const due = (scan: JobScan): JobScan => ({ ...scan, state: 'delayed', runAtAtMost: now });
  const count: RuleTx['count'] = async (scope, scan) => {
    if (scan.state === 'waiting') return (await tx.count(scope, scan)) + (await tx.count(scope, due(scan)));
    if (scan.state === 'delayed') return (await tx.count(scope, scan)) - (await tx.count(scope, due(scan)));
    return tx.count(scope, scan);
  };
  return {
    ...tx,
    count,
    get: async (scope, id) => {
      const rec = await tx.get(scope, id);
      return rec && seen(rec);
    },
    scan: async (scope, filter) => {
      const { order, offset = 0, limit, ...which } = filter;
      const sorted = order && { order };
      const upTo = (extra: number) => limit !== undefined && { limit: offset + limit + extra };
      if (filter.state === 'waiting') {
        const page = { ...which, ...sorted, ...upTo(0) };
        return matchJobs([...(await tx.scan(scope, page)), ...(await tx.scan(scope, due(page))).map(seen)], filter);
      }
      if (filter.state !== 'delayed') return (await tx.scan(scope, filter)).map(seen);
      const early = await tx.count(scope, due(which));
      // the due ones come first by runAt, so they can be skipped unread
      if (order?.by === 'runAt' && order.dir === 'asc') return tx.scan(scope, { ...filter, offset: offset + early });
      // shortcut: any other order reads all the due ones or all the others; give JobScan a lower bound on runAt if both can be many
      if ((await count(scope, { ...which, state: 'delayed' })) <= early) {
        return matchJobs(await tx.scan(scope, { ...which, order: { by: 'runAt', dir: 'asc' }, offset: early }), filter);
      }
      const rows = (await tx.scan(scope, { ...which, ...sorted, ...upTo(early) })).filter((rec) => rec.runAt > now);
      return rows.slice(offset, limit === undefined ? undefined : offset + limit);
    },
  };
}

const at = (kind: SideKind, scope: Scope, key: string): SideAddress => ({ kind, namespace: scope.namespace, queue: scope.queue, key });
const atNs = (kind: SideKind, namespace: string, key: string): SideAddress => ({ kind, namespace, queue: null, key });
/**
 * The number a schedule is scanned by: its `nextRunAt`, or the lowest safe integer while it has a queued tick, since a
 * queued tick makes it due whatever the time.
 */
// WHY: a queued tick is due at once; an ended schedule with none left is never due again, so it sorts past every due time.
const ended = (rec: ScheduleRecord): boolean => (rec.endedReason ?? null) !== null;
const scheduleSort = (rec: ScheduleRecord): number =>
  rec.queuedTicks.length > 0 ? Number.MIN_SAFE_INTEGER : ended(rec) ? Number.MAX_SAFE_INTEGER : rec.nextRunAt;

/** The rules' typed operations over one backend transaction. */
export function facade(tx: StoreTx): RuleTx {
  const read = async <T>(addr: SideAddress): Promise<T | undefined> => {
    const rec = await tx.getRecord(addr);
    return rec && decodeBody<T>(rec.body);
  };
  const write = (addr: SideAddress, sort: number, value: unknown): Promise<void> => tx.putRecord(addr, { sort, body: encodeBody(value) });
  const history = async (scope: Scope): Promise<JobRecord[]> =>
    (await tx.scanRecords({ kind: 'history', namespace: scope.namespace, queue: scope.queue })).map((r) => decodeJob(r.body));
  const getAttempts = async (scope: Scope, jobId: string): Promise<StoredAttempt[]> => (await read<StoredAttempt[]>(at('attempts', scope, jobId))) ?? [];
  const setAttempts = (scope: Scope, jobId: string, rows: StoredAttempt[] | null): Promise<void> =>
    rows ? write(at('attempts', scope, jobId), 0, rows) : tx.deleteRecord(at('attempts', scope, jobId));
  const deleteHistory = async (scope: Scope, id: string): Promise<void> => {
    await tx.deleteRecord(at('history', scope, id));
    await tx.deleteRecord(at('attempts', scope, id));
  };

  return {
    now: () => tx.now(),
    get: async (scope, id) => {
      const rec = await tx.getJob(scope, id);
      return rec && structuredClone(rec);
    },
    put: (scope, rec) => tx.putJob(scope, structuredClone(rec)),
    delete: (scope, id) => tx.deleteJob(scope, id),
    scan: async (scope, filter) => {
      const { history: withHistory, ...scan } = filter;
      if (!withHistory) return (await tx.scanJobs(scope, scan)).map((rec) => structuredClone(rec));
      // Merge before paging: read every match of both, then order and page them together.
      const { offset: _offset, limit: _limit, ...unpaged } = scan;
      return matchJobs([...(await tx.scanJobs(scope, unpaged)), ...matchJobs(await history(scope), unpaged)], scan);
    },
    count: async (scope, scan) => (tx.countJobs ? tx.countJobs(scope, scan) : (await tx.scanJobs(scope, scan)).length),
    retention: async (scope, scan) =>
      (tx.scanRetention ? await tx.scanRetention(scope, scan) : matchRetention(await tx.scanJobs(scope, { state: scan.state }), scan)).map((rec) => structuredClone(rec)),
    nextSeq: (scope) => tx.nextCounter(scope, 'seq'),
    lowSeq: (scope) => tx.nextCounter(scope, 'low'),
    nextToken: (scope) => tx.nextCounter(scope, 'token'),
    putHistory: async (scope, rec) => {
      await tx.putRecord(at('history', scope, rec.id), { sort: rec.finishedAt ?? 0, body: encodeJob(rec) });
      const from = rec.id.slice(0, rec.id.lastIndexOf('#'));
      const rows = await tx.getRecord(at('attempts', scope, from));
      if (rows) {
        await tx.putRecord(at('attempts', scope, rec.id), rows);
        await tx.deleteRecord(at('attempts', scope, from));
      }
    },
    getHistory: async (scope, id) => {
      const rec = await tx.getRecord(at('history', scope, id));
      return rec && decodeJob(rec.body);
    },
    scanHistory: history,
    deleteHistory,
    getAttempts,
    setAttempts,
    getFlag: async (scope, flag) => (await tx.getRecord(at('flag', scope, flag))) !== undefined,
    setFlag: (scope, flag, value) => (value ? tx.putRecord(at('flag', scope, flag), { sort: 0, body: 'true' }) : tx.deleteRecord(at('flag', scope, flag))),
    clearHistory: async (scope) => {
      for (const { key } of await tx.scanRecords({ kind: 'history', namespace: scope.namespace, queue: scope.queue })) await deleteHistory(scope, key);
    },
    putTombstone: (scope, id, t) => write(at('tombstone', scope, id), t.expiresAt, t),
    getTombstone: (scope, id) => read<Tombstone>(at('tombstone', scope, id)),
    purgeTombstones: async (scope, now, limit) => {
      const expired = await tx.scanRecords({ kind: 'tombstone', namespace: scope.namespace, queue: scope.queue, sortAtMost: now, order: 'sort', limit });
      for (const { key } of expired) await tx.deleteRecord(at('tombstone', scope, key));
    },
    getSchedule: (scope, key) => read<ScheduleRecord>(at('schedule', scope, key)),
    putSchedule: (scope, rec) => write(at('schedule', scope, rec.key), scheduleSort(rec), rec),
    deleteSchedule: (scope, key) => tx.deleteRecord(at('schedule', scope, key)),
    scanSchedules: async (scope, { afterKey, dueAtMost, paused, running, order = 'key', limit }) => {
      // A plain key-ordered page goes to the backend whole; any other filter or order is applied here after decoding.
      const plain = dueAtMost === undefined && paused === undefined && running === undefined && order === 'key';
      const rows = await tx.scanRecords({
        kind: 'schedule', namespace: scope.namespace, queue: scope.queue,
        ...(afterKey !== undefined && { afterKey }), ...(dueAtMost !== undefined && { sortAtMost: dueAtMost }), ...(plain && limit !== undefined && { limit }),
      });
      return rows
        .map((r) => decodeBody<ScheduleRecord>(r.body))
        .filter((rec) => dueAtMost === undefined || rec.queuedTicks.length > 0 || (!ended(rec) && rec.nextRunAt <= dueAtMost))
        .filter((rec) => paused === undefined || !rec.paused)
        .filter((rec) => running === undefined || !ended(rec))
        .sort((a, b) => (order === 'nextRunAt' && a.nextRunAt !== b.nextRunAt ? a.nextRunAt - b.nextRunAt : compareKeys(a.key, b.key)))
        .slice(0, limit);
    },
    getMeta: (namespace) => read<StoreMeta>(atNs('meta', namespace, 'format')),
    putMeta: (namespace, meta) => write(atNs('meta', namespace, 'format'), 0, meta),
    getWorker: (namespace, workerId) => read<WorkerRecord>(atNs('worker', namespace, workerId)),
    putWorker: (namespace, rec) => write(atNs('worker', namespace, rec.workerId), rec.lastHeartbeatAt, rec),
    deleteWorker: (namespace, workerId) => tx.deleteRecord(atNs('worker', namespace, workerId)),
    scanWorkers: async (namespace) => (await tx.scanRecords({ kind: 'worker', namespace, queue: null })).map((r) => decodeBody<WorkerRecord>(r.body)),
  };
}
