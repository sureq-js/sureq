// Schedule records: the four schedule methods store.ts delegates to. Same rules as store.ts: each function checks
// its request first, then returns the body store.ts runs inside its one transaction with the one clock read.
// The store never reads `template.data` or `template.opts`; core owns what a schedule means.
import type {
  AddOutcome, DeleteScheduleRequest, DeleteScheduleResult, FireScheduleBatchRequest, FireScheduleRequest, FireScheduleResult, JobState, ListDueSchedulesResult,
  ListSchedulesRequest, ListSchedulesResult, NewJob, PutScheduleRequest, PutScheduleResult, ScheduleRecord, Scope,
} from '@sureq/core';
import type { RuleTx as Tx } from '../facade.js';
import { bad, bool, check, checkExt, checkJob, idOf, int, isObj, oneOf, payload, safeAt, text } from './check.js';

type Body<T> = (tx: Tx, now: number) => Promise<T>;
/** Inserts one job inside the caller's transaction (`addOne` of store.ts). */
export type AddOne = (tx: Tx, job: NewJob, now: number) => Promise<AddOutcome>;

/** A schedule key leaves room for the fired job id `sched:<key>:<tick>` inside 255 bytes. */
const KEY = idOf(200);
const MAX_LIST_LIMIT = 1000;
const nullOr = (pred: (v: unknown) => boolean) => (v: unknown): boolean => v === null || pred(v);
const SCHEDULE = {
  formatVersion: int(1), key: KEY, kind: oneOf('cron', 'every'), cron: text, tz: text, everyMs: int(1), anchorAt: int(0), template: isObj,
  overlap: oneOf('skip', 'queue', 'allow'), maxQueued: int(1, 1000), paused: bool, nextRunAt: int(0), lastFiredFor: nullOr(int(0)),
  lastJobId: nullOr(text), queuedTicks: (v: unknown) => Array.isArray(v) && v.every(int(Number.MIN_SAFE_INTEGER)), runCount: int(0),
  definitionHash: text, definitionVersion: int(0),
  // Reserved: kept as given, the store never reads them; `ext` is checked on its own.
  missed: nullOr(oneOf('skip', 'runOnce', 'catchUp')), toleranceMs: nullOr(int(0)), startAt: nullOr(int(0)), endAt: nullOr(int(0)),
  limit: nullOr(int(0, 2_147_483_647)), endedReason: nullOr(oneOf('endAt', 'limit')), ext: () => true,
  catchUp: nullOr((v) => isObj(v) && Object.keys(v).every((k) => k === 'max' || k === 'windowMs') && Object.values(v).every(int(0))),
};
/** What the reserved schedule fields read as when the caller left them out. */
const RESERVED_NULL = { missed: null, toleranceMs: null, catchUp: null, startAt: null, endAt: null, limit: null, endedReason: null, ext: null };
const REQUIRED = [
  'formatVersion', 'key', 'kind', 'template', 'overlap', 'maxQueued', 'paused', 'nextRunAt', 'lastFiredFor', 'lastJobId', 'queuedTicks',
  'runCount', 'definitionHash', 'definitionVersion',
];

/*
 * SUREQ-CONTRACT: putSchedule
 * WHY: the rev check and the write are one transaction, so of two writers holding the same rev exactly one wins;
 * `expectedRev: null` means "must not exist yet", which makes a create race-safe too.
 * WHY: the store stamps rev (1 on create, +1 on every write), createdAt (kept on update) and updatedAt from its own clock.
 * WHY: `firstJob` is inserted in the same transaction as a create, stamped as the tick at `nextRunAt`, so a schedule that
 * must run at once never exists without its first job.
 */
export function putSchedule(scope: Scope, req: PutScheduleRequest, maxIdBytes: number, addOne: AddOne): Body<PutScheduleResult> {
  const op = 'putSchedule';
  check(op, 'request', req, { schedule: isObj, expectedRev: nullOr(int(1)), firstJob: isObj }, ['schedule', 'expectedRev']);
  if (req.firstJob !== undefined) {
    if (req.expectedRev !== null) bad(op, 'firstJob is only sent with expectedRev null');
    checkJob(op, req.firstJob, maxIdBytes);
  }
  check(op, 'schedule', req.schedule, SCHEDULE, REQUIRED);
  checkExt(op, req.schedule.ext);
  check(op, 'template', req.schedule.template, { name: nullOr(text), data: payload, opts: isObj }, ['name', 'data', 'opts']);
  const timing = req.schedule.kind === 'cron' ? 'cron' : 'everyMs';
  if (req.schedule[timing] === undefined) bad(op, `kind ${req.schedule.kind} needs ${timing}`);
  return async (tx, now) => {
    if (req.firstJob) safeAt(op, req.firstJob.runAt ?? now + (req.firstJob.delayMs ?? 0), 'job runAt');
    const stored = await tx.getSchedule(scope, req.schedule.key);
    if (req.expectedRev === null && stored) return { ok: false, reason: 'exists' };
    if (req.expectedRev !== null && stored?.rev !== req.expectedRev) return { ok: false, reason: 'conflict' };
    if (req.firstJob) await insertFired(tx, scope, addOne, req.firstJob, req.schedule.key, req.schedule.nextRunAt, now);
    const rec: ScheduleRecord = {
      ...RESERVED_NULL, ...structuredClone(req.schedule), namespace: scope.namespace, queue: scope.queue, rev: (stored?.rev ?? 0) + 1,
      createdAt: stored?.createdAt ?? now, updatedAt: now,
    };
    await tx.putSchedule(scope, rec);
    return { ok: true, schedule: rec };
  };
}

/** Inserts a schedule's job (`ignore` on a duplicate id) and stamps it with the tick; returns the id that holds it. */
async function insertFired(tx: Tx, scope: Scope, addOne: AddOne, job: NewJob, key: string, scheduledFor: number, now: number): Promise<string> {
  // WHY: `ignore` on a duplicate id whatever the request says, so a repeat never replaces the tick's job.
  const added = (await addOne(tx, { ...job, onDuplicate: 'ignore' }, now)) as Exclude<AddOutcome, { status: 'not-applied' }>;
  if (added.status === 'added') await tx.put(scope, { ...added.job, scheduleKey: key, scheduledFor });
  return added.job.id;
}

/*
 * SUREQ-CONTRACT: getSchedule
 * WHY: one schedule by key, a copy, or null; an unknown scope is just empty.
 */
export function getSchedule(scope: Scope, req: { key: string }): Body<ScheduleRecord | null> {
  check('getSchedule', 'request', req, { key: KEY }, ['key']);
  return async (tx) => (await tx.getSchedule(scope, req.key)) ?? null;
}

/*
 * SUREQ-CONTRACT: listSchedules
 * WHY: pages in key order after the cursor; the cursor is the last key handed back, so a page never repeats one.
 * WHY: `nextCursor` is null only when nothing follows the page.
 */
export function listSchedules(scope: Scope, req: ListSchedulesRequest): Body<ListSchedulesResult> {
  check('listSchedules', 'request', req, { cursor: text, limit: int(1, MAX_LIST_LIMIT) }, ['limit']);
  return async (tx) => {
    const rows = await tx.scanSchedules(scope, { ...(req.cursor !== undefined && { afterKey: req.cursor }), limit: req.limit + 1 });
    const schedules = rows.slice(0, req.limit);
    return { schedules, nextCursor: rows.length > req.limit ? schedules.at(-1)!.key : null };
  };
}

/*
 * SUREQ-CONTRACT: deleteSchedule
 * WHY: with `expectedRev` the delete is a compare-and-set like putSchedule; without it, whatever is stored goes.
 * WHY: jobs a schedule already made are not touched.
 */
export function deleteSchedule(scope: Scope, req: DeleteScheduleRequest): Body<DeleteScheduleResult> {
  check('deleteSchedule', 'request', req, { key: KEY, expectedRev: int(1) }, ['key']);
  return async (tx) => {
    const stored = await tx.getSchedule(scope, req.key);
    if (!stored) return { deleted: false, reason: 'not-found' };
    if (req.expectedRev !== undefined && stored.rev !== req.expectedRev) return { deleted: false, reason: 'conflict' };
    await tx.deleteSchedule(scope, req.key);
    return { deleted: true };
  };
}

/*
 * SUREQ-CONTRACT: listDueSchedules
 * WHY: "due" is judged by the store clock: not paused and `nextRunAt <= now`, or a tick waiting in `queuedTicks`; an
 * ended schedule is due only while it still has a queued tick.
 * WHY: due schedules come by `nextRunAt`, then key; `nextDueAt` is the earliest `nextRunAt` of any schedule not paused or ended,
 * so the scheduler can sleep until then; `now` is handed back so core never reads its own clock.
 */
export function listDueSchedules(scope: Scope, req: { limit: number }): Body<ListDueSchedulesResult> {
  check('listDueSchedules', 'request', req, { limit: int(1, MAX_LIST_LIMIT) }, ['limit']);
  return async (tx, now) => {
    const due = await tx.scanSchedules(scope, { paused: false, dueAtMost: now, order: 'nextRunAt', limit: req.limit });
    const first = (await tx.scanSchedules(scope, { paused: false, running: true, order: 'nextRunAt', limit: 1 }))[0];
    return { now, due, nextDueAt: first?.nextRunAt ?? null };
  };
}

const UNFINISHED: readonly (JobState | undefined)[] = ['waiting', 'delayed', 'active'];

/*
 * SUREQ-CONTRACT: fireSchedule
 * WHY: the job inserts, the overlap read of `lastJobId` and the schedule write share one transaction, so no state
 * has an advanced schedule without its jobs, and of many pods firing one tick with the same rev exactly one wins.
 * WHY: the order is fixed: gone (also once ended, except a backlog fire while queued ticks remain), conflict (rev),
 * paused, early (tick mode, store now before `nextRunAt`), overlap, insert.
 * WHY: the store, not the caller, stamps `scheduleKey` and `scheduledFor` on each job; the single-job form refuses a job
 * id other than `sched:<key>:<scheduledFor>`, so a plain add can never pass for a fired tick.
 * WHY: an unfinished previous run is `lastJobId` waiting, delayed or active; `skip` drops the tick, `queue` appends it
 * to `queuedTicks` up to `maxQueued`; backlog mode fires the oldest queued tick, or answers `busy`. An empty `jobs`
 * list and `bypassOverlap` skip the overlap check.
 * WHY: `nextRunAt: null` ends the schedule with `endedReason`, whatever the overlap policy does with the tick.
 * WHY: a job whose id already exists still counts: it is in `jobIds` and in `runCount`.
 */
export function fireSchedule(
  scope: Scope, req: FireScheduleRequest | FireScheduleBatchRequest, maxIdBytes: number, addOne: AddOne,
): Body<FireScheduleResult> {
  const op = 'fireSchedule';
  check(op, 'request', req, {
    key: KEY, expectedRev: int(1), mode: oneOf('tick', 'backlog'), nextRunAt: nullOr(int(1)), job: isObj, jobs: Array.isArray, bypassOverlap: bool,
    endedReason: oneOf('endAt', 'limit'),
  }, ['key', 'expectedRev', 'mode']);
  const batch = 'jobs' in req && req.jobs !== undefined;
  if (batch === ('job' in req && req.job !== undefined)) bad(op, 'send exactly one of job and jobs');
  if ((req.mode === 'tick') !== (req.nextRunAt !== undefined)) bad(op, 'nextRunAt is sent in tick mode only, and always there');
  const r = req as Partial<FireScheduleBatchRequest>;
  if (!batch && (req.nextRunAt === null || r.bypassOverlap !== undefined || r.endedReason !== undefined)) bad(op, 'nextRunAt null, bypassOverlap and endedReason are only sent with jobs');
  if ((req.nextRunAt === null) !== (r.endedReason !== undefined)) bad(op, 'endedReason is sent exactly when nextRunAt is null');
  const jobs: NewJob[] = batch ? (req as FireScheduleBatchRequest).jobs : [(req as FireScheduleRequest).job];
  for (const job of jobs) {
    checkJob(op, job, maxIdBytes);
    // WHY: a fired job never holds a singleton key, so a tick can never be refused for one.
    if (job.singletonKey != null) bad(op, 'a fired job takes no singletonKey');
  }
  return async (tx, now) => {
    for (const job of jobs) safeAt(op, job.runAt ?? now + (job.delayMs ?? 0), 'job runAt');
    const rec = await tx.getSchedule(scope, req.key);
    const ended = (rec?.endedReason ?? null) !== null;
    if (!rec || (ended && (req.mode === 'tick' || rec.queuedTicks.length === 0))) return { outcome: 'gone' };
    if (rec.rev !== req.expectedRev) return { outcome: 'conflict' };
    if (rec.paused) return { outcome: 'paused' };
    const tick = req.mode === 'tick';
    if (tick && now < rec.nextRunAt) return { outcome: 'early' };
    const scheduledFor = tick ? rec.nextRunAt : rec.queuedTicks[0];
    if (scheduledFor === undefined) return bad(op, 'backlog mode needs a queued tick');
    if (!batch && jobs[0]!.id !== `sched:${req.key}:${scheduledFor}`) bad(op, `job.id must be sched:${req.key}:${scheduledFor}`);
    const unfinished = rec.lastJobId !== null && UNFINISHED.includes((await tx.get(scope, rec.lastJobId))?.state);
    const write = async (patch: Partial<ScheduleRecord>): Promise<ScheduleRecord> => {
      const next = { ...rec, ...patch, rev: rec.rev + 1, updatedAt: now };
      await tx.putSchedule(scope, next);
      return next;
    };
    // The tick's own move: the next tick, or the end of the schedule (its `nextRunAt` stays as it was).
    const move: Partial<ScheduleRecord> = req.nextRunAt === null ? { endedReason: r.endedReason! } : tick ? { nextRunAt: req.nextRunAt! } : {};
    const checked = jobs.length > 0 && r.bypassOverlap !== true;
    if (!tick && checked && unfinished) return { outcome: 'busy' };
    if (tick && checked && rec.overlap === 'skip' && unfinished) return { outcome: 'skipped', reason: 'overlap', schedule: await write(move) };
    if (tick && checked && rec.overlap === 'queue' && (unfinished || rec.queuedTicks.length > 0)) {
      if (rec.queuedTicks.length >= rec.maxQueued) return { outcome: 'skipped', reason: 'backlog-full', schedule: await write(move) };
      return { outcome: 'queued', schedule: await write({ ...move, queuedTicks: [...rec.queuedTicks, scheduledFor] }) };
    }
    const advance = tick ? move : { queuedTicks: rec.queuedTicks.slice(1) };
    if (jobs.length === 0) return { outcome: 'advanced', schedule: await write(advance) };
    const jobIds: string[] = [];
    for (const job of jobs) jobIds.push(await insertFired(tx, scope, addOne, job, req.key, scheduledFor, now));
    const schedule = await write({ lastFiredFor: scheduledFor, lastJobId: jobIds[0]!, runCount: rec.runCount + jobIds.length, ...advance });
    return { outcome: 'fired', jobId: jobIds[0]!, jobIds, schedule };
  };
}
