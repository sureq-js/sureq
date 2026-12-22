import type {
  DeleteScheduleRequest, DeleteScheduleResult, FireScheduleBatchRequest, FireScheduleRequest, FireScheduleResult, JobState, ListDueSchedulesResult,
  ListSchedulesRequest, ListSchedulesResult, NewJob, PutScheduleRequest, PutScheduleResult, ScheduleRecord, Scope,
} from '../contract.js';
import { parseRecord } from './format.js';
import { bad, isBatchFire } from './validate.js';

/** One queue's schedules by key. */
export type ScheduleTable = Map<string, ScheduleRecord>;

/** A copy of a schedule for the caller, after its format version is checked. */
const out = (rec: ScheduleRecord): ScheduleRecord => structuredClone(parseRecord<ScheduleRecord>('schedule', rec));

/** What the reserved schedule fields read as when the caller left them out. */
const RESERVED_NULL = { missed: null, toleranceMs: null, catchUp: null, startAt: null, endAt: null, limit: null, endedReason: null, ext: null };

/** Create (`expectedRev: null`) or replace (matching `rev`) a schedule; the store stamps scope, `rev` and the timestamps. */
export function putSchedule(
  table: ScheduleTable, scope: Scope, req: PutScheduleRequest, now: number, ctx: Pick<FireContext, 'insert'>,
): PutScheduleResult {
  const stored = table.get(req.schedule.key);
  if (req.expectedRev === null && stored) return { ok: false, reason: 'exists' };
  if (req.expectedRev !== null && stored?.rev !== req.expectedRev) return { ok: false, reason: 'conflict' };
  if (req.firstJob) ctx.insert(req.firstJob, req.schedule.nextRunAt);
  const rec: ScheduleRecord = {
    ...RESERVED_NULL,
    ...structuredClone(req.schedule),
    namespace: scope.namespace,
    queue: scope.queue,
    rev: (stored?.rev ?? 0) + 1,
    createdAt: stored?.createdAt ?? now,
    updatedAt: now,
  };
  table.set(rec.key, rec);
  return { ok: true, schedule: structuredClone(rec) };
}

export function getSchedule(table: ScheduleTable, key: string): ScheduleRecord | null {
  const rec = table.get(key);
  return rec ? out(rec) : null;
}

/**
 * Compares two strings by code point, as Postgres `COLLATE "C"` and UTF-8 bytes order them. JavaScript's `<` compares
 * UTF-16 code units, which puts a character above U+FFFF (a surrogate pair, D800 to DFFF) before one from U+E000 to
 * U+FFFF; moving the surrogates above that range fixes it. Keys are well formed, so both strings hold a pair there.
 */
export function compareCodePoints(a: string, b: string): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const x = a.charCodeAt(i);
    const y = b.charCodeAt(i);
    if (x !== y) return rank(x) - rank(y);
  }
  return a.length - b.length;
}

const rank = (unit: number): number => (unit >= 0xd800 && unit <= 0xdfff ? unit + 0x2000 : unit >= 0xe000 ? unit - 0x800 : unit);

/** One page in key order after `cursor`; the cursor handed back is the page's last key. */
export function listSchedules(table: ScheduleTable, req: ListSchedulesRequest): ListSchedulesResult {
  // ponytail: sorts every key on each page (O(n log n)); an ordered index if a memory user holds many thousands of schedules
  const keys = [...table.keys()].filter((k) => req.cursor === undefined || compareCodePoints(k, req.cursor) > 0).sort(compareCodePoints);
  const page = keys.slice(0, req.limit);
  return { schedules: page.map((k) => out(table.get(k)!)), nextCursor: keys.length > req.limit ? page.at(-1)! : null };
}

export function deleteSchedule(table: ScheduleTable, req: DeleteScheduleRequest): DeleteScheduleResult {
  const stored = table.get(req.key);
  if (!stored) return { deleted: false, reason: 'not-found' };
  if (req.expectedRev !== undefined && stored.rev !== req.expectedRev) return { deleted: false, reason: 'conflict' };
  table.delete(req.key);
  return { deleted: true };
}

/**
 * Due schedules by store time, by `nextRunAt` then key: not paused, and either running with `nextRunAt <= now` or a
 * queued tick, or ended with a queued tick still to fire. `nextDueAt` comes from running schedules only.
 */
export function listDue(table: ScheduleTable, limit: number, now: number): ListDueSchedulesResult {
  // ponytail: scans every schedule of the scope per call; a heap by nextRunAt when a memory user has many thousands
  let nextDueAt: number | null = null;
  const due: ScheduleRecord[] = [];
  for (const rec of table.values()) {
    if (rec.paused) continue;
    const queued = rec.queuedTicks.length > 0;
    if ((rec.endedReason ?? null) !== null) {
      if (queued) due.push(rec);
      continue;
    }
    if (nextDueAt === null || rec.nextRunAt < nextDueAt) nextDueAt = rec.nextRunAt;
    if (rec.nextRunAt <= now || queued) due.push(rec);
  }
  due.sort((a, b) => a.nextRunAt - b.nextRunAt || compareCodePoints(a.key, b.key));
  return { now, due: due.slice(0, limit).map(out), nextDueAt };
}

/** What `fire` needs from the job side of the store, inside the same critical section. */
export interface FireContext {
  /** Insert the fired job (`ignore` on a duplicate id) and stamp its schedule fields; returns the id that now holds the tick. */
  insert(job: NewJob, scheduledFor: number): string;
  stateOf(id: string): JobState | undefined;
}

const UNFINISHED: readonly (JobState | undefined)[] = ['waiting', 'delayed', 'active'];

/**
 * One schedule tick, all or nothing: gone (also once ended, except a backlog fire while queued ticks remain), conflict,
 * paused, early, then the overlap policy, then the inserts. An empty `jobs` list moves the schedule on without a job;
 * `nextRunAt: null` ends it whatever the overlap policy does with the tick.
 */
export function fire(table: ScheduleTable, req: FireScheduleRequest | FireScheduleBatchRequest, now: number, ctx: FireContext): FireScheduleResult {
  const rec = table.get(req.key);
  if (!rec || ((rec.endedReason ?? null) !== null && (req.mode === 'tick' || rec.queuedTicks.length === 0))) return { outcome: 'gone' };
  if (rec.rev !== req.expectedRev) return { outcome: 'conflict' };
  if (rec.paused) return { outcome: 'paused' };
  const tick = req.mode === 'tick';
  if (tick && now < rec.nextRunAt) return { outcome: 'early' };
  const scheduledFor = tick ? rec.nextRunAt : rec.queuedTicks[0];
  if (scheduledFor === undefined) bad('fireSchedule', 'backlog mode needs a queued tick');
  const batch = isBatchFire(req);
  const jobs = batch ? req.jobs : [req.job];
  const bypass = batch && req.bypassOverlap === true;
  if (!batch && req.job.id !== `sched:${req.key}:${scheduledFor}`) bad('fireSchedule', `job.id must be sched:${req.key}:${scheduledFor}`);
  const unfinished = rec.lastJobId !== null && UNFINISHED.includes(ctx.stateOf(rec.lastJobId));
  const write = (patch: Partial<ScheduleRecord>): ScheduleRecord => {
    Object.assign(rec, patch, { rev: rec.rev + 1, updatedAt: now });
    return structuredClone(rec);
  };
  // the tick's own move: the next tick, or the end of the schedule (its `nextRunAt` stays as it was)
  const ends = req.nextRunAt === null;
  const moved = (): Partial<ScheduleRecord> => (ends ? {} : { nextRunAt: req.nextRunAt! });
  const ended = (): Partial<ScheduleRecord> => (ends ? { endedReason: (req as FireScheduleBatchRequest).endedReason! } : {});
  const checked = jobs.length > 0 && !bypass;
  if (!tick && checked && unfinished) return { outcome: 'busy' };
  // an ending tick ends the schedule even when skipped or queued; ticks already queued still fire in backlog mode
  if (tick && checked && rec.overlap === 'skip' && unfinished) return { outcome: 'skipped', reason: 'overlap', schedule: write({ ...moved(), ...ended() }) };
  if (tick && checked && rec.overlap === 'queue' && (unfinished || rec.queuedTicks.length > 0)) {
    if (rec.queuedTicks.length >= rec.maxQueued) return { outcome: 'skipped', reason: 'backlog-full', schedule: write({ ...moved(), ...ended() }) };
    return { outcome: 'queued', schedule: write({ ...moved(), ...ended(), queuedTicks: [...rec.queuedTicks, scheduledFor] }) };
  }
  const advance = tick ? { ...moved(), ...ended() } : { queuedTicks: rec.queuedTicks.slice(1) };
  if (jobs.length === 0) return { outcome: 'advanced', schedule: write(advance) };
  const jobIds = jobs.map((job) => ctx.insert(job, scheduledFor));
  const schedule = write({ lastFiredFor: scheduledFor, lastJobId: jobIds[0]!, runCount: rec.runCount + jobIds.length, ...advance });
  return { outcome: 'fired', jobId: jobIds[0]!, jobIds, schedule };
}
