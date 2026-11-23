import type { AddOutcome, JobRecord, JobState, NewJob, Payload } from '@sureq/core';

// The duplicate rules of `add`, worked out in memory over the rows the add locked. Inputs run in order against that
// state, so a later input sees an earlier one; the result is the list of writes that brings the table to the same end
// state, plus one outcome per input. The rules follow the memory store exactly.

/** A row the add works on: one it read (and locked), or one it will insert. */
export interface Sim {
  rec: JobRecord;
  /** `db`: read from the table, `seq` is real. `new`: inserted by this add, `seq` is set once it is written. */
  origin: 'db' | 'new';
  /** For a new row: the input it came from (`first` picks the sequence). */
  job?: NewJob;
  /** For a db row: whether it held its key when read. */
  heldAtStart?: boolean;
  /** For a db row: changed by a replace. */
  dirty?: boolean;
}

/** An outcome whose record may still lack the `seq` of a row not yet inserted. */
export interface PendingOutcome {
  outcome: AddOutcome;
  /** The new row the outcome's record is a snapshot of, to copy its `seq` into after the insert. */
  sim?: Sim;
}

export interface AddPlan {
  outcomes: PendingOutcome[];
  /** New rows, in input order. */
  inserts: Sim[];
  /** Db rows a replace changed, in their final form. */
  replaced: Sim[];
  /** Seqs of replaced db rows that held a key: it is given up before any row takes one, then set to its final value. */
  release: number[];
  /** Seqs of finished db rows that give up their id to a new row. */
  supersede: number[];
  /** Atomic mode: the index of the rejected input; nothing may be kept. */
  rejectedAt?: number;
}

const isFinished = (state: JobState): boolean => state === 'completed' || state === 'failed' || state === 'cancelled';

/** A copy of a payload: bytes come back as a plain `Uint8Array`. */
export const copyPayload = <T extends Payload | null>(v: T): T => (typeof v === 'string' || v === null ? v : (new Uint8Array(v) as T));
const copyPayloadOrNull = (v: Payload | null | undefined): Payload | null => copyPayload(v ?? null);
const copyList = (v: string[] | null | undefined): string[] | null => (v ? [...v] : null);

/** Fields every new record starts with. */
const NEW_RECORD_DEFAULTS = {
  deadLetter: null, retainUntil: null, keep: null, progress: null, batchProgress: null, redriveCount: 0, lastError: null,
  attemptsTruncated: 0, scheduleKey: null, scheduledFor: null, cancelReason: null, snoozeCount: 0,
} as const satisfies Partial<JobRecord>;

/** The record a new input becomes at store time `now`; `seq` is 0 until it is inserted. */
export function newRecord(job: NewJob, scope: { namespace: string; queue: string }, now: number): JobRecord {
  const runAt = job.runAt ?? now + (job.delayMs ?? 0);
  const key = job.singletonKey ?? null;
  return {
    ...NEW_RECORD_DEFAULTS,
    formatVersion: job.formatVersion,
    namespace: scope.namespace,
    queue: scope.queue,
    id: job.id,
    name: job.name ?? null,
    data: copyPayload(job.data),
    dataVersion: job.dataVersion ?? null,
    state: runAt > now ? 'delayed' : 'waiting',
    priority: job.priority ?? 0,
    seq: 0,
    runAt,
    attempt: 0,
    maxAttempts: job.maxAttempts,
    crashCount: 0,
    lease: null,
    token: 0,
    lastFinal: null,
    result: null,
    error: null,
    backoff: copyPayloadOrNull(job.backoff),
    timeout: copyPayloadOrNull(job.timeout),
    idempotencyKey: job.idempotencyKey ?? null,
    workerId: null,
    uniqueWhile: job.uniqueWhile ?? 'pending',
    singletonKey: key,
    singletonHeld: key !== null,
    rev: 1,
    createdAt: now,
    startedAt: null,
    finishedAt: null,
    keep: copyPayloadOrNull(job.keep),
    tags: copyList(job.tags),
    context: copyPayloadOrNull(job.context),
    codec: copyList(job.codec),
    meta: copyPayloadOrNull(job.meta),
    ext: job.ext ? structuredClone(job.ext) : null,
    missedTicks: job.missedTicks ?? null,
  };
}

/** A replace's `timeout` overrides only the sub-fields it names (`timeoutMs`, `graceMs`); `null` clears it. */
function replaceTimeout(stored: Payload | null, given: Payload | null): Payload | null {
  if (typeof stored !== 'string' || typeof given !== 'string') return given;
  try {
    return JSON.stringify({ ...(JSON.parse(stored) as object), ...(JSON.parse(given) as object) });
  } catch {
    return given;
  }
}

type Settable = 'name' | 'priority' | 'maxAttempts' | 'dataVersion' | 'backoff' | 'timeout' | 'idempotencyKey' | 'keep' | 'tags' | 'context' | 'codec' | 'meta' | 'ext' | 'missedTicks';

/**
 * The record after `replace`: new `data` plus only the fields the caller set (key present, not in `defaulted`; `null`
 * is a value). `maxAttempts` never drops below `attempt`; without a new `runAt`/`delayMs` the stored `runAt` is kept;
 * the state follows the resulting `runAt`.
 */
export function applyReplace(existing: JobRecord, job: NewJob, now: number): JobRecord {
  const set = (k: Settable): boolean => Object.hasOwn(job, k) && !(job.defaulted as readonly string[] | undefined)?.includes(k);
  const next: JobRecord = { ...existing, data: copyPayload(job.data), rev: existing.rev + 1 };
  if (set('name')) next.name = job.name ?? null;
  if (set('priority')) next.priority = job.priority!;
  if (set('maxAttempts')) next.maxAttempts = Math.max(job.maxAttempts, existing.attempt);
  if (set('dataVersion')) next.dataVersion = job.dataVersion ?? null;
  if (set('backoff')) next.backoff = copyPayloadOrNull(job.backoff);
  if (set('timeout')) next.timeout = replaceTimeout(existing.timeout, copyPayloadOrNull(job.timeout));
  if (set('idempotencyKey')) next.idempotencyKey = job.idempotencyKey ?? null;
  if (set('keep')) next.keep = copyPayloadOrNull(job.keep);
  if (set('tags')) next.tags = copyList(job.tags);
  if (set('context')) next.context = copyPayloadOrNull(job.context);
  if (set('codec')) next.codec = copyList(job.codec);
  if (set('meta')) next.meta = copyPayloadOrNull(job.meta);
  if (set('ext')) next.ext = job.ext ? structuredClone(job.ext) : null;
  if (set('missedTicks')) next.missedTicks = job.missedTicks ?? null;
  if (job.runAt !== undefined) next.runAt = job.runAt;
  else if (job.delayMs !== undefined) next.runAt = now + job.delayMs;
  next.state = next.runAt > now ? 'delayed' : 'waiting';
  return next;
}

/**
 * Plans an add over `rows`: every row of the scope whose id is one of the inputs' ids or that holds one of their keys,
 * read with the effective state at `now`. In atomic mode the plan stops at the first rejected input.
 */
export function planAdd(
  scope: { namespace: string; queue: string },
  rows: readonly JobRecord[],
  jobs: readonly NewJob[],
  now: number,
  atomic: boolean,
): AddPlan {
  const byId = new Map<string, Sim>();
  const holders = new Map<string, string>();
  for (const rec of rows) {
    byId.set(rec.id, { rec, origin: 'db', heldAtStart: rec.singletonHeld });
    if (rec.singletonHeld && rec.singletonKey !== null) holders.set(rec.singletonKey, rec.id);
  }
  const plan: AddPlan = { outcomes: [], inserts: [], replaced: [], release: [], supersede: [] };

  const snapshot = (sim: Sim): { job: JobRecord; sim?: Sim } => ({ job: structuredClone(sim.rec), ...(sim.origin === 'new' && { sim }) });
  const duplicate = (
    action: 'ignored' | 'replaced' | 'rejected',
    sim: Sim,
    by: 'id' | 'singletonKey' = 'id',
    existingState: JobState = sim.rec.state,
  ): PendingOutcome => {
    const { job, sim: pending } = snapshot(sim);
    return { outcome: { status: 'duplicate', action, by, existingState, job }, ...(pending && { sim: pending }) };
  };

  for (const [i, job] of jobs.entries()) {
    const outcome = planOne(job);
    plan.outcomes.push(outcome);
    if (atomic && outcome.outcome.status === 'duplicate' && outcome.outcome.action === 'rejected') {
      plan.rejectedAt = i;
      break;
    }
  }
  for (const sim of byId.values()) {
    if (sim.origin !== 'db' || !sim.dirty) continue;
    plan.replaced.push(sim);
    if (sim.heldAtStart) plan.release.push(sim.rec.seq);
  }
  return plan;

  function planOne(job: NewJob): PendingOutcome {
    const rule = job.onDuplicate ?? 'ignore';
    const current = byId.get(job.id);
    const holder = current && (current.rec.uniqueWhile === 'retained' || !isFinished(current.rec.state)) ? current : undefined;
    if (holder) {
      const rec = holder.rec;
      if (rule === 'reject') return duplicate('rejected', holder);
      if (rule === 'ignore' || (rec.state !== 'waiting' && rec.state !== 'delayed')) return duplicate('ignored', holder);
      const next = applyReplace(rec, job, now);
      if (Object.hasOwn(job, 'singletonKey') && job.singletonKey !== rec.singletonKey) {
        const key = job.singletonKey ?? null;
        const other = key === null ? undefined : holders.get(key);
        if (other !== undefined && other !== rec.id) return duplicate('ignored', byId.get(other)!, 'singletonKey');
        next.singletonKey = key;
        next.singletonHeld = key !== null;
      }
      if (rec.singletonHeld && rec.singletonKey !== null && holders.get(rec.singletonKey) === rec.id) holders.delete(rec.singletonKey);
      if (next.singletonHeld && next.singletonKey !== null) holders.set(next.singletonKey, rec.id);
      holder.rec = next;
      holder.dirty = true;
      return duplicate('replaced', holder, 'id', rec.state);
    }
    const key = job.singletonKey ?? null;
    const keyHolder = key === null ? undefined : holders.get(key);
    if (keyHolder !== undefined) return duplicate(rule === 'reject' ? 'rejected' : 'ignored', byId.get(keyHolder)!, 'singletonKey');
    if (current?.origin === 'db') plan.supersede.push(current.rec.seq);
    const sim: Sim = { rec: newRecord(job, scope, now), origin: 'new', job };
    byId.set(job.id, sim);
    if (key !== null) holders.set(key, job.id);
    plan.inserts.push(sim);
    const { job: snap } = snapshot(sim);
    return { outcome: { status: 'added', job: snap }, sim };
  }
}
