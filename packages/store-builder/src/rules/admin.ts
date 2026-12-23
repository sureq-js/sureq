// Queue-wide reads and admin helpers, each run inside one store transaction.
import { QueueNotIdleError, QueueObliteratingError, type CleanRequest, type CleanResult, type DeadLetterReason, type JobRecord, type JobState, type ObliterateRequest, type ObliterateResult, type Scope, type StatsResult } from '@sureq/core';
import type { RuleTx as Tx } from '../facade.js';
import { named } from '../match.js';
import { bool, check, int, oneOf, optText } from './check.js';
import { checkCleanModes, retentionMatches } from './retention.js';

const REASONS: readonly DeadLetterReason[] = ['exhausted', 'unrecoverable', 'retryRejected', 'crashLimit', 'legacy'];
const STATES: readonly JobState[] = ['waiting', 'delayed', 'active', 'completed', 'failed', 'cancelled'];
/** How long a deleted job's last finalising write stays answerable. */
const FINALS_TTL_MS = 600_000;
/** The largest page an admin call may ask for. */
const MAX_ADMIN_LIMIT = 5000;
/** The live id a superseded record's key `id#seq` belongs to; undefined for any other key. */
const supersededOf = (key: string): string | undefined => (/#-?\d+$/.test(key) ? key.slice(0, key.lastIndexOf('#')) : undefined);

/**
 * The single job deletion, used by remove, clean and obliterate.
 * WHY: the attempt rows go with the job, and a job with a last finalising write leaves a tombstone, so a late repeat of that write still answers.
 * WHY: a job that finished more than the tombstone's lifetime ago gets no such repeat any more, so it leaves none.
 */
export async function deleteJob(tx: Tx, scope: Scope, rec: JobRecord, now: number): Promise<void> {
  await tx.delete(scope, rec.id);
  await tx.setAttempts(scope, rec.id, null);
  await leaveTombstone(tx, scope, rec, now);
}

/**
 * Keep the job's last finalising write under its id, so a repeat of it still answers once the id is gone or taken by a
 * new job (removed, or superseded by a new add).
 * WHY: a job that finished more than the tombstone's lifetime ago gets no such repeat any more, so it leaves none.
 */
export async function leaveTombstone(tx: Tx, scope: Scope, rec: JobRecord, now: number): Promise<void> {
  const stale = rec.finishedAt !== null && rec.finishedAt + FINALS_TTL_MS <= now;
  if (rec.lastFinal && !stale) await tx.putTombstone(scope, rec.id, { ...rec.lastFinal, expiresAt: now + FINALS_TTL_MS });
}

export function checkClean(req: CleanRequest): void {
  check('clean', 'request', req, {
    state: oneOf('completed', 'failed', 'cancelled', 'waiting', 'delayed'), olderThanMs: int(0), keepLast: int(0), retainExpired: bool, name: optText,
    excludeNames: (v) => Array.isArray(v), limit: int(1, MAX_ADMIN_LIMIT),
  }, ['state', 'limit']);
  checkCleanModes(req);
}

/*
 * SUREQ-CONTRACT: clean
 * WHY: deletes up to `limit` jobs of one state that are at least `olderThanMs` old on store time, oldest seq first.
 * WHY: the age counts from `finishedAt` for a finished job and from `createdAt` for a waiting or delayed one.
 * WHY: the read and the deletes are one transaction, so a job a claim took meanwhile is never deleted.
 * WHY: `name` / `excludeNames` narrow it; `retainExpired` and `keepLast` are the retention rules (retention.ts).
 * WHY: a deleted job takes the superseded records of its id (`id#seq`) with it, so nothing of a deleted id stays behind,
 * except a superseded dead letter: that is a dead letter still, which only the age mode of `failed` (or remove) deletes.
 * WHY: tombstones do not expire by themselves, so each clean also deletes up to `limit` of the queue's expired ones.
 */
export async function cleanTx(tx: Tx, scope: Scope, req: CleanRequest, now: number): Promise<CleanResult> {
  const cutoff = now - (req.olderThanMs ?? 0);
  const finished = req.state !== 'waiting' && req.state !== 'delayed';
  const aged = (r: JobRecord): boolean => (finished ? r.finishedAt ?? r.createdAt : r.createdAt) <= cutoff && named(r, req);
  // WHY: the age mode of failed also takes superseded dead letters, merged in seq order.
  const history = await tx.scanHistory(scope);
  const deadOnes = req.state === 'failed' ? history.filter((r) => r.state === 'failed' && r.deadLetter !== null) : [];
  const matches = req.retainExpired || req.keepLast !== undefined ? await retentionMatches(tx, scope, req, history, now)
    : [...(await tx.scan(scope, { state: req.state })), ...deadOnes].filter(aged).sort((a, b) => a.seq - b.seq);
  const pick = matches.slice(0, req.limit);
  const superseded = new Set(history.map((h) => h.id));
  for (const rec of pick) {
    if (superseded.has(rec.id)) {
      await tx.deleteHistory(scope, rec.id);
      continue;
    }
    await deleteJob(tx, scope, rec, now);
    for (const h of history) if (supersededOf(h.id) === rec.id && h.deadLetter === null) await tx.deleteHistory(scope, h.id);
  }
  // WHY: clean is the only place expired tombstones are deleted, at most `limit` per call; nothing else purges them.
  await tx.purgeTombstones(scope, now, req.limit);
  return { removed: pick.length, remaining: matches.length > pick.length };
}

/** Counts, the oldest claimable waiting `runAt` and the dead-letter count, all from the transaction `tx`. */
export async function statsTx(tx: Tx, scope: Scope, now: number): Promise<StatsResult> {
  // WHY: stats runs, under the queue lock when the backend has no `read`, on every sweeper, alert and metrics read, so a backend's `countJobs` matters here:
  // without it these counts read every job of the queue, dead letters included.
  const counts = {} as Record<JobState, number>;
  for (const s of STATES) counts[s] = await tx.count(scope, { state: s });
  const paused = await tx.getFlag(scope, 'paused');
  // WHY: a paused queue's waiting jobs are blocked, so none of them is aging toward a claim.
  const oldest = paused ? null : (await tx.scan(scope, { state: 'waiting', order: { by: 'runAt', dir: 'asc' }, limit: 1 }))[0]?.runAt ?? null;
  // WHY: a superseded dead letter (history key `id#seq`) is a dead letter still, so it is counted.
  const old = (await tx.scanHistory(scope)).filter((r) => r.state === 'failed' && r.deadLetter !== null);
  const current = await tx.count(scope, { state: 'failed', deadLetter: {} });
  const deadLettersByReason: NonNullable<StatsResult['deadLettersByReason']> = {};
  for (const reason of REASONS) {
    // WHY: most queues hold no dead letter most of the time, so they pay for one count, not six.
    deadLettersByReason[reason] = (current === 0 ? 0 : await tx.count(scope, { state: 'failed', deadLetter: { reason } }))
      + old.filter((r) => r.deadLetter!.reason === reason).length;
  }
  return { counts: { ...counts, blocked: paused ? counts.waiting : 0 }, oldestWaitingRunAt: oldest, deadLetters: current + old.length, deadLettersByReason, now };
}

/*
 * SUREQ-CONTRACT: stats
 * WHY: counts, the oldest waiting runAt and the dead-letter count come from one transaction, so they never disagree.
 * WHY: the oldest skips blocked (paused) and not-yet-due jobs; a due delayed job ages from its runAt.
 */
export function stats(scope: Scope, req: Record<string, never>): (tx: Tx, now: number) => Promise<StatsResult> {
  check('stats', 'request', req, {});
  return (tx, now) => statsTx(tx, scope, now);
}

/**
 * Refuse a write to a queue that is being obliterated.
 * WHY: the check runs inside the write's own transaction, so no job, claim or schedule tick slips in behind the obliterate.
 */
export async function assertWritable(tx: Tx, scope: Scope): Promise<void> {
  if (await tx.getFlag(scope, 'obliterating')) throw new QueueObliteratingError({ queue: scope.queue });
}

export function checkObliterate(req: ObliterateRequest): void {
  check('obliterate', 'request', req, { force: bool, limit: int(1, MAX_ADMIN_LIMIT) }, ['limit']);
}

/*
 * SUREQ-CONTRACT: obliterate
 * WHY: the first call counts active jobs and sets the marker in one transaction; without `force`, active jobs refuse it and nothing is written.
 * WHY: the marker makes every other write throw, so a call that dies between pages leaves the queue blocked, and the next call (marker set, no check) goes on.
 * WHY: the call that deletes the last job also drops history, schedules and the pause flag, then clears the marker; seq and token counters stay, so a stale worker's token stays lower.
 */
export async function obliterateTx(tx: Tx, scope: Scope, req: ObliterateRequest, now: number): Promise<ObliterateResult> {
  if (!(await tx.getFlag(scope, 'obliterating'))) {
    const active = await tx.count(scope, { state: 'active' });
    if (active > 0 && !req.force) throw new QueueNotIdleError({ queue: scope.queue, active });
    await tx.setFlag(scope, 'obliterating', true);
  }
  const page = await tx.scan(scope, { limit: req.limit + 1 });
  for (const rec of page.slice(0, req.limit)) await deleteJob(tx, scope, rec, now);
  if (page.length > req.limit) return { removed: req.limit, done: false };
  // WHY: superseded records (`id#seq`) are job records too, so they count in `removed`.
  const superseded = (await tx.scanHistory(scope)).length;
  await tx.clearHistory(scope);
  for (const rec of await tx.scanSchedules(scope, {})) await tx.deleteSchedule(scope, rec.key);
  await tx.setFlag(scope, 'paused', false);
  await tx.setFlag(scope, 'obliterating', false);
  return { removed: page.length + superseded, done: true };
}
