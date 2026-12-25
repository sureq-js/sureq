// Retention: the write that finishes a job deletes it or stamps when it may be deleted, and `clean` deletes by those rules.
import type { CleanRequest, JobRecord, RetentionDirective, Scope } from '@sureq/core';
import type { RuleTx as Tx } from '../facade.js';
import { matchRetention } from '../match.js';
import type { RetentionScan } from '../types.js';
import { deleteJob } from './admin.js';
import { bad, int, isObj, safeAt, type Pred } from './check.js';

/** The `retention` field of a finishing write: `discard: true` or `retainMs` (>= 0), not both. */
export const retentionOf: Pred = (v) => isObj(v) && Object.keys(v).every((k) => k === 'discard' || k === 'retainMs') &&
  (v['discard'] === undefined || v['discard'] === true) && (v['retainMs'] === undefined || int(0)(v['retainMs'])) &&
  (v['discard'] === undefined || v['retainMs'] === undefined);

/**
 * Write a job that just finished, under the request's `retention`, in place of `tx.put`.
 * WHY: it runs after `lastFinal` is set, so a discarded job leaves a tombstone and a repeat of its write still answers.
 * WHY: a dead letter marked in this same write keeps its own `retainUntil` (`deadLetter.keepMs`); retention is ignored.
 * WHY: `retainUntil` is store time plus `retainMs`; without `retainMs` the job has no age limit.
 */
export async function finish(op: string, tx: Tx, scope: Scope, rec: JobRecord, now: number, ext: RetentionDirective | undefined): Promise<void> {
  if (rec.deadLetter === null && ext?.discard) return deleteJob(tx, scope, rec, now);
  if (rec.deadLetter === null) {
    if (ext?.retainMs !== undefined) safeAt(op, now + ext.retainMs, 'retention.retainMs puts retainUntil');
    rec.retainUntil = ext?.retainMs === undefined ? null : now + ext.retainMs;
  }
  await tx.put(scope, rec);
}

/** `clean`'s retention fields: `keepLast` or `retainExpired` on a finished state only, `name` or `excludeNames`. */
export function checkCleanModes(req: CleanRequest): void {
  if (req.excludeNames !== undefined && !(Array.isArray(req.excludeNames) && req.excludeNames.every((n) => typeof n === 'string'))) bad('clean', 'excludeNames must be an array of strings');
  if (req.name !== undefined && req.excludeNames !== undefined) bad('clean', 'name and excludeNames cannot both be set');
  if (req.keepLast !== undefined && req.retainExpired === true) bad('clean', 'keepLast and retainExpired cannot both be set');
  if ((req.keepLast !== undefined || req.retainExpired === true) && (req.state === 'waiting' || req.state === 'delayed')) bad('clean', 'keepLast and retainExpired need a finished state');
}

/** The jobs a retention `clean` matches, in the order it deletes them: the first `limit + 1`, enough to know if any remain. */
export async function retentionMatches(tx: Tx, scope: Scope, req: CleanRequest, history: readonly JobRecord[], now: number): Promise<JobRecord[]> {
  const { state, keepLast, olderThanMs, name, excludeNames } = req;
  const scan: RetentionScan = {
    state: state as RetentionScan['state'], now, limit: req.limit + 1, ...(keepLast !== undefined && { keepLast }),
    ...(olderThanMs !== undefined && { olderThanMs }), ...(name !== undefined && { name }), ...(excludeNames !== undefined && { excludeNames }),
  };
  const live = await tx.retention(scope, scan);
  // WHY: a superseded record (`id#seq`) goes by the same rule as a live one, but a count ranks them on their own, so reused
  // ids never push out a live job; a superseded dead letter is a dead letter still and never goes here.
  const old = matchRetention(history.filter((r) => r.deadLetter === null), scan);
  if (old.length === 0) return live;
  const at = (r: JobRecord): number => (keepLast === undefined ? r.retainUntil : null) ?? r.finishedAt! + (olderThanMs ?? 0);
  return [...live, ...old].sort((a, b) => at(a) - at(b) || a.seq - b.seq).slice(0, scan.limit);
}
