import type { JobRecord } from '@sureq/core';
import type { JobScan } from './types.js';

/**
 * The reference semantics of `scanJobs`: the records that match every filter of `scan`, ordered (by default `seq`
 * ascending), then paged by `offset` and `limit`, as copies. A first backend can load a queue's jobs and call this; a
 * database answers the same question from an index instead.
 */
export function matchJobs(records: readonly JobRecord[], scan: JobScan): JobRecord[] {
  const f = scan;
  const hits: JobRecord[] = [];
  for (const rec of records) {
    if (f.state !== undefined && rec.state !== f.state) continue;
    if (f.names && !f.names.includes(rec.name)) continue;
    if (f.holdsKey !== undefined && !(rec.singletonHeld && rec.singletonKey === f.holdsKey)) continue;
    if (f.runAtAtMost !== undefined && rec.runAt > f.runAtAtMost) continue;
    if (f.leaseExpiresAtAtMost !== undefined && !(rec.lease && rec.lease.expiresAt <= f.leaseExpiresAtAtMost)) continue;
    if (f.claim && !(rec.lease && rec.lease.owner === f.claim.owner && rec.lease.claimId === f.claim.claimId)) continue;
    if (f.formatAtMost !== undefined && rec.formatVersion > f.formatAtMost) continue;
    const dl = f.deadLetter;
    if (dl && !(rec.deadLetter && (dl.reason === undefined || rec.deadLetter.reason === dl.reason) && (dl.atAtMost === undefined || rec.deadLetter.at <= dl.atAtMost))) continue;
    hits.push(rec);
  }
  const order = f.order ?? { by: 'seq', dir: 'asc' };
  if (order.by === 'queue') {
    const fifo = order.dir === 'fifo' ? 1 : -1;
    hits.sort((a, b) => b.priority - a.priority || fifo * (a.seq - b.seq));
  } else {
    const dir = order.dir === 'asc' ? 1 : -1;
    const by = order.by;
    const value = (r: JobRecord): number => (by === 'leaseExpiresAt' ? r.lease?.expiresAt : by === 'deadLetterAt' ? r.deadLetter?.at : r[by]) ?? -Infinity;
    hits.sort((a, b) => dir * (value(a) - value(b) || a.seq - b.seq));
  }
  const start = f.offset ?? 0;
  return hits.slice(start, f.limit === undefined ? undefined : start + f.limit).map((rec) => structuredClone(rec));
}
