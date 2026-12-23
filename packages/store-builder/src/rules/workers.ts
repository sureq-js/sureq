// The worker registry: one record per running worker, per namespace. Core only reads it to show who is running
// (queue.getWorkers) and to warn about version skew; claims, renewals and sweeps never look at it, so a lost or
// wiped record costs nothing but a listing until the worker's next heartbeat registers it again.
// Same rules as store.ts: each function checks its request first, then returns the body store.ts runs inside
// its one transaction with the one clock read.
import type { HeartbeatWorkerRequest, ListWorkersResult, NamespaceScope, RegisterWorkerRequest, RegisterWorkerResult } from '@sureq/core';
import { facade, readTx, type RuleTx as Tx } from '../facade.js';
import type { StoreBackend, StoreTx } from '../types.js';
import { bool, check, idOf, int, isObj, oneOf, str, text } from './check.js';

type Body<T> = (tx: Tx, now: number) => Promise<T>;

const MAX_PURGE_LIMIT = 1000;
// The limits core puts on worker records: names of at most 255 UTF-8 bytes; at most 10 labels, each key and value
// 1 to 64 characters.
const name = idOf(255);
const label = (v: unknown): boolean => str(v) && (v as string).length >= 1 && (v as string).length <= 64;
const REGISTER = {
  workerId: name, queues: (v: unknown) => Array.isArray(v) && v.every(name), names: (v: unknown) => Array.isArray(v) && v.every((n) => n === null || name(n)),
  concurrency: int(1), sureqVersion: text, formatVersion: int(1), heartbeatIntervalMs: int(1), host: str,
  pid: (v: unknown) => v === null || int(0)(v), scheduler: bool,
  labels: (v: unknown) => isObj(v) && Object.keys(v).length <= 10 && Object.entries(v).every(([k, x]) => label(k) && label(x)),
};
const HEARTBEAT = { workerId: name, activeJobs: int(0), concurrency: int(1), status: oneOf('running', 'paused', 'draining'), scheduler: bool };

/** A namespace-wide call (rules 1 and 2): open check, scope check, one transaction, one clock read; `ready` runs again inside it. */
export function inNamespace<T>(backend: StoreBackend, ready: () => void, op: string, ns: NamespaceScope, body: Body<T>): Promise<T> {
  ready();
  check(op, 'scope', ns, { namespace: text }, ['namespace']);
  const run = async (stx: StoreTx): Promise<T> => {
    // WHY: a call queued before close must not be served after it.
    ready();
    const tx = facade(stx);
    return body(tx, await tx.now());
  };
  const lock = { namespace: ns.namespace, queue: null };
  return op === 'listWorkers' ? readTx(backend, lock, run) : backend.transact(lock, run);
}

/*
 * SUREQ-CONTRACT: registerWorker
 * WHY: an upsert that keeps only the old record's `startedAt`, so a worker that registers again after a dropped
 * connection still shows when it started; a worker whose record was purged gets a new `startedAt` (store now).
 * `lastHeartbeatAt` is store now; the record runs, idle.
 */
export function registerWorker(ns: NamespaceScope, req: RegisterWorkerRequest): Body<RegisterWorkerResult> {
  check('registerWorker', 'request', req, REGISTER, Object.keys(REGISTER).filter((k) => k !== 'names'));
  return async (tx, now) => {
    const { names, ...rest } = req;
    const startedAt = (await tx.getWorker(ns.namespace, req.workerId))?.startedAt ?? now;
    await tx.putWorker(ns.namespace, { ...rest, names: names ?? null, activeJobs: 0, status: 'running', startedAt, lastHeartbeatAt: now });
    return { startedAt, now };
  };
}

/*
 * SUREQ-CONTRACT: heartbeatWorker
 * WHY: refreshes `lastHeartbeatAt` to store now with the worker's counters; a record that is gone is not
 * recreated (`ok: false`), so the worker knows to register again.
 */
export function heartbeatWorker(ns: NamespaceScope, req: HeartbeatWorkerRequest): Body<{ ok: boolean }> {
  check('heartbeatWorker', 'request', req, HEARTBEAT, Object.keys(HEARTBEAT));
  return async (tx, now) => {
    const rec = await tx.getWorker(ns.namespace, req.workerId);
    if (!rec) return { ok: false };
    const { activeJobs, concurrency, status, scheduler } = req;
    await tx.putWorker(ns.namespace, { ...rec, activeJobs, concurrency, status, scheduler, lastHeartbeatAt: now });
    return { ok: true };
  };
}

/*
 * SUREQ-CONTRACT: unregisterWorker
 * WHY: a graceful shutdown deletes the record; deleting one that is gone is not an error.
 */
export function unregisterWorker(ns: NamespaceScope, req: { workerId: string }): Body<void> {
  check('unregisterWorker', 'request', req, { workerId: name }, ['workerId']);
  return (tx) => tx.deleteWorker(ns.namespace, req.workerId);
}

/*
 * SUREQ-CONTRACT: listWorkers
 * WHY: every record of the namespace, or those whose `queues` include `queue`, with store now: core judges
 * liveness as `now - lastHeartbeatAt` on the store's one clock, never a pod's.
 */
export function listWorkers(ns: NamespaceScope, req: { queue?: string }): Body<ListWorkersResult> {
  check('listWorkers', 'request', req, { queue: name });
  return async (tx, now) => {
    const workers = (await tx.scanWorkers(ns.namespace)).filter((w) => req.queue === undefined || w.queues.includes(req.queue));
    return { workers, now };
  };
}

/*
 * SUREQ-CONTRACT: purgeWorkers
 * WHY: deletes at most `limit` records whose `lastHeartbeatAt` is before `now - staleIntervals × heartbeatIntervalMs`, by
 * store time and each by its own interval, so a worker that beats slowly is never purged at a faster worker's pace; a
 * dead worker's record goes away without anyone unregistering it.
 */
export function purgeWorkers(ns: NamespaceScope, req: { staleIntervals: number; limit: number }): Body<{ removed: number }> {
  check('purgeWorkers', 'request', req, { staleIntervals: int(0), limit: int(1, MAX_PURGE_LIMIT) }, ['staleIntervals', 'limit']);
  return async (tx, now) => {
    const stale = (await tx.scanWorkers(ns.namespace)).filter((w) => w.lastHeartbeatAt < now - req.staleIntervals * w.heartbeatIntervalMs).slice(0, req.limit);
    for (const w of stale) await tx.deleteWorker(ns.namespace, w.workerId);
    return { removed: stale.length };
  };
}
