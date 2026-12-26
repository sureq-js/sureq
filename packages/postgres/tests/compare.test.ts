import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { MemoryStore } from '@sureq/core';
import type { JobRecord, JobState, NewJob, ScheduleRecord, Scope, Store } from '@sureq/core';
import { createStore } from '@sureq/store-builder';
import { sqliteBackend } from '../../sqlite/src/backend.js';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

/*
 * Sends the same random calls, on one shared test clock, to the memory, SQLite and Postgres stores and compares every
 * answer. It finds option mixes nobody thought to test. The seeds are fixed, so a run repeats; to look further:
 * SUREQ_COMPARE_SEED=1000 SUREQ_COMPARE_ROUNDS=500 npx vitest run tests/compare.test.ts
 */
const SEED = Number(process.env['SUREQ_COMPARE_SEED'] ?? 1);
const ROUNDS = Number(process.env['SUREQ_COMPARE_ROUNDS'] ?? 20);
const STEPS = 400;

const START = 1_700_000_000_000;
const IDS = ['a', 'b', 'c', 'd', 'e', 'Z', 'é', '😀', '\uffee', "x'y", 'k%_'];
const NAMES = [null, 'm', 'n', 'ñ"\'', '😀'];
const PAYLOADS = ['{}', '"x"', 'null', '{"é":"\\u0000"}', '', new Uint8Array([0, 255, 1])];
const AGES = [0, 1, 5, 100, 1000, 60_000];
const STATES: JobState[] = ['waiting', 'delayed', 'active', 'completed', 'failed', 'cancelled'];
const REASONS = ['exhausted', 'unrecoverable', 'retryRejected', 'crashLimit', 'legacy'];

let time = START;
let url: string;
let schema: string;
let dir: string;
let stores: Store[];
const LABELS = ['memory', 'sqlite', 'postgres'];

beforeAll(async () => {
  url = await pgUrl();
  schema = freshSchema('compare');
  await migrate({ connectionString: url, schema });
  dir = mkdtempSync(join(tmpdir(), 'sureq-compare-'));
  const clock = () => time;
  stores = [
    new MemoryStore({ clock }),
    createStore(sqliteBackend({ path: join(dir, 'jobs.db'), busyTimeoutMs: 5000, clock })),
    new PostgresStore({ connectionString: url, schema, listen: false, ...({ clock } as object) }),
  ];
  for (const store of stores) await store.open();
});

afterAll(async () => {
  for (const store of stores ?? []) await store.close();
  if (dir) rmSync(dir, { recursive: true, force: true });
  await dropSchema(url, schema);
});

type Fields = Record<string, unknown>;
type Req<K extends 'renew' | 'complete' | 'fail' | 'release' | 'setProgress'> = Omit<Parameters<Store[K]>[1], 'id' | 'token'>;

/** An answer without what each store may choose itself: `seq` and `token` numbers, and whether a zero count is listed. */
function plain(value: unknown): unknown {
  if (typeof value === 'string') return value.replace(/#-?\d+$/, '#'); // a superseded record's `id#seq`
  if (value instanceof Uint8Array) return { bytes: Buffer.from(value).toString('hex') };
  if (Array.isArray(value)) return value.map(plain);
  if (typeof value !== 'object' || value === null) return value;
  const kept = Object.entries(value).filter(([k, v]) => v !== undefined && k !== 'seq' && k !== 'token' && !(v === 0 && REASONS.includes(k)));
  return Object.fromEntries(kept.map(([k, v]) => [k, plain(v)]));
}

const byKey = (key: string) => (a: Fields, b: Fields) => (String(a[key]) < String(b[key]) ? -1 : 1);

/** Whether two answers that differ are both allowed. */
function bothAllowed(op: string, memory: unknown, other: unknown): boolean {
  const [a, b] = [memory as Fields, other as Fields];
  // workers and swept jobs come in no set order
  if (op === 'listWorkers') return isDeepStrictEqual((a['workers'] as Fields[]).sort(byKey('workerId')), (b['workers'] as Fields[]).sort(byKey('workerId')));
  if (op === 'sweep') return isDeepStrictEqual({ ...a, swept: (a['swept'] as Fields[]).sort(byKey('id')) }, { ...b, swept: (b['swept'] as Fields[]).sort(byKey('id')) });
  // once an id that ran several times is deleted, Postgres still knows the last write of each run, the others of the newest
  return ['complete', 'fail', 'release'].includes(op) && a['reason'] === 'not-active' && b['repeated'] === true;
}

/** Of two jobs swept in the same ms either may take a free singleton key; from there on the stores rightly differ. */
function onlyHoldersDiffer(memory: unknown, other: unknown): boolean {
  if (!Array.isArray(memory) || !Array.isArray(other)) return false;
  const holders = (jobs: JobRecord[]) => jobs.filter((j) => j.singletonHeld).map((j) => j.singletonKey).sort();
  const rest = (jobs: JobRecord[]) => jobs.map((j) => ({ ...j, singletonHeld: null }));
  return isDeepStrictEqual(holders(memory), holders(other)) && isDeepStrictEqual(rest(memory), rest(other));
}

class SweepTie extends Error {}

/** mulberry32: a small seeded random number generator. */
function random(seed: number): () => number {
  let a = seed;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

async function round(seed: number): Promise<void> {
  const next = random(seed);
  const int = (n: number) => Math.floor(next() * n);
  const chance = (p: number) => next() < p;
  const pick = <T>(from: readonly T[]): T => from[int(from.length)]!;
  const maybe = <T extends object>(p: number, make: () => T): Partial<T> => (chance(p) ? make() : {});

  const namespace = `seed-${seed}`;
  const queues: Scope[] = [{ namespace, queue: 'q' }, { namespace, queue: 'é|q' }];
  const big = chance(0.15);
  const log: string[] = [];
  /** The token each store gave for the same claim. */
  const leases: { scope: Scope; id: string; tokens: number[] }[] = [];
  const claimIds: string[] = [];
  const schedules = new Map<string, ScheduleRecord | null>();

  /** Runs `run` on every store and compares the answers; returns the raw ones, memory's first. */
  async function same<T>(op: string, req: unknown, run: (store: Store, i: number) => Promise<T>): Promise<T[]> {
    log.push(`+${time - START} ${op} ${JSON.stringify(plain(req))}`);
    const raw: T[] = [];
    const answers = await Promise.all(stores.map(async (store, i) => {
      try {
        raw[i] = await run(store, i);
        return plain(raw[i]);
      } catch (error) {
        const { name, code } = error as { name: string; code?: string };
        return { threw: code ?? name, name };
      }
    }));
    for (const [i, answer] of answers.entries()) {
      if (isDeepStrictEqual(answer, answers[0]) || bothAllowed(op, answers[0], answer)) continue;
      if (op === 'list' && onlyHoldersDiffer(answers[0], answer)) throw new SweepTie();
      expect(answer, `seed ${seed}: ${LABELS[i]} differs from memory in the last of these calls\n${log.slice(-15).join('\n')}\n`).toEqual(answers[0]);
    }
    return raw;
  }

  const history = () => maybe(0.6, () => ({ history: chance(0.15) ? (false as const) : { ...maybe(0.6, () => ({ max: 1 + int(4) })), ...maybe(0.3, () => ({ pausedMs: int(50) })) } }));
  const retention = () => maybe(0.6, () => ({ retention: { ...maybe(0.15, () => ({ discard: true })), ...maybe(0.8, () => ({ retainMs: pick(AGES) })) } }));
  const lease = () => (leases.length > 0 ? pick(leases.slice(-6)) : { scope: queues[0]!, id: 'a', tokens: [1, 1, 1] });
  const newJob = (id = pick(IDS)): NewJob => ({
    id,
    data: pick(PAYLOADS),
    formatVersion: chance(0.1) ? 2 : 1,
    maxAttempts: 1 + int(4),
    name: pick(NAMES),
    ...maybe(0.4, () => ({ priority: int(5) - 2 })),
    ...maybe(0.15, () => ({ first: true })),
    ...(chance(0.3) ? { delayMs: pick(AGES) } : maybe(0.15, () => ({ runAt: time + int(3000) - 1000 }))),
    ...maybe(0.3, () => ({ uniqueWhile: pick(['pending', 'retained'] as const) })),
    ...maybe(0.7, () => ({ onDuplicate: pick(['ignore', 'replace', 'reject'] as const) })),
    ...maybe(0.35, () => ({ singletonKey: pick(['s1', 's2']) })),
    ...maybe(0.2, () => ({ keep: '{"k":1}' })),
    ...maybe(0.1, () => ({ tags: ['t', 'é'], meta: 'm', ext: { a: [1, null, { b: 'c' }] }, missedTicks: 2 })),
    ...maybe(0.2, () => ({ dataVersion: int(3) })),
  });

  async function listPending(scope: Scope): Promise<void> {
    for (const state of ['waiting', 'delayed'] as const) await list(scope, { state, offset: 0, limit: 1000, order: 'asc' });
  }
  const list = (scope: Scope, req: Parameters<Store['list']>[1]) => same('list', req, (s) => s.list(scope, req));

  async function everything(): Promise<void> {
    for (const scope of queues) {
      await same('counts', scope, (s) => s.counts(scope));
      await same('stats', scope, (s) => s.stats(scope, {}));
      for (const state of STATES) await list(scope, { state, offset: 0, limit: 1000, order: 'asc' });
      for (const id of IDS) await same('getAttempts', id, (s) => s.getAttempts(scope, { id }));
      await same('listSchedules', scope, (s) => s.listSchedules(scope, { limit: 100 }));
    }
    await same('listWorkers', {}, (s) => s.listWorkers({ namespace }, {}));
  }

  /** What a step can do, and how often. */
  const steps: [weight: number, run: (scope: Scope) => Promise<unknown>][] = [
    [20, (scope) => {
      const jobs = Array.from({ length: chance(0.7) ? 1 : 1 + int(5) }, () => newJob());
      const atomic = chance(0.3);
      return same('add', { jobs, atomic }, (s) => (atomic ? s.add(scope, jobs, { atomic }) : s.add(scope, jobs)));
    }],
    [16, async (scope) => {
      const claimId = claimIds.length > 0 && chance(0.1) ? pick(claimIds) : `c${claimIds.length}`;
      claimIds.push(claimId);
      const req = {
        workerId: pick(['w1', 'w2']), limit: 1 + int(big ? 60 : 4), leaseMs: pick([1000, 5000, 60_000]), claimId,
        ...maybe(0.3, () => ({ names: [...new Set([pick(NAMES), pick(NAMES)])] })),
        ...maybe(0.3, () => ({ order: 'lifo' as const })),
        ...maybe(0.2, () => ({ hold: true })),
        ...maybe(0.7, () => ({ history: chance(0.15) ? (false as const) : { ...maybe(0.5, () => ({ max: 1 + int(4) })), ...maybe(0.3, () => ({ host: 'h' })) } })),
        ...maybe(0.7, () => ({ maxFormat: 1 + int(2) })),
        ...maybe(0.1, () => ({ leaseMsByName: { m: 2000 } })),
      };
      const got = await same('claim', req, (s) => s.claim(scope, req));
      for (const [n, job] of (got[0]?.jobs ?? []).entries()) leases.push({ scope, id: job.id, tokens: got.map((g) => g.jobs[n]!.lease!.token) });
    }],
    [7, () => {
      const { scope, id, tokens } = lease();
      const req: Req<'renew'> = { leaseMs: 5000, ...maybe(0.3, () => ({ started: true })) };
      return same('renew', { id, ...req }, (s, i) => s.renew(scope, { id, token: tokens[i]!, ...req }));
    }],
    [8, () => {
      const { scope, id, tokens } = lease();
      const req: Req<'complete'> = { result: chance(0.3) ? null : pick(PAYLOADS), ...history(), ...retention() };
      return same('complete', { id, ...req }, (s, i) => s.complete(scope, { id, token: tokens[i]!, ...req }));
    }],
    [10, () => {
      const { scope, id, tokens } = lease();
      const req: Req<'fail'> = {
        error: pick(PAYLOADS), ...maybe(0.4, () => ({ retryInMs: pick(AGES) })), ...history(), ...retention(),
        ...maybe(0.8, () => ({
          deadLetter: chance(0.25) ? (false as const) : { ...maybe(0.7, () => ({ reason: pick(['exhausted', 'unrecoverable', 'retryRejected'] as const) })), ...maybe(0.4, () => ({ keepMs: pick(AGES) })) },
        })),
      };
      return same('fail', { id, ...req }, (s, i) => s.fail(scope, { id, token: tokens[i]!, ...req }));
    }],
    [4, () => {
      const { scope, id, tokens } = lease();
      const req: Req<'release'> = {
        refundAttempt: chance(0.5), handlerStarted: chance(0.5), ...maybe(0.3, () => ({ delayMs: pick(AGES) })),
        ...maybe(0.5, () => ({ reason: pick(['shutdown', 'pause', 'snooze'] as const) })), ...history(),
      };
      return same('release', { id, ...req }, (s, i) => s.release(scope, { id, token: tokens[i]!, ...req }));
    }],
    [2, () => {
      const { scope, id, tokens } = lease();
      const progress = `p${int(9)}`;
      return same('setProgress', { id, progress }, (s, i) => s.setProgress(scope, { id, token: tokens[i]!, progress }));
    }],
    [5, (scope) => {
      const req = {
        limit: 1000, maxCrashes: 1 + int(3), failError: 'f', poisonError: 'p', ...history(), ...retention(),
        ...maybe(0.7, () => ({ deadLetter: chance(0.3) ? (false as const) : maybe(0.5, () => ({ keepMs: pick(AGES) })) })),
      };
      return same('sweep', req, (s) => s.sweep(scope, req));
    }],
    [3, (scope) => {
      const req = { id: pick(IDS), ...history(), ...retention() };
      return same('cancel', req, (s) => s.cancel(scope, req));
    }],
    [2, (scope) => {
      const id = pick(IDS);
      return same('remove', id, (s) => s.remove(scope, { id }));
    }],
    [3, async (scope) => {
      const id = pick(IDS);
      const [current] = await same('get', id, (s) => s.get(scope, id));
      const patch = chance(0.5) ? { priority: int(5) } : chance(0.5) ? { delayMs: pick(AGES) } : { data: pick(PAYLOADS), runAt: time + int(2000) - 500 };
      const req = { id, expectedRev: (current?.rev ?? 1) + (chance(0.1) ? 1 : 0), patch };
      await same('update', req, (s) => s.update(scope, req));
    }],
    [1, (scope) => {
      const paused = chance(0.4);
      return same('setPaused', paused, (s) => s.setPaused(scope, paused));
    }],
    [8, (scope) => {
      const limit = 1 + int(big ? 50 : 4);
      const age = () => maybe(0.5, () => ({ olderThanMs: pick(AGES) }));
      const mode = int(3);
      const req = {
        state: pick(['completed', 'failed', 'cancelled'] as const), limit,
        ...(mode === 0 ? { retainExpired: true, ...age() } : mode === 1 ? { keepLast: int(3), ...age() } : { olderThanMs: pick(AGES) }),
        ...(chance(0.25) ? { name: pick(NAMES) } : maybe(0.25, () => ({ excludeNames: [pick(['m', 'n', '😀'])] }))),
      };
      return same('clean', req, (s) => s.clean(scope, req));
    }],
    [4, (scope) => {
      const req = {
        ...(chance(0.5)
          ? { ids: [...new Set([pick(IDS), pick(IDS)])] }
          : { filter: { ...maybe(0.4, () => ({ reason: pick(['exhausted', 'unrecoverable', 'legacy', 'crashLimit'] as const) })), ...maybe(0.3, () => ({ olderThanMs: pick(AGES) })) } }),
        limit: 2 + int(3), ...maybe(0.3, () => ({ resetAttempts: false })), ...maybe(0.3, () => ({ delayMs: pick(AGES) })), ...maybe(0.3, () => ({ priority: int(4) })),
      };
      return same('redrive', req, (s) => s.redrive(scope, req));
    }],
    [3, (scope) => list(scope, {
      state: pick(['waiting', 'delayed', 'active', 'completed', 'failed'] as const), offset: int(big ? 150 : 4), limit: 1 + int(big ? 200 : 5), order: pick(['asc', 'desc'] as const),
      ...maybe(0.7, () => ({ orderBy: pick(['seq', 'runAt', 'startedAt', 'finishedAt'] as const) })), ...maybe(0.3, () => ({ name: pick(NAMES) })),
    })],
    [1, async (scope) => {
      if (!big) return;
      const delayMs = pick(AGES); // many delayed jobs due at once
      const jobs = Array.from({ length: 260 }, (_, n): NewJob => ({ id: `b${n}`, data: '{}', formatVersion: 1, maxAttempts: 2, name: pick(NAMES), delayMs: delayMs + (n % 3) }));
      await same('add', { bulk: jobs.length, delayMs }, (s) => s.add(scope, jobs));
    }],
    [3, async (scope) => {
      const key = pick(['k', 'é', '😀']);
      const at = scope.queue + key;
      const known = schedules.get(at) ?? null;
      const reread = async () => schedules.set(at, (await same('getSchedule', key, (s) => s.getSchedule(scope, { key })))[0] ?? null);
      if (known === null || chance(0.15)) {
        const schedule = {
          formatVersion: 1, key, kind: 'every' as const, everyMs: 1000, anchorAt: 0, template: { name: null, data: '{}', opts: {} },
          overlap: pick(['skip', 'queue', 'allow'] as const), maxQueued: 1 + int(3), paused: chance(0.1), nextRunAt: time + int(1000),
          lastFiredFor: null, lastJobId: null, queuedTicks: [], runCount: 0, definitionHash: 'h', definitionVersion: 0,
        };
        await same('putSchedule', schedule, (s) => s.putSchedule(scope, { schedule, expectedRev: known?.rev ?? null }));
      } else if (chance(0.1)) {
        await same('deleteSchedule', key, (s) => s.deleteSchedule(scope, { key }));
      } else if (known.nextRunAt !== null) {
        const queued = chance(0.6) ? known.queuedTicks[0] : undefined;
        const tick = queued ?? known.nextRunAt;
        const job: NewJob = { id: `sched:${key}:${tick}`, data: '{}', formatVersion: 1, maxAttempts: 1, runAt: tick, onDuplicate: 'ignore' };
        const req = { key, expectedRev: known.rev, job, ...(queued === undefined ? { mode: 'tick' as const, nextRunAt: tick + 1000 } : { mode: 'backlog' as const }) };
        await same('fireSchedule', req, (s) => s.fireSchedule(scope, req));
      }
      await reread();
    }],
    [2, () => {
      const ns = { namespace };
      const workerId = pick(['w1', 'w2', 'é']);
      if (chance(0.4)) {
        const req = { workerId, queues: ['q'], concurrency: 2, sureqVersion: '1.0.0', formatVersion: 1, heartbeatIntervalMs: 1000, host: 'h', pid: 1, labels: { a: 'b' }, scheduler: chance(0.5) };
        return same('registerWorker', req, (s) => s.registerWorker(ns, req));
      }
      if (chance(0.6)) {
        const req = { workerId, activeJobs: int(3), concurrency: 2, status: pick(['running', 'paused', 'draining'] as const), scheduler: chance(0.5) };
        return same('heartbeatWorker', req, (s) => s.heartbeatWorker(ns, req));
      }
      if (chance(0.5)) return same('purgeWorkers', {}, (s) => s.purgeWorkers(ns, { staleIntervals: 3, limit: 1000 }));
      return same('unregisterWorker', workerId, (s) => s.unregisterWorker(ns, { workerId }));
    }],
    [0.3, async (scope) => {
      const req = { force: chance(0.7), limit: 1 + int(big ? 80 : 6) };
      // which jobs one call takes is each store's own choice, so run it to the end
      await same('obliterate', req, async (s) => {
        for (let removed = 0; ;) {
          const page = await s.obliterate(scope, req);
          removed += page.removed;
          if (page.done) return removed;
        }
      });
      schedules.clear();
    }],
  ];
  const total = steps.reduce((sum, [weight]) => sum + weight, 0);

  try {
    for (let n = 1; n <= STEPS; n++) {
      if (chance(0.35)) time += chance(0.03) ? 700_000 : pick([1, 3, 10, 100, 999, 1000, 60_000]);
      const scope = queues[chance(0.8) ? 0 : 1]!;
      let at = next() * total;
      const [, run] = steps.find(([weight]) => (at -= weight) < 0)!;
      await run(scope);
      await listPending(scope);
      if (n % 40 === 0) await everything();
    }
  } catch (error) {
    if (!(error instanceof SweepTie)) throw error;
  }
}

// a round takes about 1 s alone, but over 10 s on a small CI machine while claim.test.ts runs its heavy repeats beside it
it('memory, SQLite and Postgres give the same answers to the same random calls', { timeout: 60_000 + ROUNDS * 30_000 }, async () => {
  for (let n = 0; n < ROUNDS; n++) await round(SEED + n);
});
