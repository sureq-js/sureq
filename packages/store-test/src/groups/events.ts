import assert from 'node:assert/strict';
import type { JobRecord, JobState, NewJob, Scope, Store, StoreEvent } from '@sureq/core';
import { newId, type TestEnv } from '../harness.js';
import type { ConformanceGroup } from './types.js';
import { eventually, fireJob, scheduleInput, sweepReq } from './util.js';

const A = { publish: true, podId: 'A' } as const;
const B = { publish: true, podId: 'B' } as const;
const STATUS_START = { connected: true, gap: false };

/** The records and statuses one subscription received; `take` waits for a record and consumes it. */
interface Recorder {
  readonly events: StoreEvent[];
  readonly statuses: { connected: boolean; gap: boolean }[];
  /** Wait for the first record of `jobId` with `op` (any job when `jobId` is null), remove it from `events` and return it. */
  take(jobId: string | null, op: string, what: string): Promise<StoreEvent>;
  off(): Promise<void>;
}

/** Subscribe `store` to `scope`; `env.timeScale` stretches the wait for a record. */
async function watch(env: TestEnv, store: Store, scope: Scope): Promise<Recorder> {
  assert.equal(typeof store.subscribeEvents, 'function', 'a store declaring events has subscribeEvents');
  const events: StoreEvent[] = [];
  const statuses: { connected: boolean; gap: boolean }[] = [];
  const off = await store.subscribeEvents!(scope, { onEvent: (e) => void events.push(e), onStatus: (s) => void statuses.push(s) });
  const match = (jobId: string | null, op: string) => (e: StoreEvent): boolean => e.op === op && (jobId === null ? e.jobId === undefined : e.jobId === jobId);
  return {
    events,
    statuses,
    async take(jobId, op, what) {
      const found = await eventually(() => events.some(match(jobId, op)), 2000 * env.timeScale);
      assert.ok(found, `${what}: a ${op} record for ${jobId ?? 'the queue'} is delivered`);
      return events.splice(events.findIndex(match(jobId, op)), 1)[0]!;
    },
    off,
  };
}

/** A job whose data is a marker no record may carry. */
const jobWith = (env: TestEnv, over: Partial<NewJob> = {}): NewJob => {
  const id = newId();
  return env.job({ id, data: JSON.stringify(`data-${id}`), ...over });
};

/** Add one job through `store`; it must be added. */
async function addVia(store: Store, scope: Scope, job: NewJob): Promise<JobRecord> {
  const [out] = await store.add(scope, [job]);
  assert.equal(out?.status, 'added', `job ${job.id} is added`);
  return (out as { job: JobRecord }).job;
}

/** Claim through `store` as worker `wA`; the claim must take job `id`. */
async function claimVia(env: TestEnv, store: Store, scope: Scope, id: string): Promise<JobRecord> {
  const res = await store.claim(scope, { workerId: 'wA', limit: 1, leaseMs: env.leaseMs, claimId: newId() });
  assert.equal(res.jobs[0]?.id, id, `the claim takes job ${id}`);
  return res.jobs[0]!;
}

/** What one record must say besides what every record says. */
interface Want {
  /** The state before; a list allows any of them. */
  from: JobState | readonly JobState[] | undefined;
  /** The states the job may be in after the write; the record's `to` must also equal the stored state. Absent: no `to`. */
  to?: readonly JobState[];
  reason?: string;
  workerId?: string;
  progress?: string;
}

const RECORD_KEYS = new Set(['queue', 'jobId', 'op', 'from', 'to', 'reason', 'rev', 'attempt', 'at', 'podId', 'workerId', 'progress']);

/**
 * Take the `op` record of `jobId` and check it against the table: states, reason, worker, the stored `rev` and `attempt`,
 * `podId` A and `at` between `since` and now. `before` is the stored record before a remove.
 */
async function expectRecord(
  env: TestEnv, a: Store, r: Recorder, s: Scope, label: string, jobId: string, op: string, since: number, want: Want, before?: JobRecord,
): Promise<StoreEvent> {
  const e = await r.take(jobId, op, label);
  const until = await a.now();
  const job = await a.get(s, jobId);
  assert.equal(e.queue, s.queue, `${label}: queue`);
  assert.equal(e.podId, 'A', `${label}: podId is the writer's`);
  assert.ok(Number.isInteger(e.at) && e.at >= since && e.at <= until, `${label}: at ${e.at} is store time of the write (${since}..${until})`);
  if (Array.isArray(want.from)) assert.ok(want.from.includes(e.from!), `${label}: from ${e.from} is one of ${want.from.join(', ')}`);
  else assert.equal(e.from, want.from, `${label}: from`);
  if (want.to === undefined) {
    assert.equal(e.to, undefined, `${label}: no to`);
    assert.equal(job, null, `${label}: the job is gone`);
    assert.ok(Number.isInteger(e.rev) && e.rev >= before!.rev, `${label}: rev ${e.rev} is not below the last stored ${before!.rev}`);
  } else {
    assert.ok(job, `${label}: the job exists`);
    assert.equal(e.to, job.state, `${label}: to is the stored state`);
    assert.ok(want.to.includes(job.state), `${label}: state ${job.state} is one of ${want.to.join(', ')}`);
    assert.equal(e.rev, job.rev, `${label}: rev is the stored rev`);
    assert.equal(e.attempt, job.attempt, `${label}: attempt is the stored attempt`);
  }
  assert.equal(e.reason, want.reason, `${label}: reason`);
  if (want.workerId !== undefined) assert.equal(e.workerId, want.workerId, `${label}: workerId is the lease owner`);
  if (want.progress !== undefined) assert.equal(e.progress, want.progress, `${label}: progress`);
  carriesNoJobData(e, label);
  return e;
}

/** Records name what changed: no data, result or error, and no field outside the contract's list. */
function carriesNoJobData(e: StoreEvent, label: string): void {
  for (const key of Object.keys(e)) assert.ok(RECORD_KEYS.has(key), `${label}: a record has no field ${key}`);
  assert.doesNotMatch(JSON.stringify(e), /data-|result-|error-/, `${label}: a record carries no job data, result or error`);
}

/**
 * Records of `r` about `jobId` still unconsumed. The records of one job arrive in the order its writes committed, so once
 * a later write of the same job is heard, every record of its earlier writes has arrived too.
 */
const about = (r: Recorder, jobId: string): StoreEvent[] => r.events.filter((e) => e.jobId === jobId);

/**
 * Wait the delivery window and check no record matching `unwanted` arrives. Only for records no later write of the same
 * job can prove absent (another queue's jobs, queue records); there is no order across jobs to lean on.
 */
async function quiet(env: TestEnv, r: Recorder, unwanted: (e: StoreEvent) => boolean, what: string): Promise<void> {
  const heard = await eventually(() => r.events.some(unwanted), 200 * env.timeScale);
  assert.equal(heard, false, what);
}

export const eventsGroup: ConformanceGroup = {
  name: 'events',
  mode: 'fake',
  register(t) {
    t.test('events: a completed job on store A reaches a subscriber on store B', async (env) => {
      const s = env.scope();
      const b = await env.openWith(B);
      const r = await watch(env, b, s);
      try {
        const a = await env.openWith(A);
        const job = await addVia(a, s, jobWith(env));
        const held = await claimVia(env, a, s, job.id);
        const since = await a.now();
        assert.ok((await a.complete(s, { id: job.id, token: held.token, result: `"result-${job.id}"` })).ok);
        await expectRecord(env, a, r, s, 'complete', job.id, 'complete', since, { from: 'active', to: ['completed'], workerId: 'wA' });
        assert.deepEqual(r.statuses, [STATUS_START], 'onStatus reports connected without a gap, once');
      } finally {
        await r.off();
      }
    }, { requires: 'events' });

    t.test('events: a write that does not commit publishes nothing', async (env) => {
      const s = env.scope();
      const b = await env.openWith(B);
      const r = await watch(env, b, s);
      try {
        const a = await env.openWith(A);
        const held = await addVia(a, s, jobWith(env));
        const lease = await claimVia(env, a, s, held.id);
        await r.take(held.id, 'add', 'add');
        await r.take(held.id, 'claim', 'claim');
        // refused writes: a stale token, and with transactions an atomic batch one duplicate rejects
        const stale = await a.complete(s, { id: held.id, token: lease.token + 1, result: null });
        assert.equal(stale.ok, false, 'a complete with a wrong token is refused');
        const [x, z] = [jobWith(env), jobWith(env)];
        if (env.caps.transactions) {
          const out = await a.add(s, [x, env.job({ id: held.id, onDuplicate: 'reject' }), z], { atomic: true });
          assert.deepEqual(out.map((o) => o.status), ['not-applied', 'duplicate', 'not-applied'], 'the atomic batch is refused');
        }
        // a later write of each job that does commit: once heard, any record of the refused writes would have arrived first
        assert.ok((await a.complete(s, { id: held.id, token: lease.token, result: null })).ok);
        await r.take(held.id, 'complete', 'the committed complete');
        assert.deepEqual(about(r, held.id), [], 'the refused complete and the refused duplicate published nothing');
        if (env.caps.transactions) {
          for (const job of [x, z]) {
            await addVia(a, s, job);
            assert.ok((await a.cancel(s, { id: job.id })).ok);
            await r.take(job.id, 'cancel', 'the committed cancel');
            assert.deepEqual(about(r, job.id).map((e) => e.op), ['add'], 'only the committed add, not one of the rolled-back batch');
          }
        }
      } finally {
        await r.off();
      }
    }, { requires: 'events' });

    t.test('events: publish false suppresses the record', async (env) => {
      const s = env.scope();
      const b = await env.openWith(B);
      const r = await watch(env, b, s);
      try {
        const c = await env.openWith({ publish: false, podId: 'C' });
        const silent = await addVia(c, s, jobWith(env));
        const lease = await claimVia(env, c, s, silent.id);
        assert.ok((await c.complete(s, { id: silent.id, token: lease.token, result: null })).ok);
        const a = await env.openWith(A);
        // a later write of the same job by a publishing store: once heard, the silent writes would have arrived first
        assert.ok((await a.remove(s, { id: silent.id })).removed);
        await r.take(silent.id, 'remove', 'the published remove');
        assert.deepEqual(about(r, silent.id), [], 'the store opened with publish false published nothing');
        assert.deepEqual(r.events.filter((e) => e.podId === 'C'), [], 'no record names the silent store');
      } finally {
        await r.off();
      }
    }, { requires: 'events' });

    t.test('events: each transition publishes the op, states and revision the contract lists', async (env) => {
      const s = env.scope();
      const b = await env.openWith(B);
      const r = await watch(env, b, s);
      try {
        const a = await env.openWith(A);
        const PENDING = ['waiting', 'delayed'] as const;
        const step = async (label: string, jobId: string, op: string, write: () => Promise<unknown>, want: Want, before?: JobRecord) => {
          const since = await a.now();
          await write();
          return expectRecord(env, a, r, s, label, jobId, op, since, want, before);
        };
        const ok = (write: () => Promise<{ ok: boolean }>) => async () => assert.ok((await write()).ok);
        const claim = (id: string) => async () => void (await claimVia(env, a, s, id));
        const lease = async (id: string): Promise<number> => (await a.get(s, id))!.token;

        // add: a new job, waiting and delayed
        const j1 = jobWith(env);
        await step('add waiting', j1.id, 'add', () => addVia(a, s, j1), { from: undefined, to: ['waiting'] });
        const j2 = jobWith(env, { delayMs: 1000 });
        await step('add delayed', j2.id, 'add', () => addVia(a, s, j2), { from: undefined, to: ['delayed'] });

        // claim, setProgress, complete
        await step('claim', j1.id, 'claim', claim(j1.id), { from: 'waiting', to: ['active'], workerId: 'wA' });
        await step('setProgress', j1.id, 'setProgress', async () => assert.ok((await a.setProgress(s, { id: j1.id, token: await lease(j1.id), progress: '{"n":1}' })).ok),
          { from: 'active', to: ['active'], workerId: 'wA', progress: '{"n":1}' });
        await step('complete', j1.id, 'complete', async () => assert.ok((await a.complete(s, { id: j1.id, token: await lease(j1.id), result: null })).ok),
          { from: 'active', to: ['completed'], workerId: 'wA' });

        // a due delayed job may be reported from waiting or delayed; fail with a retry goes to delayed
        await env.elapse(1000);
        await step('claim a due delayed job', j2.id, 'claim', claim(j2.id), { from: PENDING, to: ['active'], workerId: 'wA' });
        await step('fail with retry', j2.id, 'fail', async () => assert.ok((await a.fail(s, { id: j2.id, token: await lease(j2.id), error: '"error-x"', retryInMs: 60_000 })).ok),
          { from: 'active', to: PENDING, workerId: 'wA' });

        // fail for good: as a dead letter, and with no dead letter (an absent deadLetter keeps the old default)
        const j3 = jobWith(env, { maxAttempts: 1 });
        await addVia(a, s, j3);
        await claimVia(env, a, s, j3.id);
        await step('fail to a dead letter', j3.id, 'fail', async () => assert.ok((await a.fail(s, { id: j3.id, token: await lease(j3.id), error: '"error-x"', deadLetter: {} })).ok),
          { from: 'active', to: ['failed'], workerId: 'wA', reason: 'dead-letter' });
        const j4 = jobWith(env, { maxAttempts: 1 });
        await addVia(a, s, j4);
        await claimVia(env, a, s, j4.id);
        await step('fail for good', j4.id, 'fail', async () => assert.ok((await a.fail(s, { id: j4.id, token: await lease(j4.id), error: '"error-x"', deadLetter: false })).ok),
          { from: 'active', to: ['failed'], workerId: 'wA' });

        // redrive, then release back to waiting and to delayed with the release reason
        await step('redrive', j3.id, 'redrive', async () => assert.equal((await a.redrive(s, { ids: [j3.id], limit: 1 })).length, 1), { from: 'failed', to: PENDING });
        await claimVia(env, a, s, j3.id);
        const release = (delayMs: number, reason: 'pause' | 'snooze') => async () =>
          assert.ok((await a.release(s, { id: j3.id, token: await lease(j3.id), refundAttempt: true, handlerStarted: false, delayMs, reason })).ok);
        await step('release to waiting', j3.id, 'release', release(0, 'pause'), { from: 'active', to: ['waiting'], workerId: 'wA', reason: 'pause' });
        await claimVia(env, a, s, j3.id);
        await step('release to delayed', j3.id, 'release', release(60_000, 'snooze'), { from: 'active', to: ['delayed'], workerId: 'wA', reason: 'snooze' });

        // sweep back to waiting, then cancel a waiting job and remove it
        const j5 = jobWith(env, { maxAttempts: 3 });
        await addVia(a, s, j5);
        await claimVia(env, a, s, j5.id);
        await env.elapse(env.leaseMs + 1);
        await step('sweep to waiting', j5.id, 'sweep', () => a.sweep(s, sweepReq()), { from: 'active', to: PENDING, workerId: 'wA' });
        await step('cancel waiting', j5.id, 'cancel', ok(() => a.cancel(s, { id: j5.id })), { from: 'waiting', to: ['cancelled'] });
        const cancelled = (await a.get(s, j5.id))!;
        await step('remove', j5.id, 'remove', async () => assert.ok((await a.remove(s, { id: j5.id })).removed), { from: 'cancelled' }, cancelled);

        // sweep that makes a dead letter
        const j6 = jobWith(env, { maxAttempts: 1 });
        await addVia(a, s, j6);
        await claimVia(env, a, s, j6.id);
        await env.elapse(env.leaseMs + 1);
        await step('sweep to a dead letter', j6.id, 'sweep', () => a.sweep(s, sweepReq({ deadLetter: {} })),
          { from: 'active', to: ['failed'], workerId: 'wA', reason: 'dead-letter' });

        // cancel an active job
        const j7 = jobWith(env);
        await addVia(a, s, j7);
        await claimVia(env, a, s, j7.id);
        await step('cancel active', j7.id, 'cancel', ok(() => a.cancel(s, { id: j7.id })), { from: 'active', to: ['cancelled'] });

        // update, then each duplicate action against the waiting holder; a store has no merged (a core merge is a replace)
        const j8 = jobWith(env);
        const held = await addVia(a, s, j8);
        await r.take(j8.id, 'add', 'add the holder');
        await step('update', j8.id, 'update', ok(() => a.update(s, { id: j8.id, expectedRev: held.rev, patch: { priority: 5 } })), { from: 'waiting', to: ['waiting'] });
        for (const [onDuplicate, action] of [['ignore', 'ignored'], ['replace', 'replaced'], ['reject', 'rejected']] as const) {
          await step(`duplicate ${action}`, j8.id, 'add', async () => assert.equal((await a.add(s, [env.job({ id: j8.id, onDuplicate })]))[0]?.status, 'duplicate'),
            { from: 'waiting', to: ['waiting'], reason: `duplicate:${action}` });
        }

        // a schedule's first job is an add; a fired tick is a fireSchedule
        const now = await a.now();
        const first = fireJob('first', now);
        await step('putSchedule firstJob', first.id, 'add', async () => assert.ok((await a.putSchedule(s, { schedule: scheduleInput('first'), expectedRev: null, firstJob: first })).ok),
          { from: undefined, to: PENDING });
        const put = await a.putSchedule(s, { schedule: scheduleInput('tick', { nextRunAt: now }), expectedRev: null });
        assert.ok(put.ok);
        const tick = fireJob('tick', now);
        await step('fireSchedule', tick.id, 'fireSchedule', async () =>
          assert.equal((await a.fireSchedule(s, { key: 'tick', expectedRev: put.schedule.rev, mode: 'tick', nextRunAt: now + 60_000, job: tick })).outcome, 'fired'),
          { from: undefined, to: PENDING });
      } finally {
        await r.off();
      }
    }, { requires: 'events' });

    t.test('events: repeated progress of one attempt publishes distinct revisions', async (env) => {
      const s = env.scope();
      const b = await env.openWith(B);
      const r = await watch(env, b, s);
      try {
        const a = await env.openWith(A);
        const job = await addVia(a, s, jobWith(env));
        const { token } = await claimVia(env, a, s, job.id);
        assert.ok((await a.setProgress(s, { id: job.id, token, progress: '1' })).ok);
        assert.ok((await a.setProgress(s, { id: job.id, token, progress: '2' })).ok);
        const first = await r.take(job.id, 'setProgress', 'first progress');
        const second = await r.take(job.id, 'setProgress', 'second progress');
        assert.deepEqual([first.progress, second.progress], ['1', '2'], 'each record carries its progress, in order');
        assert.deepEqual([first.attempt, second.attempt], [1, 1], 'both are of the first attempt');
        assert.ok(first.rev < second.rev, `revisions ${first.rev} and ${second.rev} are distinct and increasing`);
        assert.equal(second.rev, (await a.get(s, job.id))!.rev, 'the last record has the stored rev');
      } finally {
        await r.off();
      }
    }, { requires: 'events' });

    t.test('events: setProgress with publish false publishes nothing', async (env) => {
      const s = env.scope();
      const b = await env.openWith(B);
      const r = await watch(env, b, s);
      try {
        const a = await env.openWith(A);
        const job = await addVia(a, s, jobWith(env));
        const { token } = await claimVia(env, a, s, job.id);
        assert.ok((await a.setProgress(s, { id: job.id, token, progress: '"silent"', publish: false })).ok);
        assert.ok((await a.setProgress(s, { id: job.id, token, progress: '"loud"' })).ok);
        const loud = await r.take(job.id, 'setProgress', 'progress with publish');
        assert.equal(loud.progress, '"loud"', 'the published record is the second write');
        assert.deepEqual(about(r, job.id).filter((e) => e.op === 'setProgress'), [], 'the write with publish false published nothing');
      } finally {
        await r.off();
      }
    }, { requires: 'events' });

    t.test('events: pause and resume publish setPaused records', async (env) => {
      const s = env.scope();
      const b = await env.openWith(B);
      const r = await watch(env, b, s);
      try {
        const a = await env.openWith(A);
        const since = await a.now();
        assert.deepEqual(await a.setPaused(s, true), { changed: true });
        assert.deepEqual(await a.setPaused(s, true), { changed: false });
        assert.deepEqual(await a.setPaused(s, false), { changed: true });
        const until = await a.now();
        // queue records carry no job, so they are told apart by reason, not by arrival order
        const both = [await r.take(null, 'setPaused', 'first setPaused'), await r.take(null, 'setPaused', 'second setPaused')];
        assert.deepEqual(both.map((e) => e.reason).sort(), ['paused', 'resumed'], 'one paused and one resumed record');
        const paused = both.find((e) => e.reason === 'paused')!;
        const resumed = both.find((e) => e.reason === 'resumed')!;
        for (const e of [paused, resumed]) {
          assert.equal(e.queue, s.queue);
          assert.equal(e.podId, 'A');
          assert.ok(Number.isInteger(e.at) && e.at >= since && e.at <= until, 'at is store time of the write');
          carriesNoJobData(e, 'setPaused');
        }
        assert.ok(Number.isInteger(paused.rev) && resumed.rev > paused.rev, `the queue record's revision moves on (${paused.rev}, ${resumed.rev})`);
        await quiet(env, r, (e) => e.op === 'setPaused', 'a pause that changed nothing published nothing');
      } finally {
        await r.off();
      }
    }, { requires: 'events' });

    t.test('events: a subscriber hears only its own queue', async (env) => {
      const mine = env.scope();
      const sibling = env.scope(); // another queue of the namespace
      const elsewhere = env.scope(mine.queue, 'other'); // the same queue name in another namespace
      const b = await env.openWith(B);
      const recs = [await watch(env, b, mine), await watch(env, b, sibling), await watch(env, b, elsewhere)];
      try {
        const a = await env.openWith(A);
        const ids: string[] = [];
        for (const [i, s] of [mine, sibling, elsewhere].entries()) {
          ids.push((await addVia(a, s, jobWith(env))).id);
          await recs[i]!.take(ids[i]!, 'add', `queue ${i}`);
        }
        // another queue's jobs have no later write here to prove their records absent, so wait the delivery window
        for (const [i, r] of recs.entries()) {
          await quiet(env, r, () => true, `subscriber ${i} heard no other queue's jobs (${ids.join(', ')})`);
          assert.deepEqual(r.statuses, [STATUS_START]);
        }
      } finally {
        for (const r of recs) await r.off();
      }
    }, { requires: 'events' });
  },
};
