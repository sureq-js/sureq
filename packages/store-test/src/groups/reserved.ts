import assert from 'node:assert/strict';
import { EXT_MAX_BYTES, type ClaimRequest, type CompleteRequest, type FailRequest, type FireScheduleBatchRequest, type FireScheduleRequest, type JobRecord, type NewJob, type NewSchedule, type ReleaseRequest } from '@sureq/core';
import type { ConformanceGroup } from './types.js';
import { claimed, fireJob, get, oneJob, rejectsRequest, scheduleInput, sweepReq } from './util.js';

const REASONS = ['shutdown', 'pause', 'gate', 'rate-limit', 'snooze', 'data-version'] as const;

const RESERVED = ['tags', 'context', 'codec', 'meta', 'ext', 'missedTicks'] as const;

const given = (): Partial<NewJob> => ({
  tags: ['a', 'b'],
  context: new Uint8Array([0, 1, 255]),
  codec: ['json', 'gzip'],
  meta: new Uint8Array([0, 1, 255]),
  ext: { a: 1, b: [true, null, 's'] },
  missedTicks: 3,
});

const pick = (rec: JobRecord): unknown => RESERVED.map((k) => rec[k]);

export const reservedGroup: ConformanceGroup = {
  name: 'reserved',
  mode: 'fake',
  register(t) {
    t.test('reserved: tags, context, codec, meta, ext and missedTicks round-trip unchanged', async (env) => {
      const s = env.scope();
      const [added] = await env.addJobs(s, 1, given());
      const rec = await get(env, s, added!.id);
      const want = given();
      assert.deepEqual(pick(rec), RESERVED.map((k) => want[k]));
      assert.equal(rec.snoozeCount, 0);
    });

    t.test('reserved: fields default to null when not given', async (env) => {
      const s = env.scope();
      const [added] = await env.addJobs(s, 1);
      const rec = await get(env, s, added!.id);
      assert.deepEqual(pick(rec), [null, null, null, null, null, null]);
      assert.equal(rec.snoozeCount, 0);
    });

    t.test('reserved: fields survive claim, retrying fail, release, sweep and redrive', async (env) => {
      const s = env.scope();
      const g = given();
      const want = RESERVED.map((k) => g[k]);
      const still = async (): Promise<JobRecord> => {
        const rec = await get(env, s, job.id);
        assert.equal(rec.snoozeCount, 0);
        return rec;
      };
      const { job, token } = await claimed(env, s, { ...given(), maxAttempts: 5 });
      assert.deepEqual(pick(job), want, 'claim');
      assert.equal(job.snoozeCount, 0);
      assert.ok((await env.store.fail(s, { id: job.id, token, error: 'e', retryInMs: 0 })).ok);
      assert.deepEqual(pick(await still()), want, 'retrying fail');
      const second = oneJob(await env.claim(s));
      assert.ok((await env.store.release(s, { id: job.id, token: second.token, refundAttempt: true, handlerStarted: false })).ok);
      assert.deepEqual(pick(await still()), want, 'release');
      oneJob(await env.claim(s));
      await env.elapse(env.leaseMs + 1);
      await env.store.sweep(s, sweepReq());
      assert.deepEqual(pick(await still()), want, 'sweep');
      const third = oneJob(await env.claim(s));
      assert.ok((await env.store.fail(s, { id: job.id, token: third.token, error: 'e', deadLetter: { keepMs: 5000 } })).ok);
      assert.deepEqual(pick(await still()), want, 'dead letter');
      await env.store.redrive(s, { ids: [job.id], limit: 1 });
      const rec = await still();
      assert.equal(rec.state, 'waiting');
      assert.deepEqual(pick(rec), want, 'redrive');
    });

    t.test('reserved: a replace writes only the reserved fields the caller set', async (env) => {
      const s = env.scope();
      const [first] = await env.addJobs(s, 1, { ...given(), delayMs: 60_000 });
      await env.store.add(s, [env.job({ id: first!.id, onDuplicate: 'replace', tags: ['z'] })]);
      const rec = await get(env, s, first!.id);
      const want = given();
      assert.deepEqual(pick(rec), [['z'], want.context, want.codec, want.meta, want.ext, want.missedTicks]);
    });

    t.test('reserved: ext up to 16 KiB is kept, one byte more is a StoreRequestError', async (env) => {
      const s = env.scope();
      assert.equal(EXT_MAX_BYTES, 16_384);
      // {"k":"..."} is 8 bytes of JSON around the string
      const ext = (bytes: number): Record<string, string> => ({ k: 'é'.repeat(Math.floor((bytes - 8) / 2)) + 'x'.repeat((bytes - 8) % 2) });
      const fit = ext(EXT_MAX_BYTES);
      assert.equal(new TextEncoder().encode(JSON.stringify(fit)).length, EXT_MAX_BYTES);
      const [ok] = await env.addJobs(s, 1, { ext: fit });
      assert.deepEqual((await get(env, s, ok!.id)).ext, fit);
      const over = ext(EXT_MAX_BYTES + 1);
      assert.equal(new TextEncoder().encode(JSON.stringify(over)).length, EXT_MAX_BYTES + 1);
      await rejectsRequest(env.store.add(s, [env.job({ ext: over })]));
    });

    t.test('reserved: the store keeps its own copy of reserved values', async (env) => {
      const s = env.scope();
      const input = given() as { tags: string[]; context: Uint8Array; ext: { a: number; b: unknown[] } } & Partial<NewJob>;
      const [added] = await env.addJobs(s, 1, { ...input, delayMs: 60_000 });
      input.tags.push('mutated');
      input.context[0] = 9;
      input.ext.a = 99;
      input.ext.b.push('mutated');
      const back = (await get(env, s, added!.id)) as unknown as { tags: string[]; context: Uint8Array; ext: { a: number; b: unknown[] } };
      const want = given();
      assert.deepEqual(pick(await get(env, s, added!.id)), RESERVED.map((k) => want[k]));
      back.tags.push('mutated');
      back.context[0] = 9;
      back.ext.a = 99;
      back.ext.b.push('mutated');
      assert.deepEqual(pick(await get(env, s, added!.id)), RESERVED.map((k) => want[k]));
    });

    t.test('reserved: malformed reserved values are a StoreRequestError', async (env) => {
      const s = env.scope();
      const bad = [
        { tags: ['a', 1] }, { tags: 'a' }, { ext: { f: () => 1 } }, { ext: { n: Number.NaN } }, { ext: [1] },
        { missedTicks: -1 }, { missedTicks: 1.5 },
      ] as unknown as Partial<NewJob>[];
      for (const over of bad) await rejectsRequest(env.store.add(s, [env.job(over)]), JSON.stringify(Object.keys(over)));
    });

    t.test('reserved: text with U+0000 or an unpaired surrogate is a StoreRequestError; a surrogate pair is kept', async (env) => {
      const s = env.scope();
      const bad = [
        { id: 'a\u0000b' }, { id: 'a\uD800' }, { id: '\uDC00a' }, { name: 'n\u0000' }, { idempotencyKey: 'k\u0000' },
        { singletonKey: 'k\uD800' }, { tags: ['t\u0000'] }, { codec: ['c\uDC00'] }, { ext: { k: 'v\u0000' } }, { ext: { 'k\u0000': 1 } },
        { ext: { k: ['\uD800'] } },
      ] as unknown as Partial<NewJob>[];
      for (const over of bad) await rejectsRequest(env.store.add(s, [env.job(over)]), JSON.stringify(over));
      const counts = await env.store.counts(s);
      assert.equal(counts.waiting + counts.delayed, 0);
      const emoji = 'job-\u{1F600}';
      const [added] = await env.store.add(s, [env.job({ id: emoji, tags: [emoji], ext: { [emoji]: emoji } })]);
      assert.equal(added!.status, 'added');
      const back = await get(env, s, emoji);
      assert.equal(back.id, emoji);
      assert.deepEqual(back.tags, [emoji]);
      assert.deepEqual(back.ext, { [emoji]: emoji });
    });

    t.test('reserved: release accepts each reserved reason and records it in the attempt history', async (env) => {
      const s = env.scope();
      for (const reason of REASONS) {
        const { job, token } = await claimed(env, s, { maxAttempts: 9 });
        assert.ok((await env.store.release(s, { id: job.id, token, refundAttempt: true, handlerStarted: false, reason })).ok, reason);
        const { attempts } = await env.store.getAttempts(s, { id: job.id });
        assert.equal(attempts.at(-1)!.outcome, 'released');
        assert.equal(attempts.at(-1)!.reason, reason);
        await env.store.cancel(s, { id: job.id });
      }
    });

    t.test('reserved: only a snooze release increments snoozeCount', async (env) => {
      const s = env.scope();
      const { job, token } = await claimed(env, s, { maxAttempts: 9 });
      const release = async (tok: number, reason: (typeof REASONS)[number]): Promise<void> => {
        assert.ok((await env.store.release(s, { id: job.id, token: tok, refundAttempt: true, handlerStarted: false, reason })).ok);
      };
      await release(token, 'snooze');
      assert.equal((await get(env, s, job.id)).snoozeCount, 1);
      await release(oneJob(await env.claim(s)).token, 'snooze');
      assert.equal((await get(env, s, job.id)).snoozeCount, 2);
      await release(oneJob(await env.claim(s)).token, 'gate');
      assert.equal((await get(env, s, job.id)).snoozeCount, 2);
    });

    t.test('reserved: an unknown release reason is a StoreRequestError and changes nothing', async (env) => {
      const s = env.scope();
      const { job, token } = await claimed(env, s);
      const before = await get(env, s, job.id);
      const req = { id: job.id, token, refundAttempt: true, handlerStarted: false, reason: 'nope' } as unknown as ReleaseRequest;
      await rejectsRequest(env.store.release(s, req));
      const after = await get(env, s, job.id);
      assert.equal(after.rev, before.rev);
      assert.equal(after.state, 'active');
    });

    t.test('reserved: update can set dataVersion on a waiting job', async (env) => {
      const s = env.scope();
      const [added] = await env.addJobs(s, 1, { delayMs: 60_000 });
      const res = await env.store.update(s, { id: added!.id, expectedRev: added!.rev, patch: { dataVersion: 3 } });
      assert.ok(res.ok);
      assert.equal((await get(env, s, added!.id)).dataVersion, 3);
      const next = await get(env, s, added!.id);
      assert.ok((await env.store.update(s, { id: added!.id, expectedRev: next.rev, patch: { dataVersion: null } })).ok);
      assert.equal((await get(env, s, added!.id)).dataVersion, null);
    });

    t.test('reserved: pausedMs on a closer is saved on the attempt record; a negative value is a StoreRequestError', async (env) => {
      const s = env.scope();
      const { job, token } = await claimed(env, s);
      assert.equal((await env.store.getAttempts(s, { id: job.id })).attempts[0]!.pausedMs ?? null, null, 'unset pausedMs is null or absent');
      await rejectsRequest(env.store.complete(s, { id: job.id, token, result: null, history: { pausedMs: -1 } }));
      await rejectsRequest(env.store.complete(s, { id: job.id, token, result: null, history: { pausedMs: 1.5 } }));
      assert.ok((await env.store.complete(s, { id: job.id, token, result: null, history: { pausedMs: 250 } })).ok);
      const [row] = (await env.store.getAttempts(s, { id: job.id })).attempts;
      assert.equal(row!.pausedMs, 250);
      const pausedOf = async (id: string): Promise<number | null | undefined> => (await env.store.getAttempts(s, { id })).attempts.at(-1)!.pausedMs;
      const failing = await claimed(env, s);
      assert.ok((await env.store.fail(s, { id: failing.job.id, token: failing.token, error: 'e', history: { pausedMs: 7 } })).ok);
      assert.equal(await pausedOf(failing.job.id), 7);
      const releasing = await claimed(env, s);
      assert.ok((await env.store.release(s, { id: releasing.job.id, token: releasing.token, refundAttempt: true, handlerStarted: false, history: { pausedMs: 11 } })).ok);
      assert.equal(await pausedOf(releasing.job.id), 11);
      await env.store.cancel(s, { id: releasing.job.id });
      const cancelling = await claimed(env, s);
      assert.ok((await env.store.cancel(s, { id: cancelling.job.id, history: { pausedMs: 13 } })).ok);
      assert.equal(await pausedOf(cancelling.job.id), 13);
      const sweeping = await claimed(env, s);
      await env.elapse(env.leaseMs + 1);
      await env.store.sweep(s, sweepReq({ history: { pausedMs: 17 } }));
      assert.equal(await pausedOf(sweeping.job.id), 17);
      await rejectsRequest(env.store.cancel(s, { id: sweeping.job.id, history: { pausedMs: -1 } }));
      await rejectsRequest(env.store.sweep(s, sweepReq({ history: { pausedMs: -1 } })));
    });

    t.test('reserved: an unknown NewJob field is a StoreRequestError and adds nothing', async (env) => {
      const s = env.scope();
      const stray = { ...env.job(), surprise: 1 } as unknown as NewJob;
      await rejectsRequest(env.store.add(s, [stray]));
      await rejectsRequest(env.store.add(s, [env.job(), stray]));
      assert.equal((await env.store.stats(s, {})).counts.waiting, 0);
    });

    t.test('reserved: an unknown request field on claim, complete and fail is a StoreRequestError', async (env) => {
      const s = env.scope();
      const claim = { workerId: 'w', limit: 1, leaseMs: env.leaseMs, surprise: 1 } as unknown as ClaimRequest;
      await rejectsRequest(env.store.claim(s, claim));
      const { job, token } = await claimed(env, s);
      await rejectsRequest(env.store.complete(s, { id: job.id, token, result: null, surprise: 1 } as unknown as CompleteRequest));
      await rejectsRequest(env.store.fail(s, { id: job.id, token, error: 'e', surprise: 1 } as unknown as FailRequest));
      const after = await get(env, s, job.id);
      assert.equal(after.state, 'active');
      assert.ok((await env.store.complete(s, { id: job.id, token, result: null })).ok);
    });

    const SCHED = ['missed', 'toleranceMs', 'catchUp', 'startAt', 'endAt', 'limit', 'endedReason', 'ext'] as const;

    t.test('reserved: schedule fields and ext round-trip through putSchedule and getSchedule', async (env) => {
      const s = env.scope();
      const given: Pick<NewSchedule, (typeof SCHED)[number]> = {
        missed: 'catchUp', toleranceMs: 5000, catchUp: { max: 3, windowMs: 60_000 }, startAt: 1000, endAt: 9_000_000, limit: 7, endedReason: null,
        ext: { a: 1, b: [true, null, 's'] },
      };
      const res = await env.store.putSchedule(s, { schedule: scheduleInput('k', { ...given }), expectedRev: null });
      assert.ok(res.ok);
      const want = SCHED.map((k) => given[k]);
      assert.deepEqual(SCHED.map((k) => res.schedule[k]), want);
      const got = await env.store.getSchedule(s, { key: 'k' });
      assert.deepEqual(SCHED.map((k) => got![k]), want);
      const listed = (await env.store.listSchedules(s, { limit: 10 })).schedules[0]!;
      assert.deepEqual(SCHED.map((k) => listed[k]), want);
      await env.store.putSchedule(s, { schedule: scheduleInput('plain'), expectedRev: null });
      const plain = await env.store.getSchedule(s, { key: 'plain' });
      assert.deepEqual(SCHED.map((k) => plain![k]), SCHED.map(() => null));
      await rejectsRequest(env.store.putSchedule(s, { schedule: scheduleInput('x', { missed: 'nope' as never }), expectedRev: null }));
      await rejectsRequest(env.store.putSchedule(s, { schedule: scheduleInput('x', { toleranceMs: -1 }), expectedRev: null }));
      await rejectsRequest(env.store.putSchedule(s, { schedule: scheduleInput('x', { catchUp: { max: -1 } }), expectedRev: null }));
      await rejectsRequest(env.store.putSchedule(s, { schedule: scheduleInput('x', { endedReason: 'other' as never }), expectedRev: null }));
      await rejectsRequest(env.store.putSchedule(s, { schedule: scheduleInput('x', { ext: [] as never }), expectedRev: null }));
    });

    t.test('reserved: putSchedule with firstJob inserts record and job together; with expectedRev set it is a StoreRequestError', async (env) => {
      const s = env.scope();
      const first = fireJob('k', 60_000);
      const res = await env.store.putSchedule(s, { schedule: scheduleInput('k'), expectedRev: null, firstJob: first });
      assert.ok(res.ok);
      const job = await get(env, s, first.id);
      assert.deepEqual([job.state, job.scheduleKey, job.scheduledFor], ['waiting', 'k', 60_000]);
      const again = await env.store.putSchedule(s, { schedule: scheduleInput('k'), expectedRev: null, firstJob: fireJob('k', 120_000) });
      assert.deepEqual(again, { ok: false, reason: 'exists' });
      assert.equal(await env.store.get(s, 'sched:k:120000'), null);
      await rejectsRequest(env.store.putSchedule(s, { schedule: scheduleInput('k'), expectedRev: res.schedule.rev, firstJob: fireJob('k', 180_000) }));
    });

    const fireReq = (rec: { key: string; rev: number }, over: Record<string, unknown>): FireScheduleRequest & FireScheduleBatchRequest =>
      ({ key: rec.key, expectedRev: rec.rev, mode: 'tick', nextRunAt: 120_000, ...over }) as FireScheduleRequest & FireScheduleBatchRequest;

    t.test('reserved: fireSchedule with jobs inserts all of them and returns their ids', async (env) => {
      const s = env.scope();
      const put = await env.store.putSchedule(s, { schedule: scheduleInput('k', { overlap: 'allow' }), expectedRev: null });
      assert.ok(put.ok);
      await env.elapse(60_000);
      const jobs = [fireJob('k', 60_000), { ...fireJob('k', 60_000), id: 'extra' }];
      const res = await env.store.fireSchedule(s, fireReq(put.schedule, { jobs }));
      assert.equal(res.outcome, 'fired');
      if (res.outcome !== 'fired') return;
      assert.deepEqual(res.jobIds, ['sched:k:60000', 'extra']);
      assert.equal(res.jobId, res.jobIds[0]);
      assert.equal(res.schedule.lastJobId, 'sched:k:60000');
      assert.equal((await get(env, s, 'extra')).state, 'waiting');
      const single = await env.store.getSchedule(s, { key: 'k' });
      const one = await env.store.fireSchedule(s, fireReq(single!, { job: fireJob('k', 120_000), nextRunAt: 180_000 }));
      assert.ok(one.outcome === 'fired' && one.jobIds?.length === 1 && one.jobIds[0] === one.jobId);
    }, { fakeClock: true });

    t.test('reserved: fireSchedule with an empty jobs list advances the schedule without a job', async (env) => {
      const s = env.scope();
      const put = await env.store.putSchedule(s, { schedule: scheduleInput('k'), expectedRev: null });
      assert.ok(put.ok);
      await env.elapse(60_000);
      const res = await env.store.fireSchedule(s, fireReq(put.schedule, { jobs: [] }));
      assert.equal(res.outcome, 'advanced');
      if (res.outcome !== 'advanced') return;
      assert.deepEqual([res.schedule.nextRunAt, res.schedule.rev, res.schedule.runCount, res.schedule.lastJobId], [120_000, put.schedule.rev + 1, 0, null]);
      assert.deepEqual(await env.store.getSchedule(s, { key: 'k' }), res.schedule);
      assert.equal((await env.store.counts(s)).waiting, 0);
    }, { fakeClock: true });

    t.test('reserved: fireSchedule with nextRunAt null ends the schedule and records endedReason', async (env) => {
      const s = env.scope();
      const put = await env.store.putSchedule(s, { schedule: scheduleInput('k'), expectedRev: null });
      assert.ok(put.ok);
      await env.elapse(60_000);
      await rejectsRequest(env.store.fireSchedule(s, fireReq(put.schedule, { jobs: [fireJob('k', 60_000)], nextRunAt: null })));
      await rejectsRequest(env.store.fireSchedule(s, fireReq(put.schedule, { job: fireJob('k', 60_000), nextRunAt: null, endedReason: 'limit' })));
      await rejectsRequest(env.store.fireSchedule(s, fireReq(put.schedule, { jobs: [fireJob('k', 60_000)], endedReason: 'limit' })));
      const res = await env.store.fireSchedule(s, fireReq(put.schedule, { jobs: [fireJob('k', 60_000)], nextRunAt: null, endedReason: 'limit' }));
      assert.equal(res.outcome, 'fired');
      if (res.outcome !== 'fired') return;
      assert.equal(res.schedule.endedReason, 'limit');
      assert.equal((await env.store.getSchedule(s, { key: 'k' }))!.endedReason, 'limit');
      await env.elapse(10 * 60_000);
      assert.deepEqual((await env.store.listDueSchedules(s, { limit: 10 })).due, []);
      assert.deepEqual(await env.store.fireSchedule(s, fireReq(res.schedule, { jobs: [fireJob('k', 60_000)], nextRunAt: 180_000 })), { outcome: 'gone' });
    }, { fakeClock: true });

    t.test('reserved: fireSchedule with both job and jobs is a StoreRequestError', async (env) => {
      const s = env.scope();
      const put = await env.store.putSchedule(s, { schedule: scheduleInput('k'), expectedRev: null });
      assert.ok(put.ok);
      await env.elapse(60_000);
      const job = fireJob('k', 60_000);
      await rejectsRequest(env.store.fireSchedule(s, fireReq(put.schedule, { job, jobs: [job] })));
      await rejectsRequest(env.store.fireSchedule(s, fireReq(put.schedule, {})));
      await rejectsRequest(env.store.fireSchedule(s, fireReq(put.schedule, { jobs: [job], bypassOverlap: 'yes' })));
      await rejectsRequest(env.store.fireSchedule(s, fireReq(put.schedule, { job, bypassOverlap: true })));
    }, { fakeClock: true });

    t.test('reserved: bypassOverlap fires while the previous job is still active', async (env) => {
      const s = env.scope();
      const put = await env.store.putSchedule(s, { schedule: scheduleInput('k', { overlap: 'skip' }), expectedRev: null });
      assert.ok(put.ok);
      await env.elapse(60_000);
      const first = await env.store.fireSchedule(s, fireReq(put.schedule, { job: fireJob('k', 60_000) }));
      assert.ok(first.outcome === 'fired');
      await env.elapse(60_000);
      const skipped = await env.store.fireSchedule(s, fireReq(first.schedule, { job: fireJob('k', 120_000), nextRunAt: 180_000 }));
      assert.equal(skipped.outcome, 'skipped');
      if (skipped.outcome !== 'skipped') return;
      const forced = await env.store.fireSchedule(s, fireReq(skipped.schedule, { jobs: [fireJob('k', 180_000)], nextRunAt: 240_000, bypassOverlap: true }));
      assert.equal(forced.outcome, 'fired');
    }, { fakeClock: true });

    t.test('reserved: an ending fire ends the schedule even when it is skipped or queued; queued ticks still fire', async (env) => {
      const s = env.scope();
      const dueKeys = async (): Promise<string[]> => (await env.store.listDueSchedules(s, { limit: 10 })).due.map((d) => d.key);
      for (const overlap of ['skip', 'queue'] as const) {
        const key = `k-${overlap}`;
        const put = await env.store.putSchedule(s, { schedule: scheduleInput(key, { overlap }), expectedRev: null });
        assert.ok(put.ok);
        await env.elapse(60_000);
        const first = await env.store.fireSchedule(s, fireReq(put.schedule, { jobs: [fireJob(key, 60_000)], nextRunAt: 120_000 }));
        assert.equal(first.outcome, 'fired');
        if (first.outcome !== 'fired') return;
        await env.elapse(60_000);
        const res = await env.store.fireSchedule(s, fireReq(first.schedule, { jobs: [fireJob(key, 120_000)], nextRunAt: null, endedReason: 'limit' }));
        assert.equal(res.outcome, overlap === 'skip' ? 'skipped' : 'queued');
        if (res.outcome !== 'skipped' && res.outcome !== 'queued') return;
        assert.equal(res.schedule.endedReason, 'limit', overlap);
        assert.equal((await env.store.getSchedule(s, { key }))!.endedReason, 'limit', overlap);
        assert.deepEqual(res.schedule.queuedTicks, overlap === 'skip' ? [] : [120_000], overlap);
        // an ended schedule never fires a tick again
        assert.deepEqual(await env.store.fireSchedule(s, fireReq(res.schedule, { jobs: [fireJob(key, 120_000)], nextRunAt: 180_000 })), { outcome: 'gone' });
        if (overlap === 'skip') {
          assert.deepEqual(await dueKeys(), []);
          continue;
        }
        // the queued tick is still due, and fires once the previous job has finished
        assert.deepEqual(await dueKeys(), [key]);
        assert.deepEqual(await env.store.fireSchedule(s, fireReq(res.schedule, { mode: 'backlog', jobs: [fireJob(key, 120_000)], nextRunAt: undefined })), { outcome: 'busy' });
        await env.store.cancel(s, { id: first.jobId });
        const last = await env.store.fireSchedule(s, fireReq(res.schedule, { mode: 'backlog', jobs: [fireJob(key, 120_000)], nextRunAt: undefined }));
        assert.equal(last.outcome, 'fired');
        if (last.outcome !== 'fired') return;
        assert.deepEqual(last.schedule.queuedTicks, []);
        assert.equal(last.schedule.endedReason, 'limit');
        assert.deepEqual(await dueKeys(), []);
        assert.deepEqual(await env.store.fireSchedule(s, fireReq(last.schedule, { mode: 'backlog', jobs: [fireJob(key, 120_000)], nextRunAt: undefined })), { outcome: 'gone' });
      }
      assert.equal((await env.store.listDueSchedules(s, { limit: 10 })).nextDueAt, null);
    }, { fakeClock: true });

    t.test('reserved: a fire request with jobs set to undefined is treated as the single form', async (env) => {
      const s = env.scope();
      const put = await env.store.putSchedule(s, { schedule: scheduleInput('k'), expectedRev: null });
      assert.ok(put.ok);
      await env.elapse(60_000);
      const res = await env.store.fireSchedule(s, fireReq(put.schedule, { job: fireJob('k', 60_000), jobs: undefined, nextRunAt: 120_000 }));
      assert.equal(res.outcome, 'fired');
    }, { fakeClock: true });
  },
};
