import assert from 'node:assert/strict';
import { EXT_MAX_BYTES, type JobRecord, type NewJob, type ReleaseRequest } from '@sureq/core';
import type { ConformanceGroup } from './types.js';
import { claimed, get, oneJob, rejectsRequest, sweepReq } from './util.js';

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
      assert.equal((await env.store.getAttempts(s, { id: job.id })).attempts[0]!.pausedMs, null);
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
  },
};
