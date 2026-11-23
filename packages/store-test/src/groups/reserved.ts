import assert from 'node:assert/strict';
import { EXT_MAX_BYTES, type JobRecord, type NewJob } from '@sureq/core';
import type { ConformanceGroup } from './types.js';
import { claimed, get, oneJob, rejectsRequest, sweepReq } from './util.js';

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
      const { job, token } = await claimed(env, s, { ...given(), maxAttempts: 5 });
      assert.deepEqual(pick(job), want, 'claim');
      assert.ok((await env.store.fail(s, { id: job.id, token, error: 'e', retryInMs: 0 })).ok);
      assert.deepEqual(pick(await get(env, s, job.id)), want, 'retrying fail');
      const second = oneJob(await env.claim(s));
      assert.ok((await env.store.release(s, { id: job.id, token: second.token, refundAttempt: true, handlerStarted: false })).ok);
      assert.deepEqual(pick(await get(env, s, job.id)), want, 'release');
      oneJob(await env.claim(s));
      await env.elapse(env.leaseMs + 1);
      await env.store.sweep(s, sweepReq());
      assert.deepEqual(pick(await get(env, s, job.id)), want, 'sweep');
      const third = oneJob(await env.claim(s));
      assert.ok((await env.store.fail(s, { id: job.id, token: third.token, error: 'e', deadLetter: { keepMs: 5000 } })).ok);
      assert.deepEqual(pick(await get(env, s, job.id)), want, 'dead letter');
      await env.store.redrive(s, { ids: [job.id], limit: 1 });
      const rec = await get(env, s, job.id);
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
  },
};
