import assert from 'node:assert/strict';
import { newId } from '../harness.js';
import type { ConformanceGroup } from './types.js';
import { claimed, rejectsRequest } from './util.js';

export const listidsGroup: ConformanceGroup = {
  name: 'listids',
  mode: 'fake',
  register(t) {
    t.test('listids: returns the jobs of the given ids in every state', async (env) => {
      const s = env.scope();
      const done = await claimed(env, s);
      assert.ok((await env.store.complete(s, { id: done.job.id, token: done.token, result: null })).ok);
      const failed = await claimed(env, s);
      assert.ok((await env.store.fail(s, { id: failed.job.id, token: failed.token, error: 'e', deadLetter: {} })).ok);
      const active = await claimed(env, s);
      const [cancelled] = await env.addJobs(s, 1);
      assert.ok((await env.store.cancel(s, { id: cancelled!.id })).ok);
      const [waiting] = await env.addJobs(s, 1);
      const [delayed] = await env.addJobs(s, 1, { delayMs: 3_600_000 });
      const wanted = [done.job, failed.job, active.job, cancelled!, waiting!, delayed!];
      const got = await env.store.list(s, { ids: wanted.map((j) => j.id) });
      assert.deepEqual(got.map((j) => j.id).sort(), wanted.map((j) => j.id).sort(), 'every id has its job, once');
      for (const j of got) {
        const stored = await env.store.get(s, j.id);
        assert.deepEqual([j.state, j.rev, j.seq], [stored!.state, stored!.rev, stored!.seq], `${j.id} is the stored record`);
      }
      const states = Object.fromEntries(got.map((j) => [j.id, j.state]));
      assert.deepEqual(
        wanted.map((j) => states[j.id]),
        ['completed', 'failed', 'active', 'cancelled', 'waiting', 'delayed'],
        'each job is in its own state',
      );
    }, { requires: 'listIds' });

    t.test('listids: unknown ids are left out', async (env) => {
      const s = env.scope();
      const [a] = await env.addJobs(s, 1);
      assert.deepEqual(await env.store.list(s, { ids: [newId()] }), [], 'an unknown id alone gives nothing');
      const got = await env.store.list(s, { ids: [newId(), a!.id, newId()] });
      assert.deepEqual(got.map((j) => j.id), [a!.id], 'only the job that exists');
      const other = env.scope();
      assert.deepEqual(await env.store.list(other, { ids: [a!.id] }), [], 'another queue does not see it');
    }, { requires: 'listIds' });

    t.test('listids: 1000 ids in one call', async (env) => {
      const s = env.scope();
      const jobs = await env.addJobs(s, 1000);
      const got = await env.store.list(s, { ids: jobs.map((j) => j.id) });
      assert.equal(got.length, 1000, 'all 1000 come back');
      assert.deepEqual(got.map((j) => j.id).sort(), jobs.map((j) => j.id).sort(), 'the 1000 jobs, once each');
      const some = jobs.slice(0, 999).map((j) => j.id);
      const withUnknown = await env.store.list(s, { ids: [...some, newId()] });
      assert.deepEqual(withUnknown.map((j) => j.id).sort(), some.sort(), 'at the limit, an unknown id is still left out');
    }, { requires: 'listIds' });

    t.test('listids: 1001 ids or a repeated id is refused', async (env) => {
      const s = env.scope();
      const [a] = await env.addJobs(s, 1);
      await rejectsRequest(env.store.list(s, { ids: Array.from({ length: 1001 }, () => newId()) }), '1001 ids');
      await rejectsRequest(env.store.list(s, { ids: [a!.id, a!.id] }), 'a repeated id');
      await rejectsRequest(env.store.list(s, { ids: [] }), 'no ids');
    }, { requires: 'listIds' });
  },
};
