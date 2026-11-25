import assert from 'node:assert/strict';
import type { ChangedSinceRequest, JobChange, Scope } from '@sureq/core';
import { newId, type TestEnv } from '../harness.js';
import type { ConformanceGroup } from './types.js';
import { assertUnique, get, rejectsRequest } from './util.js';

type Page = { changes: JobChange[]; cursor: string; more: boolean };

/** The store's `changedSince`, failing with a clear message when a store declares `changeFeed` without it. */
function feed(env: TestEnv): NonNullable<TestEnv['store']['changedSince']> {
  const changedSince = env.store.changedSince;
  assert.equal(typeof changedSince, 'function', 'a store declaring changeFeed has a changedSince method');
  return changedSince!.bind(env.store);
}

/** One `changedSince` call that must not be expired. */
async function page(env: TestEnv, s: Scope, req: Partial<ChangedSinceRequest> & { cursor: string | null }): Promise<Page> {
  const res = await feed(env)(s, { limit: 1000, lookbackMs: 0, ...req });
  assert.equal(res.expired, false, `cursor ${req.cursor} is not expired`);
  const p = res as Page;
  assert.equal(typeof p.cursor, 'string', 'a page has a cursor');
  assert.ok(p.changes.length <= (req.limit ?? 1000), 'a page holds at most limit changes');
  for (let i = 1; i < p.changes.length; i++) assert.ok(p.changes[i]!.updatedAt >= p.changes[i - 1]!.updatedAt, 'changes come in change order');
  return p;
}

/** The jobs of `changes` in the order of their last change. A store may report every change or only each job's latest. */
const lastOrder = (changes: readonly JobChange[]): string[] => {
  const last = new Map<string, number>();
  changes.forEach((c, i) => last.set(c.jobId, i));
  return [...last.entries()].sort((x, y) => x[1] - y[1]).map(([id]) => id);
};

/** The last change of each job must be the job as stored now. */
async function latestMatchesStore(env: TestEnv, s: Scope, changes: readonly JobChange[]): Promise<void> {
  for (const id of lastOrder(changes)) {
    const c = changes.findLast((x) => x.jobId === id)!;
    const rec = await get(env, s, id);
    assert.deepEqual([c.state, c.rev, c.attempt], [rec.state, rec.rev, rec.attempt], `the last change of ${id} is its stored state, rev and attempt`);
    for (const x of changes.filter((y) => y.jobId === id)) assert.ok(x.rev <= rec.rev, `a change of ${id} has no rev above the stored one`);
  }
}

export const changefeedGroup: ConformanceGroup = {
  name: 'changefeed',
  mode: 'fake',
  register(t) {
    t.test('changefeed: changes come in change order with a resumable cursor', async (env) => {
      feed(env);
      const s = env.scope();
      const start = await page(env, s, { cursor: null });
      assert.deepEqual([start.changes, start.more], [[], false], 'a new queue has no changes');
      // each write at its own store time, so change order is the order of the writes
      const tick = () => env.elapse(10);
      const [a, b, c] = [newId(), newId(), newId()];
      await tick();
      await env.addJobs(s, 1, { id: a });
      await tick();
      await env.addJobs(s, 1, { id: b });
      await tick();
      await env.addJobs(s, 1, { id: c, delayMs: 3_600_000 });
      await tick();
      const held = await env.claim(s);
      assert.equal(held.jobs[0]?.id, a);
      await tick();
      assert.ok((await env.store.complete(s, { id: a, token: held.jobs[0]!.token, result: null })).ok);
      await tick();
      const rb = await get(env, s, b);
      assert.ok((await env.store.update(s, { id: b, expectedRev: rb.rev, patch: { priority: 5 } })).ok);

      const first = await page(env, s, { cursor: start.cursor });
      assert.equal(first.more, false, 'a page that is not full has more false');
      assert.deepEqual(lastOrder(first.changes), [c, a, b], 'jobs come in the order of their last change');
      await latestMatchesStore(env, s, first.changes);

      // the cursor resumes after the changes it covered
      await tick();
      assert.ok((await env.store.cancel(s, { id: c })).ok);
      const second = await page(env, s, { cursor: first.cursor });
      assert.deepEqual(lastOrder(second.changes), [c], 'only the change after the cursor');
      await latestMatchesStore(env, s, second.changes);
      assert.equal(second.changes.at(-1)!.state, 'cancelled');
      const third = await page(env, s, { cursor: second.cursor });
      assert.deepEqual([third.changes, third.more], [[], false], 'nothing changed since the last cursor');
    }, { requires: 'changeFeed' });

    t.test('changefeed: lookback returns changes again and paging ends with more false', async (env) => {
      feed(env);
      const s = env.scope();
      const start = await page(env, s, { cursor: null });
      await env.elapse(10);
      const ids = (await env.addJobs(s, 5)).map((j) => j.id);

      // pages of 2 from the start: 2, 2 and 1, each change once; full pages say more, the last says more false
      const seen: JobChange[] = [];
      let cursor = start.cursor;
      let more = true;
      for (let n = 0; more; n++) {
        assert.ok(n < 20, 'paging ends');
        const p = await page(env, s, { cursor, limit: 2 });
        if (p.more) assert.equal(p.changes.length, 2, 'a page with more is full');
        seen.push(...p.changes);
        ({ cursor, more } = p);
      }
      assertUnique(seen.map((c) => c.jobId), 'pages without lookback');
      assert.deepEqual(new Set(seen.map((c) => c.jobId)), new Set(ids), 'the pages cover every job');
      await latestMatchesStore(env, s, seen);
      const after = await page(env, s, { cursor });
      assert.deepEqual([after.changes, after.more], [[], false], 'the last cursor is at the head');

      // a lookback from the last cursor, and from no cursor, returns the recent changes again
      const back = await page(env, s, { cursor, lookbackMs: 60_000 });
      assert.deepEqual(new Set(back.changes.map((c) => c.jobId)), new Set(ids), 'a lookback from the cursor returns them again');
      await latestMatchesStore(env, s, back.changes);
      const fresh = await page(env, s, { cursor: null, lookbackMs: 60_000 });
      assert.deepEqual(new Set(fresh.changes.map((c) => c.jobId)), new Set(ids), 'a null cursor with lookback returns them');
      await env.elapse(10);
      const none = await page(env, s, { cursor: null });
      assert.deepEqual(none.changes, [], 'a null cursor without lookback starts at store now');
    }, { requires: 'changeFeed' });

    t.test('changefeed: a malformed cursor is refused', async (env) => {
      const changedSince = feed(env);
      const s = env.scope();
      for (const cursor of ['', 'not a cursor \u0000', 42 as unknown as string]) {
        await rejectsRequest(changedSince(s, { cursor, limit: 10, lookbackMs: 0 }), JSON.stringify(cursor));
      }
    }, { requires: 'changeFeed' });
  },
};
