import assert from 'node:assert/strict';
import type { AddOutcome, JobRecord, NewJob, Scope, SqlExecutor, StoreEvent } from '@sureq/core';
import type { TestEnv } from '../harness.js';
import type { ExternalTransactions, TestTransaction } from '../types.js';
import type { ConformanceGroup } from './types.js';
import { eventually, rejectsRequest, ZERO_COUNTS } from './util.js';

const TX = { requires: 'externalTransaction' } as const;

/** A statement that begins, ends or configures a transaction; only the savepoint statements may reach the caller's handle. */
const CONTROL = /^\s*(BEGIN|START|COMMIT|END|ROLLBACK(?!\s+TO\s+SAVEPOINT)|ABORT|PREPARE|SET)\b/i;

/** A handle that records every statement text the store sends before passing it on. */
interface Recorder {
  readonly handle: SqlExecutor;
  readonly texts: string[];
}

function record(h: SqlExecutor): Recorder {
  const texts: string[] = [];
  return {
    texts,
    handle: {
      query(t, v) {
        texts.push(t);
        return h.query(t, v);
      },
    },
  };
}

/** No recorded statement begins, commits, rolls back or configures the caller's transaction. */
function assertNoControl(...recorders: Recorder[]): void {
  const sent = recorders.flatMap((r) => r.texts).filter((t) => CONTROL.test(t));
  assert.deepEqual(sent, [], 'the store sends no transaction control or SET statement on the caller handle');
}

/**
 * The harness's transactions for one test: every transaction it opens is rolled back, and every autocommit handle
 * closed, by `close` unless the test already ended it.
 */
interface Txs {
  begin(opts?: { isolation?: 'read committed' | 'serializable' }): Promise<TestTransaction>;
  autocommit(): Promise<{ handle: SqlExecutor; close(): Promise<void> }>;
  foreign(): Promise<TestTransaction>;
  close(): Promise<void>;
}

function factory(env: TestEnv): ExternalTransactions {
  assert.ok(env.externalTransactions, 'the store declares externalTransaction, so ConformanceOptions.externalTransactions must be provided');
  return env.externalTransactions;
}

function txs(env: TestEnv): Txs {
  const f = factory(env);
  const open: (() => Promise<void>)[] = [];
  const track = (tx: TestTransaction): TestTransaction => {
    let ended = false;
    const end = (fn: () => Promise<void>) => async (): Promise<void> => {
      if (ended) return;
      ended = true;
      await fn();
    };
    const out = { handle: tx.handle, commit: end(() => tx.commit()), rollback: end(() => tx.rollback()) };
    open.push(out.rollback);
    return out;
  };
  return {
    begin: async (opts) => track(await f.begin(opts)),
    foreign: async () => track(await f.foreign()),
    async autocommit() {
      const a = await f.autocommit();
      let closed = false;
      const close = async (): Promise<void> => {
        if (closed) return;
        closed = true;
        await a.close();
      };
      open.push(close);
      return { handle: a.handle, close };
    },
    async close() {
      const errors: unknown[] = [];
      for (const end of open.splice(0)) await end().catch((err: unknown) => void errors.push(err));
      if (errors.length > 0) throw errors[0];
    },
  };
}

/** Run `body` with this test's transactions; whatever it leaves open is rolled back afterwards. */
async function withTxs(env: TestEnv, body: (t: Txs) => Promise<void>): Promise<void> {
  const t = txs(env);
  let failed = false;
  try {
    await body(t);
  } catch (err) {
    failed = true;
    throw err;
  } finally {
    // a failed test still releases its connections, but its own error is the one reported
    await t.close().catch((err: unknown) => {
      if (!failed) throw err;
    });
  }
}

/** Add `jobs` on `handle`. */
const addOn = (env: TestEnv, s: Scope, jobs: NewJob[], handle: SqlExecutor, atomic?: boolean): Promise<AddOutcome[]> =>
  env.store.add(s, jobs, { transaction: handle, ...(atomic !== undefined && { atomic }) });

/** Add one job on `handle`; it must be added. */
async function addedOn(env: TestEnv, s: Scope, job: NewJob, handle: SqlExecutor): Promise<JobRecord> {
  const [out] = await addOn(env, s, [job], handle);
  assert.equal(out?.status, 'added', `job ${job.id} is added on the transaction`);
  return (out as { job: JobRecord }).job;
}

/** A promise with its settled state readable at any time; a rejection is kept, never unhandled. */
function watchSettle<T>(p: Promise<T>): { readonly settled: boolean; readonly result: Promise<T> } {
  const state = { settled: false };
  const result = p.finally(() => void (state.settled = true));
  result.catch(() => {});
  return {
    get settled() {
      return state.settled;
    },
    result,
  };
}

const isInvalidTx = (reason: 'foreign-transaction' | 'no-transaction') => (e: unknown): boolean => {
  const err = e as { code?: unknown; reason?: unknown; outcomeUnknown?: unknown } | null;
  return err?.code === 'INVALID_TRANSACTION' && err.reason === reason && err.outcomeUnknown !== true;
};

export const txenqueueGroup: ConformanceGroup = {
  name: 'txenqueue',
  mode: 'real',
  register(t) {
    t.test('txenqueue: job invisible claim before commit and claimable after', async (env) => {
      const s = env.scope();
      await withTxs(env, async ({ begin }) => {
        const tx = await begin();
        const r = record(tx.handle);
        const job = env.job();
        await addedOn(env, s, job, r.handle);
        assert.equal(await env.store.get(s, job.id), null, 'get does not see the job before commit');
        assert.equal((await env.claim(s)).jobs.length, 0, 'claim does not take the job before commit');
        assert.deepEqual({ ...(await env.store.counts(s)) }, ZERO_COUNTS, 'counts do not include the job before commit');
        await tx.commit();
        assert.equal((await env.claim(s)).jobs[0]?.id, job.id, 'the job is claimable after commit');
        assertNoControl(r);
      });
    }, TX);

    t.test('txenqueue: rollback leaves no job and frees id', async (env) => {
      const s = env.scope();
      await withTxs(env, async ({ begin }) => {
        const tx = await begin();
        const r = record(tx.handle);
        const job = env.job();
        await addedOn(env, s, job, r.handle);
        await tx.rollback();
        assert.equal(await env.store.get(s, job.id), null, 'no job after rollback');
        const [again] = await env.store.add(s, [env.job({ id: job.id })]);
        assert.equal(again?.status, 'added', 'a plain add of the same id is added');
        assertNoControl(r);
      });
    }, TX);

    t.test('txenqueue: commit and rollback never issued by SureQ', async (env) => {
      const s = env.scope();
      await withTxs(env, async ({ begin }) => {
        const tx = await begin();
        const r = record(tx.handle);
        const first = env.job();
        await addedOn(env, s, first, r.handle);
        const [dup] = await addOn(env, s, [env.job({ id: first.id, onDuplicate: 'ignore' })], r.handle);
        assert.equal(dup?.status, 'duplicate', 'a second add of the id is a duplicate');
        const other = env.job();
        const atomic = await addOn(env, s, [other, env.job({ id: first.id, onDuplicate: 'reject' })], r.handle, true);
        assert.deepEqual(atomic.map((o) => o.status), ['not-applied', 'duplicate'], 'the atomic batch is refused');
        assertNoControl(r);
        await tx.commit();
        assert.ok(await env.store.get(s, first.id), 'the transaction commits with its first add');
        assert.equal(await env.store.get(s, other.id), null, 'the refused atomic batch is not committed');
        assertNoControl(r);
      });
    }, TX);

    t.test('txenqueue: duplicate reject throws DuplicateJobError and transaction stays usable', async (env) => {
      const s = env.scope();
      const [existing] = await env.addJobs(s, 1, { data: '"original"' });
      await withTxs(env, async ({ begin }) => {
        const tx = await begin();
        const r = record(tx.handle);
        const [dup] = await addOn(env, s, [env.job({ id: existing!.id, data: '"new"', onDuplicate: 'reject' })], r.handle);
        assert.equal(dup?.status, 'duplicate', 'the add of a taken id is a duplicate');
        assert.equal((dup as { action: string }).action, 'rejected', 'the duplicate is rejected');
        const next = env.job();
        await addedOn(env, s, next, r.handle);
        await tx.commit();
        assert.equal((await env.store.get(s, existing!.id))?.data, '"original"', 'the rejected duplicate changed nothing');
        assert.ok(await env.store.get(s, next.id), 'the later add on the same transaction is committed');
        assertNoControl(r);
      });
    }, TX);

    t.test('txenqueue: concurrent uncommitted same id blocks applies duplicate rule', async (env) => {
      const s = env.scope();
      for (const end of ['commit', 'rollback'] as const) {
        await withTxs(env, async ({ begin }) => {
          const tx1 = await begin();
          const tx2 = await begin();
          const r1 = record(tx1.handle);
          const r2 = record(tx2.handle);
          const job = env.job();
          await addedOn(env, s, job, r1.handle);
          const second = watchSettle(addOn(env, s, [env.job({ id: job.id, onDuplicate: 'ignore' })], r2.handle));
          await env.elapse(200);
          assert.equal(second.settled, false, `${end}: the second transaction's add of the same id waits for the first`);
          await tx1[end]();
          const [out] = await second.result;
          if (end === 'commit') {
            assert.equal(out?.status, 'duplicate', 'commit: the waiting add is a duplicate');
            assert.equal((out as { action: string }).action, 'ignored', 'commit: the duplicate is ignored');
          } else {
            assert.equal(out?.status, 'added', 'rollback: the waiting add is added');
          }
          await tx2.commit();
          assert.ok(await env.store.get(s, job.id), `${end}: the job exists once both transactions end`);
          assertNoControl(r1, r2);
        });
      }
    }, TX);

    t.test('txenqueue: delay measured add statement, not transaction start', async (env) => {
      const s = env.scope();
      await withTxs(env, async ({ begin }) => {
        const tx = await begin();
        const r = record(tx.handle);
        const before = await env.store.now();
        await env.elapse(300);
        const job = await addedOn(env, s, env.job({ delayMs: 1000 }), r.handle);
        assert.equal(job.runAt - job.createdAt, 1000, 'runAt is createdAt plus the delay');
        assert.ok(job.createdAt >= before + 300, `createdAt ${job.createdAt} is the add's time, not the transaction's start (${before})`);
        await tx.commit();
        const stored = await env.store.get(s, job.id);
        assert.deepEqual([stored?.createdAt, stored?.runAt], [job.createdAt, job.runAt], 'the committed job has the same times');
        assertNoControl(r);
      });
    }, TX);

    t.test('txenqueue: addBulk atomic removes whole batch on one rejection', async (env) => {
      const s = env.scope();
      const [existing] = await env.addJobs(s, 1);
      await withTxs(env, async ({ begin }) => {
        const tx = await begin();
        const r = record(tx.handle);
        const earlier = env.job();
        await addedOn(env, s, earlier, r.handle);
        const a = env.job();
        const b = env.job();
        const out = await addOn(env, s, [a, b, env.job({ id: existing!.id, onDuplicate: 'reject' })], r.handle, true);
        assert.deepEqual(out.map((o) => (o.status === 'duplicate' ? o.action : o.status)), ['not-applied', 'not-applied', 'rejected']);
        await tx.commit();
        assert.equal(await env.store.get(s, a.id), null, 'the first input of the refused batch is not committed');
        assert.equal(await env.store.get(s, b.id), null, 'the second input of the refused batch is not committed');
        assert.ok(await env.store.get(s, earlier.id), "the transaction's earlier add is committed");
        assertNoControl(r);
      });
    }, TX);

    t.test('txenqueue: handle outside transaction throws InvalidTransactionError', async (env) => {
      const s = env.scope();
      await withTxs(env, async ({ autocommit }) => {
        const ac = await autocommit();
        const r = record(ac.handle);
        const job = env.job();
        await assert.rejects(addOn(env, s, [job], r.handle), isInvalidTx('no-transaction'), 'InvalidTransactionError with reason no-transaction');
        assert.equal(await env.store.get(s, job.id), null, 'nothing is written');
        assert.deepEqual({ ...(await env.store.counts(s)) }, ZERO_COUNTS, 'the queue stays empty');
        await ac.close();
        assertNoControl(r);
      });
    }, TX);

    t.test('txenqueue: handle on another database throws InvalidTransactionError', async (env) => {
      const s = env.scope();
      await withTxs(env, async ({ foreign }) => {
        const tx = await foreign();
        const r = record(tx.handle);
        const job = env.job();
        await assert.rejects(addOn(env, s, [job], r.handle), isInvalidTx('foreign-transaction'), 'InvalidTransactionError with reason foreign-transaction');
        // a statement fails on an aborted transaction, and its COMMIT would silently roll back
        await tx.handle.query('SELECT 1');
        await tx.commit();
        assert.equal(await env.store.get(s, job.id), null, 'nothing is written');
        assertNoControl(r);
      });
    }, TX);

    t.test('txenqueue: event records arrive only after commit', async (env) => {
      // the records half of the contract; a store without events has nothing to check here
      if (!env.caps.events) return;
      const s = env.scope();
      const a = await env.openWith({ publish: true, podId: 'A' });
      assert.equal(typeof a.subscribeEvents, 'function', 'a store declaring events has subscribeEvents');
      const events: StoreEvent[] = [];
      const off = await a.subscribeEvents!(s, { onEvent: (e) => void events.push(e), onStatus: () => {} });
      const adds = (id: string): number => events.filter((e) => e.op === 'add' && e.jobId === id).length;
      try {
        await withTxs(env, async ({ begin }) => {
          const tx = await begin();
          const r = record(tx.handle);
          const [out] = await a.add(s, [env.job()], { transaction: r.handle });
          assert.equal(out?.status, 'added');
          const id = (out as { job: JobRecord }).job.id;
          await env.elapse(200);
          assert.equal(adds(id), 0, 'no add record before commit');
          await tx.commit();
          assert.ok(await eventually(() => adds(id) > 0, 2000 * env.timeScale), 'an add record arrives after commit');
          assert.equal(adds(id), 1, 'one add record for the committed add');

          const tx2 = await begin();
          const r2 = record(tx2.handle);
          const gone = env.job();
          const [out2] = await a.add(s, [gone], { transaction: r2.handle });
          assert.equal(out2?.status, 'added');
          await tx2.rollback();
          // the records of one job arrive in commit order: once a later add's record is here, a rolled-back one would be too
          const [again] = await a.add(s, [env.job({ id: gone.id })]);
          assert.equal(again?.status, 'added');
          assert.ok(await eventually(() => adds(gone.id) > 0, 2000 * env.timeScale), 'the plain add after the rollback publishes');
          assert.equal(adds(gone.id), 1, 'the rolled-back add published nothing');
          assertNoControl(r, r2);
        });
      } finally {
        await off();
      }
    }, TX);

    t.test('capabilities: externalTransaction false rejects a transaction', async (env) => {
      const s = env.scope();
      // a well-formed handle: a store that only refuses a malformed one does not pass
      const handle: SqlExecutor = { query: async () => ({ rows: [], rowCount: 0 }) };
      await rejectsRequest(env.store.add(s, [env.job()], { transaction: handle }), 'add with a transaction');
      assert.deepEqual({ ...(await env.store.counts(s)) }, ZERO_COUNTS, 'nothing is written');
    }, { absent: 'externalTransaction' });
  },
};
