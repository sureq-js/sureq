import { randomBytes, randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import pg from 'pg';
import { QueueObliteratingError, StoreRequestError } from '@sureq/core';
import type { AddOutcome, JobRecord, NewJob, Scope } from '@sureq/core';
import { createPool } from '../src/connection.js';
import { migrate } from '../src/migrations/runner.js';
import { resolveOptions } from '../src/options.js';
import { epochMs } from '../src/sql/clock.js';
import { PostgresStore, poolOf } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { DDL, recordSql } from './helpers/record.js';

let url: string;
let pool: pg.Pool;
let schema: string;
let s: string;
/** The test clock of `store`, in epoch ms. */
let time = 1_700_000_000_000;
let store: PostgresStore;
const extra: PostgresStore[] = [];

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('add');
  s = `"${schema}"`;
  await migrate({ pool, schema });
  store = new PostgresStore({ connectionString: url, schema, listen: false, wakeCoalesceMs: 0, ...({ clock: () => time } as object) });
  await store.open();
});

afterAll(async () => {
  try {
    await Promise.all([store, ...extra].map((x) => x.close()));
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

async function another(clock?: () => number): Promise<PostgresStore> {
  const x = new PostgresStore({ connectionString: url, schema, listen: false, wakeCoalesceMs: 0, ...(clock && ({ clock } as object)) });
  extra.push(x);
  await x.open();
  return x;
}

const scope = (): Scope => ({ namespace: `ns-${randomUUID()}`, queue: 'q' });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3, ...over });

function added(o: AddOutcome | undefined): JobRecord {
  expect(o?.status).toBe('added');
  return (o as { job: JobRecord }).job;
}

function dup(o: AddOutcome | undefined): { action: string; by: string; existingState: string; id: string; job: JobRecord } {
  expect(o?.status).toBe('duplicate');
  const d = o as Extract<AddOutcome, { status: 'duplicate' }>;
  return { action: d.action, by: d.by, existingState: d.existingState, id: d.job.id, job: d.job };
}

async function one(sc: Scope, over: Partial<NewJob> = {}, opts?: { atomic?: boolean }): Promise<AddOutcome> {
  const [o] = await store.add(sc, [job(over)], opts);
  return o!;
}

async function rowCount(sc: Scope): Promise<number> {
  const { rows } = await pool.query(`SELECT count(*)::int AS n FROM ${s}.jobs WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
  return rows[0].n;
}

/** Moves a job by hand, standing in for the writes that later operations make. */
async function setRow(sc: Scope, id: string, sql: string, params: unknown[] = []): Promise<void> {
  await pool.query(`UPDATE ${s}.jobs SET ${sql} WHERE namespace = $1 AND queue = $2 AND id = $3`, [sc.namespace, sc.queue, id, ...params]);
}

const finish = (state: 'completed' | 'failed' | 'cancelled'): string =>
  `state = '${state}', singleton_held = false, finished_at = to_timestamp(${time} / 1000.0), rev = rev + 1`;

async function rejects(p: Promise<unknown>): Promise<void> {
  await expect(p).rejects.toBeInstanceOf(StoreRequestError);
}

describe('add', () => {
  it('add: returns one outcome per input in order, each equal to what get returns', async () => {
    const sc = scope();
    const inputs = Array.from({ length: 20 }, (_, i) => job({ name: `n${i}` }));
    const out = await store.add(sc, inputs);
    expect(out).toHaveLength(20);
    for (const [i, o] of out.entries()) {
      const rec = added(o);
      expect(rec).toMatchObject({ id: inputs[i]!.id, name: `n${i}`, state: 'waiting', rev: 1, attempt: 0, token: 0, createdAt: time });
      expect(await store.get(sc, rec.id)).toEqual(rec);
    }
    const seqs = out.map((o) => added(o).seq);
    expect([...seqs].sort((a, b) => a - b)).toEqual(seqs);
  });

  it('add: delayMs and runAt resolve on store time; a due delayed job reads as waiting', async () => {
    const sc = scope();
    const d = added(await one(sc, { delayMs: 5000 }));
    expect([d.state, d.runAt - d.createdAt, d.createdAt]).toEqual(['delayed', 5000, time]);
    const at = added(await one(sc, { runAt: time + 60_000 }));
    expect([at.state, at.runAt]).toEqual(['delayed', time + 60_000]);
    const now = added(await one(sc, { runAt: time }));
    expect(now.state).toBe('waiting');
    time += 4999;
    expect((await store.get(sc, d.id))!.state).toBe('delayed');
    time += 1;
    const due = (await store.get(sc, d.id))!;
    expect([due.state, due.seq]).toEqual(['waiting', d.seq]);
  });

  it('add: first true takes a seq below every seq issued', async () => {
    const sc = scope();
    const [a, b] = (await store.add(sc, [job(), job()])).map(added);
    const low = added(await one(sc, { first: true }));
    expect(low.seq).toBeLessThan(Math.min(a!.seq, b!.seq));
    const lower = added(await one(sc, { first: true }));
    expect(lower.seq).toBeLessThan(low.seq);
  });

  it('add: ignore returns the holder unchanged, reject reports its state', async () => {
    const sc = scope();
    const first = added(await one(sc, { data: '"first"', delayMs: 60_000 }));
    const ignored = dup(await one(sc, { id: first.id, data: '"second"' }));
    expect(ignored).toMatchObject({ action: 'ignored', by: 'id', existingState: 'delayed', id: first.id });
    expect(ignored.job).toEqual(first);
    const rejected = dup(await one(sc, { id: first.id, onDuplicate: 'reject' }));
    expect(rejected).toMatchObject({ action: 'rejected', by: 'id', existingState: 'delayed' });
    expect(await store.get(sc, first.id)).toEqual(first);
  });

  it('add: replace overwrites data and only the fields the caller set', async () => {
    const sc = scope();
    const first = added(await one(sc, { priority: 9, maxAttempts: 5, name: 'n1', timeout: '{"timeoutMs":1000}', data: '"one"' }));
    time += 10;
    const r = dup(await one(sc, { id: first.id, onDuplicate: 'replace', data: '"two"', maxAttempts: 3, defaulted: ['maxAttempts'] }));
    expect(r).toMatchObject({ action: 'replaced', existingState: 'waiting' });
    expect([r.job.id, r.job.createdAt, r.job.seq, r.job.attempt, r.job.rev]).toEqual([first.id, first.createdAt, first.seq, 0, 2]);
    expect([r.job.data, r.job.priority, r.job.maxAttempts, r.job.name, r.job.timeout]).toEqual(['"two"', 9, 5, 'n1', '{"timeoutMs":1000}']);
    expect(await store.get(sc, first.id)).toEqual(r.job);
    await one(sc, { id: first.id, onDuplicate: 'replace', timeout: '{"graceMs":0}' });
    expect(JSON.parse((await store.get(sc, first.id))!.timeout as string)).toEqual({ timeoutMs: 1000, graceMs: 0 });
    await one(sc, { id: first.id, onDuplicate: 'replace', timeout: null, name: null });
    expect((await store.get(sc, first.id))!).toMatchObject({ timeout: null, name: null, rev: 4 });
  });

  it("add: replace never lowers maxAttempts below attempt, keeps a retry's runAt, and a delay makes a waiting job delayed", async () => {
    const sc = scope();
    const first = added(await one(sc));
    // as after two attempts, the second failing with a retry in 5 s
    await setRow(sc, first.id, `attempt = 2, state = 'delayed', run_at = to_timestamp($4 / 1000.0)`, [time + 5000]);
    await one(sc, { id: first.id, onDuplicate: 'replace', maxAttempts: 1 });
    const rec = (await store.get(sc, first.id))!;
    expect([rec.maxAttempts, rec.attempt, rec.state, rec.runAt]).toEqual([2, 2, 'delayed', time + 5000]);
    const w = added(await one(sc));
    await one(sc, { id: w.id, onDuplicate: 'replace', delayMs: 1000 });
    expect((await store.get(sc, w.id))!).toMatchObject({ state: 'delayed', runAt: time + 1000 });
  });

  it('add: replace on an active or finished holder acts as ignore', async () => {
    const sc = scope();
    const a = added(await one(sc, { data: '"a"' }));
    await setRow(sc, a.id, `state = 'active', token = 1, attempt = 1, rev = rev + 1`);
    expect(dup(await one(sc, { id: a.id, data: '"b"', onDuplicate: 'replace' }))).toMatchObject({ action: 'ignored', existingState: 'active' });
    expect((await store.get(sc, a.id))!.data).toBe('"a"');
    const kept = added(await one(sc, { uniqueWhile: 'retained' }));
    await setRow(sc, kept.id, finish('completed'));
    expect(dup(await one(sc, { id: kept.id, onDuplicate: 'replace', uniqueWhile: 'pending' }))).toMatchObject({
      action: 'ignored',
      existingState: 'completed',
    });
  });

  it('add: in-call duplicates apply in order, a later input seeing an earlier one', async () => {
    const sc = scope();
    const [a, b] = [randomUUID(), randomUUID()];
    const out = await store.add(sc, [job({ id: a }), job({ id: a, onDuplicate: 'reject' }), job({ id: b }), job({ id: a, data: '"x"', onDuplicate: 'replace' })]);
    expect(out.map((o) => o.status)).toEqual(['added', 'duplicate', 'added', 'duplicate']);
    expect(dup(out[1]).action).toBe('rejected');
    const replaced = dup(out[3]);
    expect([replaced.action, replaced.job.data, replaced.job.rev, replaced.job.seq]).toEqual(['replaced', '"x"', 2, added(out[0]).seq]);
    expect(await store.get(sc, a)).toEqual(replaced.job);
    expect(await rowCount(sc)).toBe(2);
  });

  it('add: a finished pending id is reused; the old record moves to id#seq and get never returns it', async () => {
    const sc = scope();
    const old = added(await one(sc, { singletonKey: 'k' }));
    await setRow(sc, old.id, `${finish('completed')}, final_token = 1, final_kind = 'complete', final_state = 'completed'`);
    const next = added(await one(sc, { id: old.id, singletonKey: 'k' }));
    expect(next.seq).toBeGreaterThan(old.seq);
    expect((await store.get(sc, old.id))!.seq).toBe(next.seq);
    expect(await store.get(sc, `${old.id}#${old.seq}`)).toBeNull();
    const { rows } = await pool.query(`SELECT id, state, superseded FROM ${s}.jobs WHERE seq = $1`, [old.seq]);
    expect(rows[0]).toEqual({ id: `${old.id}#${old.seq}`, state: 'completed', superseded: true });
    const fin = await pool.query(`SELECT token, kind, seq, outcome FROM ${s}.finals WHERE namespace = $1 AND id = $2`, [sc.namespace, old.id]);
    expect(fin.rows).toEqual([{ token: '1', kind: 'complete', seq: String(old.seq), outcome: { state: 'completed' } }]);
  });

  it('add: a superseded record never keeps a key hold', async () => {
    const sc = scope();
    const old = added(await one(sc, { singletonKey: 'k' }));
    // a finished row that still holds its key (no write leaves one, but the move must not depend on that)
    await setRow(sc, old.id, `state = 'completed', finished_at = to_timestamp(${time} / 1000.0)`);
    added(await one(sc, { id: old.id }));
    const { rows } = await pool.query(`SELECT superseded, singleton_held FROM ${s}.jobs WHERE seq = $1`, [old.seq]);
    expect(rows[0]).toEqual({ superseded: true, singleton_held: false });
    expect(added(await one(sc, { singletonKey: 'k' })).singletonHeld).toBe(true);
  });

  it('add: atomic with a rejected duplicate writes nothing and answers not-applied for the others', async () => {
    const sc = scope();
    const held = added(await one(sc));
    const [x, z] = [randomUUID(), randomUUID()];
    const out = await store.add(sc, [job({ id: x }), job({ id: held.id, onDuplicate: 'reject' }), job({ id: z })], { atomic: true });
    expect(out.map((o) => o.status)).toEqual(['not-applied', 'duplicate', 'not-applied']);
    expect(dup(out[1]).job).toEqual(held);
    expect(await store.get(sc, x)).toBeNull();
    // the rejection names a job this same call added: answered with its record, and still nothing kept
    const y = randomUUID();
    const inCall = await store.add(sc, [job({ id: y }), job({ id: y, onDuplicate: 'reject' })], { atomic: true });
    expect(inCall.map((o) => o.status)).toEqual(['not-applied', 'duplicate']);
    expect(dup(inCall[1]).job.seq).toBeGreaterThan(held.seq);
    expect(await store.get(sc, y)).toBeNull();
    expect(await rowCount(sc)).toBe(1);
    const ok = await store.add(sc, [job({ id: x }), job({ id: held.id }), job({ id: z })], { atomic: true });
    expect(ok.map((o) => o.status)).toEqual(['added', 'duplicate', 'added']);
  });

  it('add: refuses invalid input before writing anything', async () => {
    const sc = scope();
    await rejects(store.add(sc, [job({ delayMs: 10, runAt: time + 10 })]));
    for (const id of ['a#1', 'a#-3', '#12']) await rejects(store.add(sc, [job({ id })]));
    await rejects(store.add(sc, [job(), job({ id: 'b#7' })]));
    await rejects(store.add(sc, [{ ...job(), later: 1 } as NewJob]));
    await rejects(store.add(sc, [job({ maxAttempts: 0 })]));
    await rejects(store.add(sc, [job({ ext: { big: 'x'.repeat(16_384) } })]));
    await rejects(store.add(sc, [job({ tags: [1] as unknown as string[] })]));
    await rejects(store.add({ namespace: '', queue: 'q' }, [job()]));
    await rejects(store.add(sc, [job({ delayMs: Number.MAX_SAFE_INTEGER })]));
    expect(await rowCount(sc)).toBe(0);
    const ok = await store.add(sc, [{ ...job({ id: 'a#b' }), later: undefined } as NewJob, job({ id: 'a1#' })], { atomic: undefined } as never);
    expect(ok.map((o) => o.status)).toEqual(['added', 'added']);
    await rejects(store.get(sc, ''));
  });

  it('add: reserved fields round-trip, default to null, and a replace writes only those set', async () => {
    const sc = scope();
    const values = { tags: ['a', 'b'], context: Uint8Array.of(0, 1), codec: ['gzip'], meta: '{"m":1}', ext: { x: [1, true, null], y: 'z' }, missedTicks: 2 };
    const a = added(await one(sc, values));
    expect(a).toMatchObject(values);
    expect(await store.get(sc, a.id)).toEqual(a);
    const plain = added(await one(sc));
    expect(plain).toMatchObject({ tags: null, context: null, codec: null, meta: null, ext: null, missedTicks: null, keep: null });
    await one(sc, { id: a.id, onDuplicate: 'replace', tags: ['c'], meta: null });
    expect((await store.get(sc, a.id))!).toMatchObject({ ...values, tags: ['c'], meta: null });
  });

  it('add: an obliterating queue refuses the add and writes nothing', async () => {
    const sc = scope();
    await one(sc);
    await pool.query(`UPDATE ${s}.queues SET obliterating = true WHERE namespace = $1 AND queue = $2`, [sc.namespace, sc.queue]);
    await expect(one(sc)).rejects.toBeInstanceOf(QueueObliteratingError);
    const fresh = await another(() => time);
    await expect(fresh.add(sc, [job()])).rejects.toBeInstanceOf(QueueObliteratingError);
    expect(await rowCount(sc)).toBe(1);
  });

  it('add: namespaces and queues are kept apart; get of an unknown id is null', async () => {
    const a = scope();
    const b = { ...a, queue: 'other' };
    const id = randomUUID();
    added(await one(a, { id }));
    added(await one(b, { id }));
    expect(await store.get({ namespace: 'nowhere', queue: 'q' }, id)).toBeNull();
    expect(await store.get(a, randomUUID())).toBeNull();
  });
});

describe('singleton', () => {
  it('singleton: a waiting or delayed holder makes a second add with the key a duplicate by singletonKey', async () => {
    const sc = scope();
    const a = added(await one(sc, { singletonKey: 'k', delayMs: 60_000 }));
    expect(a.singletonHeld).toBe(true);
    expect(dup(await one(sc, { singletonKey: 'k' }))).toMatchObject({ action: 'ignored', by: 'singletonKey', id: a.id, existingState: 'delayed' });
    expect(dup(await one(sc, { singletonKey: 'k', onDuplicate: 'reject' }))).toMatchObject({ action: 'rejected', by: 'singletonKey' });
    // an id conflict wins over a key conflict
    expect(dup(await one(sc, { id: a.id, singletonKey: 'k' }))).toMatchObject({ by: 'id' });
    // a holder that left waiting gives the key up
    await setRow(sc, a.id, `state = 'active', singleton_held = false`);
    expect(added(await one(sc, { singletonKey: 'k' })).singletonHeld).toBe(true);
  });

  it('singleton: replace by id with a changed key is applied when free, refused when held, and null releases it', async () => {
    const sc = scope();
    const a = added(await one(sc, { singletonKey: 'k1' }));
    const b = added(await one(sc, { singletonKey: 'k2' }));
    const refused = dup(await one(sc, { id: b.id, singletonKey: 'k1', data: '"x"', onDuplicate: 'replace' }));
    expect(refused).toMatchObject({ action: 'ignored', by: 'singletonKey', id: a.id });
    expect(await store.get(sc, b.id)).toEqual(b);
    const moved = dup(await one(sc, { id: b.id, singletonKey: 'k3', onDuplicate: 'replace' }));
    expect([moved.action, moved.job.singletonKey, moved.job.singletonHeld]).toEqual(['replaced', 'k3', true]);
    expect(added(await one(sc, { singletonKey: 'k2' })).singletonHeld).toBe(true);
    await one(sc, { id: a.id, singletonKey: null, onDuplicate: 'replace' });
    expect((await store.get(sc, a.id))!).toMatchObject({ singletonKey: null, singletonHeld: false });
    expect(added(await one(sc, { singletonKey: 'k1' })).singletonHeld).toBe(true);
  });

  it('singleton: a key handed from one job to another in one call follows input order', async () => {
    const sc = scope();
    const a = added(await one(sc, { singletonKey: 'k' }));
    const b = randomUUID();
    const out = await store.add(sc, [job({ id: a.id, singletonKey: null, onDuplicate: 'replace' }), job({ id: b, singletonKey: 'k' })]);
    expect(dup(out[0]).action).toBe('replaced');
    expect(added(out[1]).singletonHeld).toBe(true);
    expect((await store.get(sc, a.id))!.singletonHeld).toBe(false);
  });

  it('singleton: concurrent adds of one key leave exactly one holder', async () => {
    const pods = await Promise.all(Array.from({ length: 10 }, () => another(() => time)));
    for (let i = 0; i < 10; i++) {
      const sc = scope();
      const outs = (await Promise.all(pods.map((p) => p.add(sc, [job({ singletonKey: 'k' })])))).map((o) => o[0]!);
      expect(outs.filter((o) => o.status === 'added')).toHaveLength(1);
      expect(await rowCount(sc)).toBe(1);
    }
  });
});

describe('pg', () => {
  it('pg: concurrent add of same id creates one row (partial unique index)', async () => {
    const pods = await Promise.all(Array.from({ length: 20 }, () => another(() => time)));
    for (let i = 0; i < 10; i++) {
      const sc = scope();
      const id = randomUUID();
      const outs = (await Promise.all(pods.map((p) => p.add(sc, [job({ id })])))).map((o) => o[0]!);
      expect(outs.filter((o) => o.status === 'added')).toHaveLength(1);
      for (const o of outs) if (o.status !== 'added') expect(dup(o).action).toBe('ignored');
      expect(await rowCount(sc)).toBe(1);
    }
  });

  it('pg: add does not delete a dead letter holding the same id under uniqueWhile pending', async () => {
    const sc = scope();
    const dead = added(await one(sc, { data: '"dead"' }));
    await setRow(sc, dead.id, `${finish('failed')}, dead_letter_at = to_timestamp($4 / 1000.0), dead_letter_reason = 'exhausted'`, [time]);
    const next = added(await one(sc, { id: dead.id, data: '"new"' }));
    expect(next.seq).not.toBe(dead.seq);
    const { rows } = await pool.query(
      `SELECT id, state, superseded, dead_letter_reason, ${epochMs('dead_letter_at')} AS at FROM ${s}.jobs WHERE seq = $1`,
      [dead.seq],
    );
    expect(rows[0]).toEqual({ id: `${dead.id}#${dead.seq}`, state: 'failed', superseded: true, dead_letter_reason: 'exhausted', at: String(time) });
    expect((await store.get(sc, dead.id))!.data).toBe('"new"');
    expect(await rowCount(sc)).toBe(2);
  });

  it('pg: re-adding an existing id or key raises no server error and takes no sequence value', async () => {
    const sc = scope();
    const a = added(await one(sc, { singletonKey: 'k' }));
    const seqs = async (): Promise<unknown[]> =>
      (await pool.query(`SELECT (SELECT last_value FROM ${s}.seq_next) AS next, (SELECT last_value FROM ${s}.seq_low) AS low`)).rows;
    const before = await seqs();
    const failures: unknown[] = [];
    const original = pg.Client.prototype.query;
    // A pool's `query` calls `client.query` with a callback and gets no promise back, so wrap the callback too.
    const spy = vi.spyOn(pg.Client.prototype, 'query').mockImplementation(function (this: pg.Client, ...args: unknown[]) {
      const last = args.length - 1;
      const callback = args[last];
      if (typeof callback === 'function') {
        args[last] = (error: unknown, ...rest: unknown[]) => {
          if (error) failures.push(error);
          return (callback as (...a: unknown[]) => unknown)(error, ...rest);
        };
      }
      const result = (original as (...a: unknown[]) => unknown).apply(this, args);
      if (result instanceof Promise) result.catch((error: unknown) => failures.push(error));
      return result as never;
    });
    try {
      // the capture sees a failure on the store's own pool, as the store's queries run
      await poolOf(store)!.query('SELECT 1 / 0').catch(() => {});
      expect(failures).toHaveLength(1);
      failures.length = 0;
      const out = await store.add(sc, [job({ id: a.id }), job({ singletonKey: 'k', first: true })]);
      expect(out.map((o) => dup(o).by)).toEqual(['id', 'singletonKey']);
      expect(dup(await one(sc, { id: a.id, onDuplicate: 'reject' })).action).toBe('rejected');
    } finally {
      spy.mockRestore();
    }
    expect(failures).toEqual([]);
    expect(await seqs()).toEqual(before);
  });

  it('pg: addBulk of 1000 uses at most three round trips; atomic rolls back everything on rejection', async () => {
    const sc = scope();
    const bulk = Array.from({ length: 1000 }, (_, i) => job({ data: `{"i":${i}}`, ...(i % 3 === 0 && { singletonKey: `k${i}` }) }));
    const { result, sql } = await recordSql(() => store.add(sc, bulk));
    expect(result.every((o) => o.status === 'added')).toBe(true);
    expect(sql.length).toBeLessThanOrEqual(3);
    expect(await rowCount(sc)).toBe(1000);
    // all duplicates: answered from one read, nothing written
    const again = await recordSql(() => store.add(sc, bulk));
    expect(again.result.every((o) => o.status === 'duplicate' && o.action === 'ignored')).toBe(true);
    expect(again.sql.length).toBeLessThanOrEqual(3);

    const fresh = Array.from({ length: 1000 }, () => job());
    const out = await store.add(sc, [...fresh, job({ id: bulk[500]!.id, onDuplicate: 'reject' })], { atomic: true });
    expect(out.slice(0, 1000).every((o) => o.status === 'not-applied')).toBe(true);
    expect(dup(out[1000]).action).toBe('rejected');
    expect(await rowCount(sc)).toBe(1000);

    // the transactional path: READ COMMITTED named explicitly, schema-qualified, no DDL, no SET LOCAL, no now()
    const replaced = await recordSql(() => store.add(sc, [job({ id: bulk[0]!.id, data: '"r"', onDuplicate: 'replace' }), job()]));
    expect(replaced.result.map((o) => o.status)).toEqual(['duplicate', 'added']);
    expect(replaced.sql).toContain('BEGIN ISOLATION LEVEL READ COMMITTED');
    for (const text of [...sql, ...again.sql, ...replaced.sql]) {
      expect(text).not.toMatch(DDL);
      expect(text).not.toMatch(/SET LOCAL|\bnow\(\)/i);
      if (/\b(jobs|queues|finals)\b/.test(text)) expect(text).toContain(`${s}.`);
    }
  });

  it('pg: payloads round-trip byte-exact (zero bytes, 1 MiB, non-BMP string)', async () => {
    const sc = scope();
    const big = new Uint8Array(randomBytes(1024 * 1024));
    const payloads: (string | Uint8Array)[] = [new Uint8Array(16), Uint8Array.of(0, 255, 0), big, '𝄞 😀 \u{10FFFF}', '', 'a\u0000b'];
    const out = await store.add(sc, payloads.map((data) => job({ data, backoff: data })));
    for (const [i, o] of out.entries()) {
      const want = payloads[i]!;
      for (const rec of [added(o), (await store.get(sc, added(o).id))!]) {
        if (typeof want === 'string') expect([rec.data, rec.backoff]).toEqual([want, want]);
        else {
          expect(rec.data).toBeInstanceOf(Uint8Array);
          expect(Buffer.isBuffer(rec.data)).toBe(false);
          expect(Buffer.from(rec.data as Uint8Array).equals(Buffer.from(want))).toBe(true);
          expect(Buffer.from(rec.backoff as Uint8Array).equals(Buffer.from(want))).toBe(true);
        }
      }
    }
  });

  it('pg: store time in milliseconds is never ahead of the statement clock', async () => {
    const real = await another();
    for (let i = 0; i < 200; i++) {
      const { rows } = await pool.query(`SELECT ${epochMs('t')} AS ms, (extract(epoch from t) * 1000000)::bigint AS us FROM (SELECT clock_timestamp() AS t) x`);
      expect(BigInt(rows[0].ms) * 1000n).toBeLessThanOrEqual(BigInt(rows[0].us));
      const now = await real.now();
      const after = await pool.query(`SELECT (extract(epoch from clock_timestamp()) * 1000000)::bigint AS us`);
      expect(Number.isInteger(now)).toBe(true);
      expect(BigInt(now) * 1000n).toBeLessThanOrEqual(BigInt(after.rows[0].us));
    }
    const sc = scope();
    // a job due at the store time read just before is never delayed
    const t = await real.now();
    expect(added((await real.add(sc, [job({ runAt: t })]))[0]).state).toBe('waiting');
  });

  it('pg: an idle pool connection error becomes a PG_IDLE_CLIENT_ERROR warning without the driver message', async () => {
    const warnings: { code: string; message: string }[] = [];
    const opts = resolveOptions({ connectionString: url, onWarning: (w) => warnings.push(w) });
    const p = createPool(opts as typeof opts & { connectionString: string });
    try {
      p.emit('error', Object.assign(new Error('terminating SELECT secret'), { code: '57P01' }));
      expect(warnings).toHaveLength(1);
      expect(warnings[0]!.code).toBe('PG_IDLE_CLIENT_ERROR');
      expect(warnings[0]!.message).toContain('57P01');
      expect(warnings[0]!.message).not.toMatch(/secret|SELECT/);
    } finally {
      await p.end();
    }
  });
});
