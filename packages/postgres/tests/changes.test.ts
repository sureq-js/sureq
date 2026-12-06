import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { StoreRequestError } from '@sureq/core';
import type { AddOutcome, ChangedSinceRequest, JobRecord, NewJob, Scope } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { recordSql } from './helpers/record.js';

let url: string;
let pool: pg.Pool;
let schema: string;
let s: string;
/** The test clock of `store`, in epoch ms. */
let time = 1_700_000_000_000;
let store: PostgresStore;

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema('changes');
  s = `"${schema}"`;
  await migrate({ pool, schema });
  store = new PostgresStore({ connectionString: url, schema, listen: false, wakeCoalesceMs: 0, ...({ clock: () => time } as object) });
  await store.open();
});

afterAll(async () => {
  try {
    await store.close();
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const scope = (): Scope => ({ namespace: `ns-${randomUUID()}`, queue: 'q' });
const job = (over: Partial<NewJob> = {}): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3, ...over });
const added = (o: AddOutcome | undefined): JobRecord => (o as { job: JobRecord }).job;

/** One job added at its own store time. */
async function addAt(sc: Scope, ms: number, id = randomUUID()): Promise<string> {
  time = ms;
  await store.add(sc, [job({ id })]);
  return id;
}

const ask = (sc: Scope, over: Partial<ChangedSinceRequest> = {}) =>
  store.changedSince!(sc, { cursor: null, limit: 1000, lookbackMs: 0, ...over });

async function page(sc: Scope, over: Partial<ChangedSinceRequest> = {}) {
  const res = await ask(sc, over);
  if (res.expired) throw new Error('never expired');
  return res;
}

describe('changes', () => {
  it('pg changes: pages in order and resumes from the cursor', async () => {
    const sc = scope();
    time += 1000;
    const start = await page(sc);
    expect(start.changes).toEqual([]);
    const ids: string[] = [];
    for (let i = 1; i <= 5; i++) ids.push(await addAt(sc, time + 10));
    const seen: string[] = [];
    let cursor = start.cursor;
    for (let n = 0; ; n++) {
      expect(n).toBeLessThan(10);
      const p = await page(sc, { cursor, limit: 2 });
      seen.push(...p.changes.map((c) => c.jobId));
      expect(p.more).toBe(p.changes.length === 2);
      cursor = p.cursor;
      if (!p.more) break;
    }
    expect(seen).toEqual(ids);
    const head = await page(sc, { cursor });
    expect(head).toMatchObject({ changes: [], more: false, cursor });
    // a change after the cursor is the only one returned, with the stored state, attempt and rev
    time += 10;
    const claimed = await store.claim(sc, { workerId: 'w', limit: 1, leaseMs: 30_000, claimId: randomUUID() });
    const j = claimed.jobs[0]!;
    const next = await page(sc, { cursor });
    expect(next.changes).toEqual([{ jobId: j.id, state: 'active', attempt: 1, rev: j.rev, updatedAt: time }]);
  });

  it('pg changes: rows in one millisecond page by id and none is repeated or skipped', async () => {
    const sc = scope();
    time += 1000;
    const start = await page(sc);
    time += 10;
    await store.add(sc, Array.from({ length: 7 }, () => job()));
    const seen: string[] = [];
    let cursor = start.cursor;
    for (let n = 0; n < 10; n++) {
      const p = await page(sc, { cursor, limit: 3 });
      seen.push(...p.changes.map((c) => c.jobId));
      cursor = p.cursor;
      if (!p.more) break;
    }
    expect(seen).toHaveLength(7);
    expect(new Set(seen).size).toBe(7);
  });

  it('pg changes: rows inside one millisecond page in updated_at order and none is skipped or repeated', async () => {
    const sc = scope();
    const base = `timestamptz 'epoch' + ${time + 5000} * interval '1 millisecond'`;
    // microsecond order is the opposite of id order: m@50 z@100 a@200 share one millisecond
    const rows: [string, number][] = [['m', 50], ['z', 100], ['a', 200], ['b', 900], ['c', 1100]];
    for (const [id, us] of rows) {
      await pool.query(
        `INSERT INTO ${s}.jobs (namespace, queue, id, format_version, data, state, run_at, attempt, max_attempts, crash_count, created_at, updated_at)
         VALUES ($1, 'q', $2, 1, '\x7b7d', 'waiting', ${base}, 0, 3, 0, ${base}, ${base} + ${us} * interval '1 microsecond')`,
        [sc.namespace, id],
      );
    }
    time += 10_000;
    const seen: string[] = [];
    let cursor: string | null = null;
    for (let n = 0; n < 10; n++) {
      const p: Awaited<ReturnType<typeof page>> = await page(sc, { cursor, limit: 1, lookbackMs: cursor === null ? 60_000 : 0 });
      seen.push(...p.changes.map((c) => c.jobId));
      cursor = p.cursor;
      if (p.changes.length === 0) break;
    }
    expect(seen).toEqual(['m', 'z', 'a', 'b', 'c']);
  });

  it('pg changes: a lookback longer than the epoch reads from the beginning', async () => {
    const sc = scope();
    const id = await addAt(sc, time + 10);
    const res = await page(sc, { lookbackMs: Number.MAX_SAFE_INTEGER });
    expect(res.changes.map((c) => c.jobId)).toEqual([id]);
    const again = await page(sc, { cursor: res.cursor, lookbackMs: Number.MAX_SAFE_INTEGER });
    expect(again.changes.map((c) => c.jobId)).toEqual([id]);
  });

  it('pg changes: lookback returns recent rows again', async () => {
    const sc = scope();
    time += 1000;
    const a = await addAt(sc, time);
    const b = await addAt(sc, time + 100);
    time += 100;
    const now = await page(sc);
    expect(now.changes).toEqual([]);
    const back = await page(sc, { lookbackMs: 5000 });
    expect(back.changes.map((c) => c.jobId)).toEqual([a, b]);
    const again = await page(sc, { cursor: back.cursor, lookbackMs: 5000 });
    expect(again.changes.map((c) => c.jobId)).toEqual([a, b]);
    const none = await page(sc, { cursor: back.cursor, lookbackMs: 0 });
    expect(none.changes).toEqual([]);
    const short = await page(sc, { cursor: back.cursor, lookbackMs: 50 });
    expect(short.changes.map((c) => c.jobId)).toEqual([b]);
  });

  it('pg changes: a malformed cursor is a StoreRequestError', async () => {
    const sc = scope();
    const bad = ['', 'x', 'p:1', 'p:-1:YQ', 'p:1:***', 'p:1:/w', `p:${'9'.repeat(30)}:YQ`, 'q:1:YQ', 'p:1:YQ:', 42 as unknown as string];
    for (const cursor of bad) await expect(ask(sc, { cursor }), JSON.stringify(cursor)).rejects.toBeInstanceOf(StoreRequestError);
    for (const over of [{ limit: 0 }, { limit: 1001 }, { limit: 1.5 }, { lookbackMs: -1 }, { lookbackMs: 1.5 }]) {
      await expect(ask(sc, over)).rejects.toBeInstanceOf(StoreRequestError);
    }
    await expect(store.changedSince!(sc, { cursor: null, limit: 1, lookbackMs: 0, extra: 1 } as never)).rejects.toBeInstanceOf(StoreRequestError);
  });

  it('pg changes: superseded records are left out and a job reports its latest state only', async () => {
    const sc = scope();
    time += 1000;
    const start = await page(sc);
    time += 10;
    const id = randomUUID();
    await store.add(sc, [job({ id, singletonKey: 'k' })]);
    time += 10;
    const claimed = (await store.claim(sc, { workerId: 'w', limit: 1, leaseMs: 30_000, claimId: randomUUID() })).jobs[0]!;
    await store.complete(sc, { id, token: claimed.token, result: null });
    time += 10;
    await store.add(sc, [job({ id, singletonKey: 'k' })]);
    const { rows } = await pool.query(`SELECT count(*)::int AS n FROM ${s}.jobs WHERE namespace = $1 AND superseded`, [sc.namespace]);
    expect(rows[0].n, 'a superseded record exists').toBeGreaterThan(0);
    const p = await page(sc, { cursor: start.cursor });
    expect(p.changes.every((c) => !c.jobId.includes('#'))).toBe(true);
    expect(new Set(p.changes.map((c) => c.jobId)).size).toBe(p.changes.length);
  });

  it('pg changes: an update that keeps the state is a change with the new rev', async () => {
    const sc = scope();
    time += 1000;
    const rec = added((await store.add(sc, [job()]))[0]);
    const before = await page(sc, { lookbackMs: 5000 });
    time += 10;
    expect((await store.update(sc, { id: rec.id, expectedRev: rec.rev, patch: { priority: 5 } })).ok).toBe(true);
    const p = await page(sc, { cursor: before.cursor });
    expect(p.changes).toEqual([{ jobId: rec.id, state: 'waiting', attempt: 0, rev: rec.rev + 1, updatedAt: time }]);
  });

  it('pg changes: the query uses jobs_changed', async () => {
    const sc = scope();
    time += 1000;
    for (let i = 0; i < 3; i++) await store.add(sc, Array.from({ length: 500 }, () => job()));
    const client = await pool.connect();
    try {
      await client.query(`VACUUM (ANALYZE) ${s}.jobs`);
      let params: unknown[] | undefined;
      const original = pg.Client.prototype.query;
      pg.Client.prototype.query = function (this: pg.Client, ...args: unknown[]) {
        if (Array.isArray(args[1])) params = args[1] as unknown[];
        return (original as (...a: unknown[]) => unknown).apply(this, args);
      } as never;
      let sql: string[];
      try {
        ({ sql } = await recordSql(() => ask(sc, { lookbackMs: 5000, limit: 10 })));
      } finally {
        pg.Client.prototype.query = original;
      }
      const plan = (await client.query(`EXPLAIN (FORMAT JSON) ${sql[0]}`, params)).rows[0]['QUERY PLAN'][0].Plan as Record<string, unknown> & { Plans?: unknown[] };
      const text = JSON.stringify(plan);
      expect(text).toContain('"Index Name":"jobs_changed"');
      // the index is read in order under a Limit; the one Sort above it orders at most `limit` rows
      expect(text).toMatch(/"Node Type":"Limit"[^]*"Index Name":"jobs_changed"/);
      expect(text).not.toContain('"Node Type":"Seq Scan"');
    } finally {
      client.release(true);
    }
  });
});
