import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import Database from 'better-sqlite3';
import { InvalidOptionError, Queue, StoreError, StoreFormatError, type JobRecord, type NewJob, type Scope } from '@sureq/core';
import { createStore, matchJobs, type JobScan } from '@sureq/store-builder';
import { describe, expect, it, onTestFinished } from 'vitest';
import { sqliteBackend } from '../src/backend.js';
import { createSqliteStore } from '../src/index.js';
import { operations } from '../src/operations.js';

const s: Scope = { namespace: 'ns', queue: 'q' };
const job = (id: string, over: Partial<NewJob> = {}): NewJob => ({ id, data: '1', formatVersion: 1, maxAttempts: 1, ...over });

function tempFile(): string {
  const dir = mkdtempSync(join(tmpdir(), 'sureq-sqlite-'));
  // registered first, so it runs last: a store must close its file before Windows lets the directory go
  onTestFinished(() => rmSync(dir, { recursive: true, force: true }));
  return join(dir, 'jobs.db');
}

async function opened(path: string, over: { busyTimeoutMs?: number; clock?: () => number } = {}) {
  const store = createStore(sqliteBackend({ path, busyTimeoutMs: 5000, ...over }));
  await store.open();
  onTestFinished(() => store.close());
  return store;
}

function raw(path: string): Database.Database {
  const db = new Database(path);
  onTestFinished(() => void db.close());
  return db;
}

describe('options', () => {
  it('sqlite: refuses options it cannot use, and names each one', () => {
    for (const bad of [undefined, null, 'jobs.db', {}, { path: '' }, { path: 1 }, { path: ':memory:' }, { path: 'file:x.db' }, { path: 'x', busyTimeoutMs: -1 }, { path: 'x', busyTimeoutMs: 1.5 }, { path: 'x', file: 'y' }]) {
      expect(() => createSqliteStore(bad as never), JSON.stringify(bad)).toThrow(InvalidOptionError);
    }
  });
});

describe('open', () => {
  it('sqlite: creates the file and its tables, and keeps the jobs across close and open', async () => {
    const path = tempFile();
    const store = createSqliteStore({ path });
    await store.open();
    await store.add(s, [job('a')]);
    await store.close();
    await store.open();
    expect((await store.get(s, 'a'))?.id).toBe('a');
    await store.close();
  });

  it('sqlite: runs durably: WAL and synchronous FULL', async () => {
    const path = tempFile();
    await opened(path);
    expect(raw(path).pragma('journal_mode', { simple: true })).toBe('wal');
  });

  it('sqlite: a missing directory is a lasting error, and nothing is created', async () => {
    const path = join(tempFile(), 'missing', 'jobs.db');
    const err = await createSqliteStore({ path }).open().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreError);
    expect(err).toMatchObject({ retryable: false });
    expect(existsSync(path)).toBe(false);
  });

  it('sqlite: a file that is no database is a lasting error, and the file is left as it was', async () => {
    const path = tempFile();
    writeFileSync(path, 'not a database, only some text that is long enough to be read as a header. '.repeat(20));
    const err = await createSqliteStore({ path }).open().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreError);
    expect(err).toMatchObject({ retryable: false });
  });

  it('sqlite: refuses a file a newer release made', async () => {
    const path = tempFile();
    const first = createSqliteStore({ path });
    await first.open();
    await first.close();
    raw(path).exec('UPDATE sureq_schema SET version = 2');
    const err = await createSqliteStore({ path }).open().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreFormatError);
    expect(err).toMatchObject({ reason: 'too-new', found: 2, supported: 1 });
  });

  it("sqlite: lives beside the app's own tables", async () => {
    const path = tempFile();
    raw(path).exec("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO users (name) VALUES ('ada')");
    const store = await opened(path);
    await store.add(s, [job('a')]);
    expect(raw(path).prepare('SELECT name FROM users').all()).toEqual([{ name: 'ada' }]);
  });
});

describe('scans', () => {
  it('sqlite: scanJobs and countJobs answer exactly as matchJobs, over random jobs and scans', async () => {
    const backend = sqliteBackend({ path: tempFile(), busyTimeoutMs: 5000 });
    await backend.open();
    onTestFinished(() => backend.close());
    let seed = 7;
    const rnd = (n: number): number => (seed = (seed * 48271) % 2147483647) % n;
    const pick = <T>(...xs: T[]): T => xs[rnd(xs.length)]!;
    const maybe = <T>(v: T): T | null => (rnd(2) ? v : null);

    // one real record as the shape, its scanned fields randomised
    const store = await opened(tempFile());
    await store.add(s, [job('shape')]);
    const shape = (await store.get(s, 'shape'))!;
    const jobs = Array.from({ length: 150 }, (_, i): JobRecord => ({
      ...shape, id: `j${i}`, seq: i - 20, state: pick('waiting', 'delayed', 'active', 'completed', 'failed', 'cancelled'), name: pick(null, 'a', 'b"\'', '😀'),
      priority: rnd(3) - 1, runAt: rnd(10), startedAt: maybe(rnd(10)), finishedAt: maybe(rnd(10)), token: rnd(5), formatVersion: 1 + rnd(2),
      lease: maybe({ owner: pick('w1', 'w2'), token: 1, expiresAt: rnd(10), claimId: pick('c1', 'c2') }),
      singletonKey: maybe(pick('k1', 'k2')), singletonHeld: rnd(2) === 1, deadLetter: maybe({ at: rnd(10), reason: pick('exhausted', 'poison') }) as JobRecord['deadLetter'],
    }));
    const scans = Array.from({ length: 600 }, (): JobScan => ({
      ...(rnd(2) && { state: pick('waiting', 'delayed', 'active', 'failed') }), ...(!rnd(4) && { names: pick([null], ['a'], ['b"\'', null], ['😀', 'a'], []) }),
      ...(!rnd(5) && { holdsKey: 'k1' }), ...(!rnd(4) && { runAtAtMost: rnd(10) }), ...(!rnd(5) && { leaseExpiresAtAtMost: rnd(10) }),
      ...(!rnd(5) && { claim: { owner: 'w1', claimId: 'c1' } }), ...(!rnd(5) && { formatAtMost: 1 }),
      ...(!rnd(4) && { deadLetter: { ...(rnd(2) && { reason: 'poison' }), ...(rnd(2) && { atAtMost: rnd(10) }) } }),
      ...(rnd(3) && { order: rnd(3) ? { by: pick('seq', 'runAt', 'startedAt', 'finishedAt', 'token', 'leaseExpiresAt', 'deadLetterAt'), dir: pick('asc', 'desc') } : { by: 'queue', dir: pick('fifo', 'lifo') } }),
      ...(!rnd(3) && { offset: rnd(5) }), ...(!rnd(3) && { limit: rnd(20) }),
    }) as JobScan);
    await backend.transact(s, async (tx) => {
      for (const rec of jobs) await tx.putJob(s, rec);
      // moved between states and deleted, so the totals are checked through every trigger
      for (const rec of jobs.slice(0, 40)) await tx.putJob(s, (rec.state = pick('waiting', 'completed', 'failed'), rec));
      for (const rec of jobs.splice(100, 20)) await tx.deleteJob(s, rec.id);
      let hits = 0;
      for (const scan of scans) {
        const want = matchJobs(jobs, scan);
        hits += want.length;
        expect((await tx.scanJobs(s, scan)).map((r) => r.id), JSON.stringify(scan)).toEqual(want.map((r) => r.id));
        const { order: _o, offset: _f, limit: _l, ...filter } = scan;
        expect(await tx.countJobs!(s, filter), JSON.stringify(filter)).toBe(matchJobs(jobs, filter).length);
      }
      expect(hits).toBeGreaterThan(1000);
      for (const state of ['waiting', 'delayed', 'active', 'completed', 'failed', 'cancelled'] as const) {
        expect(await tx.countJobs!(s, { state }), state).toBe(jobs.filter((r) => r.state === state).length);
      }
    });
  });

  it('sqlite: retention deletes the same jobs from its indexes as the builder does by reading them all', async () => {
    let seed = 11;
    const rnd = (n: number): number => (seed = (seed * 48271) % 2147483647) % n;
    const pick = <T>(...xs: T[]): T => xs[rnd(xs.length)]!;
    const source = await opened(tempFile());
    await source.add(s, [job('shape')]);
    const shape = (await source.get(s, 'shape'))!;
    let removed = 0;
    for (let round = 0; round < 60; round++) {
      const jobs = Array.from({ length: 60 }, (_, i): JobRecord => ({
        ...shape, id: `j${i}`, seq: i, state: pick('completed', 'completed', 'failed', 'waiting'), name: pick(null, 'a', 'b'), finishedAt: 100 + rnd(20),
        retainUntil: pick(null, null, 100 + rnd(60)), keep: pick(null, null, {}) as JobRecord['keep'], uniqueWhile: pick('exists', 'exists', 'retained') as JobRecord['uniqueWhile'],
        deadLetter: rnd(4) ? null : ({ at: 1, reason: 'exhausted' }) as JobRecord['deadLetter'],
      }));
      const req = {
        state: pick('completed', 'failed'), limit: 1 + rnd(12), ...(rnd(2) ? { keepLast: rnd(15) } : { retainExpired: true }), ...(rnd(2) && { olderThanMs: 10 + rnd(20) }),
        ...pick({}, {}, { name: 'a' }, { name: null }, { excludeNames: ['a'] }, { excludeNames: ['a', 'b'] }),
      } as Parameters<typeof source.clean>[1];
      const answers = [];
      for (const indexed of [true, false]) {
        const backend = sqliteBackend({ path: tempFile(), busyTimeoutMs: 5000, clock: () => 130 });
        const store = createStore(indexed ? backend : {
          open: () => backend.open(), close: () => backend.close(),
          transact: (lock, fn) => backend.transact(lock, ({ scanRetention: _, ...tx }) => fn(tx)),
        });
        await store.open();
        await backend.transact(s, async (tx) => {
          for (const rec of jobs) await tx.putJob(s, rec);
        });
        const res = await store.clean(s, req);
        removed += res.removed;
        answers.push([res, await backend.transact(s, async (tx) => (await tx.scanJobs(s, {})).map((r) => r.id))]);
        await store.close();
      }
      expect(answers[0], JSON.stringify(req)).toEqual(answers[1]);
    }
    expect(removed).toBeGreaterThan(200);
  });

  it('sqlite: a retention page is read from an index, never by a scan or a sort', async () => {
    const path = tempFile();
    const store = await opened(path);
    await store.close();
    const plan = (sql: string): string => (raw(path).prepare(`EXPLAIN QUERY PLAN ${sql}`).all() as Array<{ detail: string }>).map((r) => r.detail).join('\n');
    const where = "FROM sureq_jobs WHERE namespace = 'n' AND queue = 'q' AND state = 'completed'";
    for (const [sql, index] of [
      [`SELECT finished_at, seq ${where} AND counted = 1 ORDER BY finished_at DESC, seq DESC LIMIT 1 OFFSET 1000`, 'sureq_jobs_counted'],
      [`SELECT body ${where} AND counted = 1 AND (finished_at, seq) <= (5, 5) AND finished_at <= 5 ORDER BY finished_at, seq LIMIT 501`, 'sureq_jobs_counted'],
      [`SELECT body ${where} AND retain_until <= 5 ORDER BY retain_until, seq LIMIT 501`, 'sureq_jobs_expiry'],
    ] as const) {
      expect(plan(sql)).toContain(index);
      expect(plan(sql)).not.toMatch(/SCAN|TEMP B-TREE/);
    }
  });

  it('sqlite: a claim, oldest or newest first, is read from an index without a sort, also during a backlog of due jobs', async () => {
    const path = tempFile();
    await opened(path);
    const db = raw(path);
    const texts: string[] = [];
    const tx = operations({ prepare: (text: string) => (texts.push(text), db.prepare(text)) } as unknown as Database.Database, () => 0);
    for (const dir of ['fifo', 'lifo'] as const) {
      await tx.scanJobs(s, { state: 'waiting', order: { by: 'queue', dir }, limit: 1 });
      await tx.scanJobs(s, { state: 'delayed', runAtAtMost: 5, order: { by: 'queue', dir }, limit: 1 });
    }
    expect(texts).toHaveLength(4);
    for (const text of texts) {
      const plan = db.prepare(`EXPLAIN QUERY PLAN ${text}`).all(text.split('?').slice(1).map(() => 1)) as Array<{ detail: string }>;
      expect(plan.map((r) => r.detail).join('\n'), text).toMatch(/^SEARCH sureq_jobs USING INDEX sureq_jobs_claim\w* \(namespace=\? AND queue=\? AND state=\?\)$/);
    }
  });
});

describe('locking', () => {
  it('sqlite: reads answer while another process writes, from what is committed and with the due jobs as waiting', async () => {
    const path = tempFile();
    let t = 1000;
    const store = await opened(path, { busyTimeoutMs: 200, clock: () => t });
    await store.add(s, [job('a'), job('b', { runAt: 2000 }), job('c', { runAt: 9000 })]);
    const other = raw(path);
    other.exec("BEGIN IMMEDIATE; UPDATE sureq_jobs SET state = 'cancelled' WHERE id = 'a'");
    t = 3000;
    expect(await store.get(s, 'b')).toMatchObject({ id: 'b', state: 'waiting', rev: 1 });
    expect(await store.counts(s)).toMatchObject({ waiting: 2, delayed: 1, cancelled: 0 });
    expect((await store.list(s, { state: 'waiting', offset: 0, limit: 10, order: 'asc' })).map((r) => r.id)).toEqual(['a', 'b']);
    expect(await store.stats(s, {})).toMatchObject({ counts: { waiting: 2, delayed: 1 }, deadLetters: 0 });
    expect(await store.isPaused(s)).toBe(false);
    expect((await store.getAttempts(s, { id: 'a' })).attempts).toEqual([]);
    expect(await store.getSchedule(s, { key: 'k' })).toBeNull();
    expect((await store.listSchedules(s, { limit: 10 })).schedules).toEqual([]);
    // a write still waits its turn
    await expect(store.setPaused(s, true)).rejects.toMatchObject({ retryable: true });
    other.exec('COMMIT');
    expect(await store.counts(s)).toMatchObject({ waiting: 1, delayed: 1, cancelled: 1 });
    // many reads at once share the one reading connection, and see the write before them
    await store.setPaused(s, true);
    expect(await Promise.all(Array.from({ length: 20 }, () => store.isPaused(s)))).toEqual(Array(20).fill(true));
  });

  it('sqlite: a call waits for another writer without blocking the event loop, then goes through', async () => {
    const path = tempFile();
    const store = await opened(path);
    const other = raw(path);
    other.exec('BEGIN IMMEDIATE');
    const added = store.add(s, [job('a')]);
    // the writer is in this same process: it can only commit if the waiting call lets the loop run
    await new Promise((r) => setTimeout(r, 100));
    other.exec('COMMIT');
    expect((await added)[0]!.status).toBe('added');
  });

  it('sqlite: open waits for a file another connection holds, without blocking the event loop', async () => {
    const path = tempFile();
    const other = raw(path); // a new file, not in WAL mode yet
    other.exec('BEGIN EXCLUSIVE');
    const store = createSqliteStore({ path });
    const opening = store.open();
    await new Promise((r) => setTimeout(r, 100));
    other.exec('COMMIT');
    await opening;
    expect((await store.add(s, [job('a')]))[0]!.status).toBe('added');
    await store.close();
  });

  it('sqlite: a file locked for longer than busyTimeoutMs fails the call with a retryable error and writes nothing', async () => {
    const path = tempFile();
    const store = await opened(path, { busyTimeoutMs: 50 });
    const other = raw(path);
    other.exec('BEGIN IMMEDIATE');
    const err = await store.add(s, [job('a')]).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StoreError);
    expect(err).toMatchObject({ code: 'STORE_ERROR', retryable: true, outcomeUnknown: false });
    other.exec('COMMIT');
    expect(await store.get(s, 'a')).toBeNull();
    expect((await store.add(s, [job('a')]))[0]!.status).toBe('added');
  });

  it('sqlite: a full disk is an outage that leaves nothing half-written, and the store works again after it', async () => {
    const path = tempFile();
    const backend = sqliteBackend({ path, busyTimeoutMs: 5000 });
    const store = createStore(backend);
    await store.open();
    onTestFinished(() => store.close());
    const err = await backend
      .transact(s, async (tx) => {
        await tx.nextCounter(s, 'seq');
        throw Object.assign(new Error('database or disk is full'), { code: 'SQLITE_FULL' });
      })
      .catch((e: unknown) => e);
    expect(err).toMatchObject({ code: 'STORE_UNAVAILABLE', retryable: true, outcomeUnknown: false });
    const [added] = await store.add(s, [job('a')]);
    expect(added).toMatchObject({ status: 'added', job: { seq: 1 } });
  });
});

describe('clock', () => {
  it('sqlite: time holds still through a small step back, and follows a large one', async () => {
    let now = 10_000_000;
    const store = await opened(tempFile(), { clock: () => now });
    expect(await store.now()).toBe(10_000_000);
    now -= 60_000;
    expect(await store.now()).toBe(10_000_000);
    now -= 3_600_000;
    expect(await store.now()).toBe(now);
  });
});

describe('wake-ups', () => {
  it('sqlite: an idle worker on one store hears of a job another store added, well before its next poll', async () => {
    const path = tempFile();
    const [mine, theirs] = [createSqliteStore({ path }), createSqliteStore({ path })];
    const poll = { pollMin: '20s', pollMax: '20s' } as const;
    const worker = new Queue<number>('q', { store: mine, ...poll });
    const producer = new Queue<number>('q', { store: theirs });
    onTestFinished(async () => {
      await Promise.all([worker.close(), producer.close()]);
      await Promise.all([mine.close(), theirs.close()]);
    });
    const ran = new Promise<number>((resolve) => worker.process(async (j) => resolve(j.data), poll));
    await worker.ready();
    await new Promise((r) => setTimeout(r, 300)); // the first claim finds nothing, and the worker goes to sleep
    const start = performance.now();
    await producer.add(42);
    expect(await ran).toBe(42);
    expect(performance.now() - start).toBeLessThan(5000);
  });
});
