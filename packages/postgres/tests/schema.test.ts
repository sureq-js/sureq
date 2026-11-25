import { randomBytes } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue } from '@sureq/core';
import { migrate, status, verify } from '../src/migrations/runner.js';
import { SHIPPED } from '../src/migrations/files.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';
import { DDL, recordSql } from './helpers/record.js';

let url: string;
let pool: pg.Pool;
const made: string[] = [];

function schemaName(prefix?: string): string {
  const name = freshSchema(prefix);
  made.push(name);
  return name;
}

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 10 });
});

afterAll(async () => {
  try {
    for (const s of made) await dropSchema(url, s);
  } finally {
    await pool.end();
  }
});

async function migrated(prefix?: string): Promise<string> {
  const schema = schemaName(prefix);
  await migrate({ pool, schema });
  return schema;
}

const JOB_INDEXES = [
  'jobs_id_holding', 'jobs_id_lookup', 'jobs_claim_fifo', 'jobs_claim_lifo', 'jobs_delayed', 'jobs_waiting_runat', 'jobs_sweep',
  'jobs_singleton', 'jobs_state', 'jobs_finished', 'jobs_retain', 'jobs_dead', 'jobs_superseded', 'jobs_changed',
];

// Column name -> Postgres type (udt_name), one table at a time. Every field of the store records has a column here;
// a column added or dropped in the migration must be added or dropped here on purpose.
const COLUMNS: Record<string, Record<string, string>> = {
  jobs: {
    seq: 'int8', namespace: 'text', queue: 'text', id: 'text', format_version: 'int4', name: 'text', data: 'bytea',
    data_version: 'int4', state: 'text', priority: 'int4', run_at: 'timestamptz', attempt: 'int4', max_attempts: 'int4',
    crash_count: 'int4', token: 'int8', lease_owner: 'text', lease_expires_at: 'timestamptz', lease_claim_id: 'text',
    lease_held: 'bool', final_token: 'int8', final_kind: 'text', final_state: 'text', final_run_at: 'timestamptz',
    result: 'bytea', error: 'bytea', backoff: 'bytea', timeout: 'bytea', idempotency_key: 'text', worker_id: 'text',
    unique_while: 'text', singleton_key: 'text', singleton_held: 'bool', rev: 'int8', created_at: 'timestamptz',
    started_at: 'timestamptz', first_run_at: 'timestamptz', finished_at: 'timestamptz', dead_letter_at: 'timestamptz',
    dead_letter_reason: 'text', redrive_count: 'int4', last_error: 'bytea', retain_until: 'timestamptz', keep: 'bytea',
    progress: 'bytea', progress_at: 'timestamptz', batch_progress: 'bytea', batch_progress_at: 'timestamptz',
    attempts_truncated: 'int4', schedule_key: 'text', scheduled_for: 'timestamptz', cancel_reason: 'text', tags: '_text',
    context: 'bytea', codec: '_text', meta: 'bytea', ext: 'jsonb', missed_ticks: 'int4', snooze_count: 'int4',
    superseded: 'bool', updated_at: 'timestamptz',
  },
  attempts: {
    job_seq: 'int8', token: 'int8', namespace: 'text', queue: 'text', job_id: 'text', format_version: 'int4', attempt: 'int4',
    cycle: 'int4', worker_id: 'text', host: 'text', started_at: 'timestamptz', finished_at: 'timestamptz', duration_ms: 'int8',
    wait_ms: 'int8', batch_id: 'text', held_ms: 'int8', outcome: 'text', ended_by: 'text', error: 'bytea', reason: 'text',
    paused_ms: 'int8', last_renew_at: 'timestamptz',
  },
  queues: {
    namespace: 'text', queue: 'text', paused: 'bool', obliterating: 'bool', settings: 'jsonb', rev: 'int8', updated_at: 'timestamptz',
  },
  schedules: {
    namespace: 'text', queue: 'text', key: 'text', format_version: 'int4', rev: 'int8', kind: 'text', cron: 'text', tz: 'text',
    every_ms: 'int8', anchor_at: 'timestamptz', template_name: 'text', template_data: 'bytea', template_opts: 'jsonb',
    overlap: 'text', max_queued: 'int4', paused: 'bool', next_run_at: 'timestamptz', last_fired_for: 'timestamptz',
    last_job_id: 'text', queued_ticks: '_int8', run_count: 'int8', definition_hash: 'text', definition_version: 'int8',
    created_at: 'timestamptz', updated_at: 'timestamptz', missed: 'text', tolerance_ms: 'int8', catch_up: 'jsonb',
    start_at: 'timestamptz', end_at: 'timestamptz', limit: 'int4', ended_reason: 'text', ext: 'jsonb',
  },
  workers: {
    namespace: 'text', worker_id: 'text', queues: '_text', names: '_text', concurrency: 'int4', active_jobs: 'int4',
    status: 'text', sureq_version: 'text', format_version: 'int4', host: 'text', pid: 'int4', labels: 'jsonb',
    scheduler: 'bool', started_at: 'timestamptz', last_heartbeat_at: 'timestamptz', heartbeat_interval_ms: 'int8',
  },
  finals: {
    namespace: 'text', queue: 'text', id: 'text', token: 'int8', kind: 'text', seq: 'int8', outcome: 'jsonb', expires_at: 'timestamptz',
  },
  namespace_meta: {
    namespace: 'text', format_version: 'int4', min_readable: 'int4', max_readable: 'int4', created_by: 'text',
    last_raised_by: 'text', created_at: 'timestamptz', updated_at: 'timestamptz',
  },
};

describe('schema', () => {
  it('migrations: fresh database reaches latest version', async () => {
    const schema = schemaName();
    const report = await migrate({ pool, schema });
    expect(report).toMatchObject({ applied: [1], skipped: [], current: 1 });
    expect(await status({ pool, schema })).toEqual({ current: 1, latest: 1, pending: [], checksumOk: true });
    await verify({ pool, schema });
    expect(SHIPPED.map((m) => [m.version, m.name, m.additive, m.transactional])).toEqual([[1, 'initial', true, true]]);
  });

  it('migrations: migration 0001 creates the claim index', async () => {
    const schema = await migrated();
    const { rows } = await pool.query<{ indexname: string }>(`SELECT indexname FROM pg_indexes WHERE schemaname = $1`, [schema]);
    const names = rows.map((r) => r.indexname);
    for (const name of [...JOB_INDEXES, 'schedules_due', 'workers_heartbeat', 'finals_expiry']) expect(names).toContain(name);
    const fifo = await pool.query<{ indexdef: string }>(`SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND indexname = 'jobs_claim_fifo'`, [schema]);
    expect(fifo.rows[0]?.indexdef).toMatch(/\(namespace, queue, priority DESC, seq\) WHERE \(state = 'waiting'::text\)/);
  });

  it('migrations: superseded rows leave the indexes of live reads and stay in jobs_dead', async () => {
    const schema = await migrated();
    const { rows } = await pool.query<{ indexname: string; indexdef: string }>(
      `SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = $1 AND tablename = 'jobs'`,
      [schema],
    );
    const def = new Map(rows.map((r) => [r.indexname, r.indexdef]));
    for (const name of ['jobs_id_lookup', 'jobs_state', 'jobs_finished', 'jobs_retain']) expect(def.get(name)).toMatch(/NOT superseded/);
    // a superseded row is finished, so the claim, delayed, waiting and sweep indexes never hold one
    for (const name of ['jobs_id_holding', 'jobs_claim_fifo', 'jobs_claim_lifo', 'jobs_delayed', 'jobs_waiting_runat', 'jobs_sweep', 'jobs_singleton', 'jobs_dead', 'jobs_changed']) {
      expect(def.get(name)).not.toMatch(/superseded/);
    }
  });

  it('migrations: jobs_changed orders a queue by updated_at, then id', async () => {
    const schema = await migrated();
    const { rows } = await pool.query<{ indexdef: string }>(
      `SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND indexname = 'jobs_changed'`,
      [schema],
    );
    expect(rows[0]?.indexdef).toMatch(/\(namespace, queue, updated_at, id\)$/);
  });

  it('migrations: migration 0001 gives every store record field a column of the right type', async () => {
    const schema = await migrated();
    const { rows } = await pool.query<{ table_name: string; column_name: string; udt_name: string }>(
      `SELECT table_name, column_name, udt_name FROM information_schema.columns WHERE table_schema = $1 AND table_name <> 'sureq_migrations'`,
      [schema],
    );
    const found: Record<string, Record<string, string>> = {};
    for (const r of rows) (found[r.table_name] ??= {})[r.column_name] = r.udt_name;
    expect(found).toEqual(COLUMNS);
  });

  it('migrations: migration 0001 creates the three sequences with cache 1, seq_low descending from 0', async () => {
    const schema = await migrated();
    const { rows } = await pool.query<{ sequencename: string; start_value: string; increment_by: string; max_value: string; cache_size: string; cycle: boolean }>(
      `SELECT sequencename, start_value, increment_by, max_value, cache_size, cycle FROM pg_sequences WHERE schemaname = $1 ORDER BY sequencename`,
      [schema],
    );
    expect(rows.map((r) => [r.sequencename, r.start_value, r.increment_by, r.cache_size, r.cycle])).toEqual([
      ['seq_low', '0', '-1', '1', false],
      ['seq_next', '1', '1', '1', false],
      ['token_seq', '1', '1', '1', false],
    ]);
    expect(rows[0]?.max_value).toBe('0');
    const def = await pool.query<{ d: string }>(
      `SELECT pg_get_expr(adbin, adrelid) AS d FROM pg_attrdef a JOIN pg_attribute t ON t.attrelid = a.adrelid AND t.attnum = a.adnum
        WHERE a.adrelid = to_regclass(quote_ident($1::text) || '.jobs') AND t.attname = 'seq'`,
      [schema],
    );
    expect(def.rows[0]?.d).toMatch(/nextval\('.*seq_next'::regclass\)/);
  });

  it('migrations: migration 0001 sets the jobs storage parameters', async () => {
    const schema = await migrated();
    const { rows } = await pool.query<{ reloptions: string[] }>(
      `SELECT reloptions FROM pg_class WHERE oid = to_regclass(quote_ident($1::text) || '.jobs')`,
      [schema],
    );
    expect(rows[0]?.reloptions).toEqual(expect.arrayContaining(['fillfactor=80', 'autovacuum_vacuum_scale_factor=0.02']));
  });

  it('migrations: startup never issues DDL', async () => {
    const schema = await migrated();
    const own = new PostgresStore({ connectionString: url, schema, listen: false });
    const given = new PostgresStore({ pool, schema, listen: false });
    try {
      const { sql } = await recordSql(async () => {
        await own.open();
        await own.now();
        await given.open();
        await given.now();
      });
      expect(sql.length).toBeGreaterThan(0);
      expect(sql.filter((s) => DDL.test(s))).toEqual([]);
    } finally {
      await own.close();
      await given.close();
    }
  });

  it('migrations: runtime role without DDL rights runs a full queue workload', async () => {
    const schema = await migrated();
    const role = `sq_rt_${randomBytes(4).toString('hex')}`;
    const password = randomBytes(12).toString('hex');
    const s = `"${schema}"`;
    await pool.query(`CREATE ROLE ${role} LOGIN PASSWORD '${password}'`);
    let store: PostgresStore | undefined;
    let client: pg.Client | undefined;
    try {
      // The documented runtime grants, and nothing else.
      await pool.query(`GRANT USAGE ON SCHEMA ${s} TO ${role}`);
      await pool.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${s} TO ${role}`);
      await pool.query(`GRANT USAGE ON ALL SEQUENCES IN SCHEMA ${s} TO ${role}`);
      const parsed = new URL(url);
      parsed.username = role;
      parsed.password = password;
      const roleUrl = parsed.toString();

      store = new PostgresStore({ connectionString: roleUrl, schema });
      await store.open();
      expect(typeof (await store.now())).toBe('number');

      client = new pg.Client({ connectionString: roleUrl });
      await client.connect();
      const c = client;
      const t = 'clock_timestamp()';
      const job = await c.query<{ seq: string }>(
        `INSERT INTO ${s}.jobs (namespace, queue, id, format_version, data, state, run_at, attempt, max_attempts, crash_count, created_at, updated_at)
         VALUES ('n', 'q', 'a', 1, '\\x00'::bytea, 'waiting', ${t}, 0, 3, 0, ${t}, ${t}) RETURNING seq`,
      );
      const seq = job.rows[0]?.seq;
      const token = (await c.query<{ v: string }>(`SELECT nextval('${s}.token_seq') AS v`)).rows[0]?.v;
      await c.query(`SELECT nextval('${s}.seq_low')`);
      await c.query(`UPDATE ${s}.jobs SET state = 'active', token = $2, rev = rev + 1 WHERE seq = $1`, [seq, token]);
      await c.query(
        `INSERT INTO ${s}.attempts (job_seq, token, namespace, queue, job_id, format_version, attempt, cycle, worker_id, started_at, wait_ms, outcome, last_renew_at)
         VALUES ($1, $2, 'n', 'q', 'a', 1, 1, 0, 'w', ${t}, 0, 'running', ${t})`,
        [seq, token],
      );
      await c.query(`INSERT INTO ${s}.queues (namespace, queue, rev, updated_at) VALUES ('n', 'q', 1, ${t}) ON CONFLICT DO NOTHING`);
      await c.query(
        `INSERT INTO ${s}.schedules (namespace, queue, key, format_version, rev, kind, every_ms, template_data, template_opts, overlap, max_queued,
           paused, next_run_at, queued_ticks, run_count, definition_hash, definition_version, created_at, updated_at)
         VALUES ('n', 'q', 'k', 1, 1, 'every', 1000, '\\x00'::bytea, '{}', 'skip', 1, false, ${t}, '{}', 0, 'h', 0, ${t}, ${t})`,
      );
      await c.query(
        `INSERT INTO ${s}.workers (namespace, worker_id, queues, concurrency, active_jobs, status, sureq_version, format_version, host, labels,
           scheduler, started_at, last_heartbeat_at, heartbeat_interval_ms)
         VALUES ('n', 'w', '{q}', 1, 0, 'running', 'v', 1, 'h', '{}', false, ${t}, ${t}, 1000)`,
      );
      await c.query(`INSERT INTO ${s}.finals (namespace, queue, id, token, kind, seq, outcome, expires_at) VALUES ('n', 'q', 'a', $1, 'complete', $2, '{}', ${t})`, [token, seq]);
      await c.query(
        `INSERT INTO ${s}.namespace_meta (namespace, format_version, min_readable, max_readable, created_by, last_raised_by, created_at, updated_at)
         VALUES ('n', 1, 1, 1, 'v', 'v', ${t}, ${t})`,
      );
      await c.query(`UPDATE ${s}.jobs SET state = 'completed', finished_at = ${t} WHERE seq = $1`, [seq]);
      for (const table of ['finals', 'namespace_meta', 'workers', 'schedules', 'queues', 'jobs']) {
        expect((await c.query(`SELECT count(*)::int AS n FROM ${s}.${table}`)).rows[0]).toEqual({ n: 1 });
        await c.query(`DELETE FROM ${s}.${table}`);
      }
      expect((await c.query(`SELECT count(*)::int AS n FROM ${s}.attempts`)).rows[0]).toEqual({ n: 0 });
      // A whole queue workload as that role: add, a worker that runs every job to completion, and wake-ups.
      const sc = { namespace: 'rt', queue: 'work' };
      let wakes = 0;
      const off = await store.subscribe(sc, () => void wakes++);
      const queue = new Queue<{ n: number }>(sc.queue, { store, namespace: sc.namespace, logger: false });
      try {
        let done = 0;
        const worker = queue.process(async (job) => ({ twice: job.data.n * 2 }), { concurrency: 2 });
        worker.on('completed', () => void done++);
        await queue.addBulk([1, 2, 3].map((n) => ({ data: { n } })));
        const until = Date.now() + 20_000;
        while ((done < 3 || wakes === 0) && Date.now() < until) await new Promise((r) => setTimeout(r, 20));
        expect(done).toBe(3);
        expect(wakes).toBeGreaterThan(0);
        expect((await queue.getCounts()).completed).toBe(3);
      } finally {
        await queue.close();
        await off();
      }
      const ddl = await c.query(`CREATE TABLE ${s}.not_allowed (x int)`).then(() => undefined, (e: { code?: string }) => e.code);
      expect(ddl).toBe('42501');
    } finally {
      await client?.end().catch(() => {});
      await store?.close();
      await dropSchema(url, schema);
      made.splice(made.indexOf(schema), 1);
      await pool.query(`DROP ROLE IF EXISTS ${role}`);
    }
  });
});
