import { randomBytes, randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import pg from 'pg';
import { Queue } from '@sureq/core';
import type { ClusterEvent } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/index.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

// A store run under a role granted exactly the runtime-role script of the permissions page. The script is read from
// the page's one sql block, so the page and this test cannot drift apart.

const PAGE = new URL('../../../user-docs/04-stores/05-postgres-migrations-and-permissions.md', import.meta.url);

/** The page's only sql block, with its placeholder names replaced by this run's. */
function grantScript(names: { schema: string; role: string; migrator: string }): string {
  const blocks = [...readFileSync(PAGE, 'utf8').matchAll(/^```sql\r?\n([\s\S]*?)^```\r?$/gm)].map((m) => m[1]!);
  expect(blocks).toHaveLength(1);
  return blocks[0]!
    .replace(/\bsureq_app\b/g, `"${names.role}"`)
    .replace(/\bsureq_migrator\b/g, `"${names.migrator}"`)
    .replace(/\bsureq\b/g, `"${names.schema}"`);
}

let url: string;
let roleUrl: string;
let schema: string;
let role: string;
let admin: pg.Pool;
const stores: PostgresStore[] = [];
const queues: { close(): Promise<void> }[] = [];
const clients: pg.Client[] = [];

beforeAll(async () => {
  url = await pgUrl();
  schema = freshSchema('role');
  role = `sq_runtime_${randomBytes(4).toString('hex')}`;
  const password = randomBytes(12).toString('hex');
  admin = new pg.Pool({ connectionString: url, max: 2 });
  await migrate({ pool: admin, schema });
  await admin.query(`CREATE ROLE "${role}" LOGIN PASSWORD '${password}'`);
  const migrator = (await admin.query<{ u: string }>('SELECT current_user AS u')).rows[0]!.u;
  await admin.query(grantScript({ schema, role, migrator }));
  const u = new URL(url);
  u.username = role;
  u.password = password;
  roleUrl = u.toString();
});

afterAll(async () => {
  try {
    await Promise.all(queues.map((q) => q.close()));
    await Promise.all(stores.map((s) => s.close()));
    await Promise.all(clients.map((c) => c.end().catch(() => {})));
    await dropSchema(url, schema);
    await admin.query(`DROP OWNED BY "${role}"`);
    await admin.query(`DROP ROLE "${role}"`);
  } finally {
    await admin.end();
  }
});

/** A queue on a store that connects as the runtime role, with the store's defaults (listening on). */
function queueAsRole(namespace: string): { queue: Queue<{ n: number }>; store: PostgresStore } {
  const store = new PostgresStore({ connectionString: roleUrl, schema });
  stores.push(store);
  const queue = new Queue<{ n: number }>('q', { store, namespace, logger: false, events: { pollIntervalMs: 250 } });
  queues.push(queue);
  return { queue, store };
}

async function clientAsRole(): Promise<pg.Client> {
  const c = new pg.Client({ connectionString: roleUrl });
  c.on('error', () => {});
  clients.push(c);
  await c.connect();
  return c;
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

async function eventually(check: () => boolean, ms = 15_000): Promise<boolean> {
  const end = Date.now() + ms;
  while (!check()) {
    if (Date.now() > end) return false;
    await sleep(20);
  }
  return true;
}

describe('runtime role', () => {
  it('runtime role: the store adds, claims, completes, fires a schedule, adds in a transaction and reads the change feed', async () => {
    const namespace = `ns-${randomUUID()}`;
    const { queue, store } = queueAsRole(namespace);
    const heard: ClusterEvent[] = [];
    queue.cluster.on('*', (e) => void heard.push(e));
    const ran: string[] = [];
    queue.process(async (job) => {
      ran.push(job.id);
      return job.data.n * 2;
    });
    await queue.ready();
    expect(await eventually(() => queue.cluster.status().connected)).toBe(true);
    // pushed over LISTEN/NOTIFY, not polled
    expect(queue.cluster.status().mode).toBe('notify');

    // add, claim and complete
    const { job } = await queue.add({ n: 21 });
    expect(await job.finished({ timeoutMs: 15_000 })).toBe(42);
    expect(await eventually(() => heard.some((e) => e.jobId === job.id && e.event === 'completed'))).toBe(true);

    // a schedule fire
    await queue.upsertSchedule('tick', { every: '1s', template: { data: { n: 1 } } });
    expect(await eventually(() => ran.some((id) => id.startsWith('sched:tick:')), 20_000)).toBe(true);
    await queue.deleteSchedule('tick');

    // an add in the caller's transaction, on a client logged in as the role
    const c = await clientAsRole();
    await c.query('BEGIN');
    const { job: txJob } = await queue.add({ n: 5 }, { id: `tx-${randomUUID()}`, transaction: c });
    await c.query('COMMIT');
    expect(await txJob.finished({ timeoutMs: 15_000 })).toBe(10);

    // the change feed
    const page = await store.changedSince!({ namespace, queue: 'q' }, { cursor: null, limit: 1000, lookbackMs: 600_000 });
    expect(page.expired).toBe(false);
    if (page.expired) return;
    const ids = page.changes.map((ch) => ch.jobId);
    expect(ids).toEqual(expect.arrayContaining([job.id, txJob.id]));
  });

  it('runtime role: a transactional add after SET ROLE on a client of another role', async () => {
    const namespace = `ns-${randomUUID()}`;
    const { queue } = queueAsRole(namespace);
    queue.process(async (job) => job.data.n + 1);
    const c = new pg.Client({ connectionString: url });
    c.on('error', () => {});
    clients.push(c);
    await c.connect();
    await c.query('BEGIN');
    await c.query(`SET LOCAL ROLE "${role}"`);
    const { job } = await queue.add({ n: 1 }, { id: `setrole-${randomUUID()}`, transaction: c });
    await c.query('COMMIT');
    expect(await job.finished({ timeoutMs: 15_000 })).toBe(2);
  });

  it('runtime role: tables and sequences a later migration creates are covered by the default privileges', async () => {
    await admin.query(`CREATE TABLE "${schema}".later_table (id bigserial PRIMARY KEY, v text)`);
    const c = await clientAsRole();
    await c.query(`INSERT INTO "${schema}".later_table (v) VALUES ('x')`);
    const { rows } = await c.query<{ n: string }>(`SELECT count(*) AS n FROM "${schema}".later_table`);
    expect(rows[0]!.n).toBe('1');
  });

  it('runtime role: cannot create a table in the schema', async () => {
    const c = await clientAsRole();
    const err = await c.query(`CREATE TABLE "${schema}".not_allowed (id int)`).catch((e: unknown) => e);
    expect((err as { code?: string }).code).toBe('42501');
  });
});
