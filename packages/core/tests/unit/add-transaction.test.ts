import { afterEach, describe, expect, it, vi } from 'vitest';
import { BulkAddError, CapabilityError, DuplicateJobError, InvalidOptionError, StoreUnavailableError } from '../../src/errors/catalog.js';
import type { MetricsSnapshot } from '../../src/metrics/catalogue.js';
import { Producer } from '../../src/producer.js';
import { Queue } from '../../src/queue/queue.js';
import type { QueueOptions } from '../../src/queue/options.js';
import { defineCapabilities } from '../../src/store/capabilities.js';
import { clientFor } from '../../src/store/client.js';
import type { AddOutcome, NewJob, Scope, Store } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import type { SqlExecutor } from '../../src/store/sql-executor.js';
import { useFakeTime } from '../helpers/fake-time.js';
import { silent } from '../helpers/harness.js';
import { outageStore } from '../helpers/outage.js';

type AddOpts = { atomic?: boolean; transaction?: SqlExecutor } | undefined;

/** A memory store that declares `externalTransaction`; its `add` records the options, drops the handle and delegates. */
class TxStore extends MemoryStore {
  override readonly capabilities = defineCapabilities({ ...new MemoryStore().capabilities, externalTransaction: true });
  seen: AddOpts[] = [];
  failWith: unknown;
  override async add(scope: Scope, jobs: NewJob[], opts?: AddOpts): Promise<AddOutcome[]> {
    this.seen.push(opts);
    if (this.failWith !== undefined) throw this.failWith;
    const { transaction: _t, ...rest } = opts ?? {};
    return super.add(scope, jobs, rest);
  }
}

const fake: SqlExecutor = { query: () => Promise.resolve({ rows: [], rowCount: 0 }) };
const open: Array<{ close(o?: { timeoutMs?: number }): Promise<void> }> = [];
const track = <T extends { close(o?: { timeoutMs?: number }): Promise<void> }>(x: T): T => (open.push(x), x);
const queue = (store: Store, opts: QueueOptions = {}) => track(new Queue('q', { store, logger: silent, ...opts }));

afterEach(async () => {
  await Promise.all(open.splice(0).map((x) => x.close({ timeoutMs: 100 })));
  vi.useRealTimers();
});

const addedTotal = (snap: MetricsSnapshot): number =>
  snap.samples.filter((s) => s.name === 'sureq_jobs_added_total').reduce((n, s) => n + ('value' in s ? s.value : 0), 0);

/** The issue paths of an InvalidOptionError. */
const paths = (e: unknown): string[] => {
  expect(e).toBeInstanceOf(InvalidOptionError);
  return (e as InvalidOptionError).issues.map((i) => i.path);
};

describe('add with a caller transaction', () => {
  it('txenqueue: unsupported store throws CapabilityError and writes nothing', async () => {
    const store = new MemoryStore();
    const q = queue(store);
    const add = vi.spyOn(store, 'add');
    const now = vi.spyOn(store, 'now');
    await expect(q.add(1, { transaction: fake })).rejects.toMatchObject({ constructor: CapabilityError, capability: 'externalTransaction' });
    await expect(q.addBulk([{ data: 1 }, { data: 2 }], { transaction: fake })).rejects.toMatchObject({ constructor: CapabilityError, capability: 'externalTransaction' });
    expect(add).not.toHaveBeenCalled();
    expect(now).not.toHaveBeenCalled();
  });

  it('txenqueue: validation runs before store call', async () => {
    const store = new MemoryStore();
    const q = queue(store);
    const add = vi.spyOn(store, 'add');
    const e = await q.add(1, { transaction: fake, priority: 1.5 }).catch((x: unknown) => x);
    expect(e).toBeInstanceOf(InvalidOptionError);
    for (const bad of [42, {}, { query: 'x' }]) {
      expect(paths(await q.add(1, { transaction: bad as SqlExecutor }).catch((x: unknown) => x))).toEqual(['transaction']);
      expect(paths(await q.addBulk([{ data: 1 }], { transaction: bad as SqlExecutor }).catch((x: unknown) => x))).toEqual(['transaction']);
    }
    expect(add).not.toHaveBeenCalled();
  });

  it('txenqueue: transaction undefined means not given', async () => {
    const q = queue(new MemoryStore());
    await expect(q.add(1, { transaction: undefined })).resolves.toMatchObject({ added: true });
    await expect(q.addBulk([{ data: 1 }], { transaction: undefined })).resolves.toMatchObject([{ ok: true, added: true }]);
  });

  it('txenqueue: an empty addBulk with a transaction on an unsupported store throws CapabilityError', async () => {
    const store = new MemoryStore();
    const q = queue(store);
    await expect(q.addBulk([], { transaction: fake })).rejects.toMatchObject({ constructor: CapabilityError, capability: 'externalTransaction' });
    // the handle's shape is checked first
    expect(paths(await q.addBulk([], { transaction: {} as SqlExecutor }).catch((x: unknown) => x))).toEqual(['transaction']);
    await expect(queue(new TxStore()).addBulk([], { transaction: fake })).resolves.toEqual([]);
  });

  it('txenqueue: a merge function is refused with a transaction', async () => {
    const store = new TxStore();
    const q = queue(store);
    const e1 = await q.add(1, { transaction: fake, onDuplicate: (a) => a }).catch((x: unknown) => x);
    expect(paths(e1)).toEqual(['onDuplicate']);
    const q2 = track(new Queue('q2', { store, logger: silent, onDuplicate: (a: unknown) => a }));
    const e2 = await q2.add(1, { transaction: fake }).catch((x: unknown) => x);
    expect(paths(e2)).toEqual(['onDuplicate']);
    const e3 = await q2.addBulk([{ data: 1 }], { transaction: fake }).catch((x: unknown) => x);
    expect(paths(e3)).toEqual(['onDuplicate']);
    expect(store.seen).toEqual([]);
  });

  it('txenqueue: an addBulk item may not carry a transaction', async () => {
    const store = new TxStore();
    const q = queue(store);
    const items = [{ data: 1 }, { data: 2, opts: { transaction: fake } }];
    expect(paths(await q.addBulk(items).catch((x: unknown) => x))).toEqual(['items[1].opts.transaction']);
    expect(paths(await q.addBulk(items, { transaction: fake }).catch((x: unknown) => x))).toEqual(['items[1].opts.transaction']);
    expect(store.seen).toEqual([]);
  });

  it('txenqueue: no local event is emitted add time', async () => {
    const store = new TxStore();
    const q = queue(store);
    const events: string[] = [];
    q.on('added', () => events.push('added'));
    q.on('duplicate', () => events.push('duplicate'));
    const before = addedTotal(await q.metrics());
    const first = await q.add(1, { id: 'a', transaction: fake });
    const second = await q.add(2, { id: 'a', onDuplicate: 'ignore', transaction: fake });
    expect(first).toMatchObject({ added: true, job: { id: 'a' } });
    expect(second).toMatchObject({ added: false, duplicate: { action: 'ignored', by: 'id', existingState: 'waiting' } });
    const bulk = await q.addBulk([{ data: 3 }], { transaction: fake });
    expect(bulk).toMatchObject([{ ok: true, added: true }]);
    expect(events).toEqual([]);
    expect(addedTotal(await q.metrics())).toBe(before);
    expect(store.seen.map((o) => o?.transaction)).toEqual([fake, fake, fake]);
  });

  it('txenqueue: the job and the filter never see the handle', async () => {
    const store = new TxStore();
    const seenOpts: object[] = [];
    const q = queue(store, { filter: (_d, ctx) => (seenOpts.push(ctx.opts), true) });
    await q.add(1, { id: 'a', transaction: fake });
    expect(seenOpts).toHaveLength(1);
    expect('transaction' in seenOpts[0]!).toBe(false);
    expect(JSON.stringify(store.dump().jobs)).not.toContain('query');
  });

  it('txenqueue: a rejected duplicate still throws DuplicateJobError', async () => {
    const store = new TxStore();
    const q = queue(store);
    await q.add(1, { id: 'a', transaction: fake });
    await expect(q.add(2, { id: 'a', onDuplicate: 'reject', transaction: fake })).rejects.toBeInstanceOf(DuplicateJobError);
  });

  it('txenqueue: the outage gate neither holds nor resends it', async () => {
    useFakeTime();
    const inner = new TxStore();
    const { store, ctl } = outageStore(inner);
    clientFor(store).configure({ initialDelayMs: 100, maxDelayMs: 100, factor: 2, jitter: 0, random: () => 0.5 });
    const q = queue(store, { onDisconnected: 'wait' });
    await q.ready();
    inner.failWith = new StoreUnavailableError('response lost', { operation: 'add', retryable: true, outcomeUnknown: true });
    const e = await q.add(1, { id: 'x', transaction: fake }).catch((x: unknown) => x);
    expect(e).toBeInstanceOf(StoreUnavailableError);
    expect(e).toMatchObject({ outcomeUnknown: false, jobIds: ['x'] });
    expect(inner.seen).toHaveLength(1);
    expect(q.connectionState).toBe('connected');
    inner.failWith = undefined;
    // a plain add during an outage is held, as before
    ctl.down = true;
    await q.getCounts().catch(() => {});
    expect(q.connectionState).toBe('reconnecting');
    let settled = false;
    const p = q.add(2).finally(() => (settled = true));
    await vi.advanceTimersByTimeAsync(50);
    expect(settled).toBe(false);
    ctl.down = false;
    await vi.advanceTimersByTimeAsync(200);
    await expect(p).resolves.toMatchObject({ added: true });
  });

  it('txenqueue: addBulk atomic passes atomic and the handle', async () => {
    const store = new TxStore();
    const q = queue(store);
    const out = await q.addBulk([{ data: 1 }, { data: 2 }], { atomic: true, transaction: fake });
    expect(out).toMatchObject([{ ok: true, added: true }, { ok: true, added: true }]);
    expect(store.seen).toHaveLength(1);
    expect(store.seen[0]!.atomic).toBe(true);
    expect(store.seen[0]!.transaction).toBe(fake);
  });

  it('txenqueue: an atomic rejection throws BulkAddError', async () => {
    const store = new TxStore();
    const q = queue(store);
    await q.add(0, { id: 'a' });
    const e = await q.addBulk([{ data: 1, opts: { id: 'b' } }, { data: 2, opts: { id: 'a', onDuplicate: 'reject' } }], { atomic: true, transaction: fake })
      .catch((x: unknown) => x);
    expect(e).toBeInstanceOf(BulkAddError);
    expect(e).toMatchObject({ index: 1 });
    expect(await q.getJob('b')).toBeNull();
  });

  it('txenqueue: a producer accepts transaction', async () => {
    const store = new MemoryStore();
    const p = track(new Producer('q', { store, logger: silent }));
    const add = vi.spyOn(store, 'add');
    await expect(p.add(1, { transaction: fake })).rejects.toMatchObject({ constructor: CapabilityError, capability: 'externalTransaction' });
    expect(add).not.toHaveBeenCalled();
    const txStore = new TxStore();
    const p2 = track(new Producer('q', { store: txStore, logger: silent }));
    await expect(p2.add(1, { transaction: fake })).resolves.toMatchObject({ added: true });
    expect(txStore.seen[0]!.transaction).toBe(fake);
  });
});
