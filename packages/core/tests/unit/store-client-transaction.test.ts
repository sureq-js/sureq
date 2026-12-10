import { afterEach, describe, expect, it, vi } from 'vitest';
import { StoreError, StoreUnavailableError } from '../../src/errors/catalog.js';
import { RECONNECT_DEFAULTS, clientFor, type ConnectionEvent } from '../../src/store/client.js';
import type { AddOutcome, NewJob, Scope } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import type { SqlExecutor } from '../../src/store/sql-executor.js';
import { SCOPE, newJob } from '../helpers/store.js';

type AddOpts = { atomic?: boolean; transaction?: SqlExecutor } | undefined;

/** A store that declares `externalTransaction`, records the options `add` receives and can hang or throw. */
class TxStore extends MemoryStore {
  override readonly capabilities = { ...new MemoryStore().capabilities, externalTransaction: true };
  seen: AddOpts[] = [];
  delayMs = 0;
  failWith: unknown;
  opened = 0;
  override async open(opts?: Parameters<MemoryStore['open']>[0]): Promise<void> {
    this.opened++;
    return super.open(opts);
  }
  override async add(scope: Scope, jobs: NewJob[], opts?: AddOpts): Promise<AddOutcome[]> {
    this.seen.push(opts);
    if (this.failWith !== undefined) throw this.failWith;
    if (this.delayMs > 0) await new Promise((r) => setTimeout(r, this.delayMs));
    const { transaction: _t, ...rest } = opts ?? {};
    return super.add(scope, jobs, rest);
  }
}

const handle: SqlExecutor = { query: () => Promise.resolve({ rows: [], rowCount: 0 }) };
const job = (id: string): NewJob => newJob({ id });

afterEach(() => vi.useRealTimers());

describe('StoreClient.addInTransaction', () => {
  it('transaction add: passes the handle to the store by identity', async () => {
    const store = new TxStore();
    const c = clientFor(store);
    await c.addInTransaction(SCOPE, [job('a')], { atomic: true, transaction: handle });
    expect(store.seen[0]!.transaction).toBe(handle);
    expect(store.seen[0]!.atomic).toBe(true);
  });

  it('transaction add: has no call deadline', async () => {
    vi.useFakeTimers();
    const store = new TxStore();
    store.delayMs = 200;
    const c = clientFor(store);
    c.configure({ ...RECONNECT_DEFAULTS }, 50);
    const p = c.addInTransaction(SCOPE, [job('a')], { transaction: handle });
    await vi.advanceTimersByTimeAsync(300);
    await expect(p).resolves.toHaveLength(1);
  });

  it('transaction add: a failure never starts an outage', async () => {
    const store = new TxStore();
    const err = new StoreUnavailableError('down', { operation: 'add', retryable: true, outcomeUnknown: false });
    store.failWith = err;
    const c = clientFor(store);
    c.attach();
    const events: ConnectionEvent[] = [];
    c.onConnection((e) => events.push(e));
    await expect(c.addInTransaction(SCOPE, [job('a')], { transaction: handle })).rejects.toBe(err);
    expect(events).toEqual([]);
    expect(c.state).toBe('connected');
  });

  it('transaction add: a foreign error is wrapped', async () => {
    const store = new TxStore();
    const cause = new Error('x');
    store.failWith = cause;
    const c = clientFor(store);
    const e = (await c.addInTransaction(SCOPE, [job('a')], { transaction: handle }).catch((x: unknown) => x)) as StoreError;
    expect(e).toBeInstanceOf(StoreError);
    expect(e.cause).toBe(cause);
    expect(e.outcomeUnknown).toBe(false);
  });

  it('transaction add: waits for open and the format check', async () => {
    const store = new TxStore();
    const c = clientFor(store);
    expect(store.opened).toBe(0);
    await c.addInTransaction(SCOPE, [job('a')], { transaction: handle });
    expect(store.opened).toBe(1);
    expect(c.formatOf(SCOPE.namespace)).not.toBeNull();
  });

  it('transaction add: an unavailable error with an unknown outcome is rebuilt with a known one', async () => {
    const store = new TxStore();
    const cause = new Error('c');
    store.failWith = new StoreUnavailableError('x', { operation: 'add', retryable: true, outcomeUnknown: true, cause, details: { extra: 1 } });
    const c = clientFor(store);
    const e = (await c.addInTransaction(SCOPE, [job('a')], { transaction: handle }).catch((x: unknown) => x)) as StoreUnavailableError;
    expect(e).toBeInstanceOf(StoreUnavailableError);
    expect(e.outcomeUnknown).toBe(false);
    expect(e.cause).toBe(cause);
    expect(e.retryable).toBe(true);
    expect(e.message).toBe('x');
    expect(e.details).toMatchObject({ extra: 1, operation: 'add', outcomeUnknown: false });
  });

  it('transaction add: a plain store error with an unknown outcome is rebuilt with a known one', async () => {
    const store = new TxStore();
    const cause = new Error('c');
    store.failWith = new StoreError('y', { operation: 'add', retryable: false, outcomeUnknown: true, cause, jobIds: ['a'] });
    const c = clientFor(store);
    const e = (await c.addInTransaction(SCOPE, [job('a')], { transaction: handle }).catch((x: unknown) => x)) as StoreError;
    expect(e).toBeInstanceOf(StoreError);
    expect(e).not.toBeInstanceOf(StoreUnavailableError);
    expect(e).toMatchObject({ outcomeUnknown: false, retryable: false, cause, jobIds: ['a'] });
    expect(e.details?.['outcomeUnknown']).toBe(false);
  });
});
