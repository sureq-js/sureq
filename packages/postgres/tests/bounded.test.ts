import { afterEach, describe, expect, it, vi } from 'vitest';
import pg from 'pg';
import { CONNECT_TIMEOUT_MS, END_GRACE_MS, createPool, lease } from '../src/connection.js';
import { endClient, listenerConfig } from '../src/notify.js';
import { resolveOptions } from '../src/options.js';

// Waits on a peer that never answers stay bounded. No database: nothing here reaches a server.

afterEach(() => {
  vi.restoreAllMocks();
});

describe('endClient', () => {
  it('destroys the socket once the grace period passes when end() never resolves', async () => {
    const destroy = vi.fn();
    const client = { end: () => new Promise<void>(() => {}), connection: { stream: { destroy } } } as unknown as pg.Client;
    const started = Date.now();
    await endClient(client, 50);
    expect(Date.now() - started).toBeLessThan(1_000);
    expect(destroy).toHaveBeenCalledOnce();
  });

  it('waits END_GRACE_MS by default', async () => {
    const destroy = vi.fn();
    const client = { end: () => new Promise<void>(() => {}), connection: { stream: { destroy } } } as unknown as pg.Client;
    const started = Date.now();
    await endClient(client);
    const took = Date.now() - started;
    expect(took).toBeGreaterThanOrEqual(END_GRACE_MS - 50);
    expect(took).toBeLessThan(END_GRACE_MS + 1_000);
    expect(destroy).toHaveBeenCalledOnce();
  });

  it('returns at once, without destroying, when end() settles; a failing end() or destroy() is swallowed', async () => {
    const destroy = vi.fn();
    await endClient({ end: () => Promise.resolve(), connection: { stream: { destroy } } } as unknown as pg.Client, 5_000);
    await endClient({ end: () => Promise.reject(new Error('gone')), connection: { stream: { destroy } } } as unknown as pg.Client, 5_000);
    expect(destroy).not.toHaveBeenCalled();
    const throwing = () => {
      throw new Error('cannot');
    };
    await expect(endClient({ end: () => new Promise<void>(() => {}), connection: { stream: { destroy: throwing } } } as unknown as pg.Client, 10)).resolves.toBeUndefined();
    await expect(endClient({ end: () => new Promise<void>(() => {}) } as unknown as pg.Client, 10)).resolves.toBeUndefined();
  });
});

describe('listenerConfig', () => {
  it('turns keep-alive on with a 10 s delay and bounds the connect, after any settings given', () => {
    expect(listenerConfig({ connectionString: 'postgres://x' })).toMatchObject({
      connectionString: 'postgres://x', keepAlive: true, keepAliveInitialDelayMillis: 10_000, connectionTimeoutMillis: 10_000,
    });
    // settings copied from a given pool cannot turn them off
    expect(listenerConfig({ keepAlive: false, keepAliveInitialDelayMillis: 0, connectionTimeoutMillis: 0 })).toMatchObject({
      keepAlive: true, keepAliveInitialDelayMillis: 10_000, connectionTimeoutMillis: 10_000,
    });
    // a positive value given is kept
    expect(listenerConfig({ keepAliveInitialDelayMillis: 3_000, connectionTimeoutMillis: 2_000, application_name: 'app' })).toMatchObject({
      keepAlive: true, keepAliveInitialDelayMillis: 3_000, connectionTimeoutMillis: 2_000, application_name: 'app',
    });
  });
});

describe('connect timeout', () => {
  it('the pool the store owns bounds a connect', async () => {
    const pool = createPool({ ...resolveOptions({ connectionString: 'postgres://127.0.0.1:1/x' }), connectionString: 'postgres://127.0.0.1:1/x' });
    try {
      expect((pool as unknown as { options: pg.PoolConfig }).options.connectionTimeoutMillis).toBe(CONNECT_TIMEOUT_MS);
    } finally {
      await pool.end();
    }
    expect(CONNECT_TIMEOUT_MS).toBe(10_000);
  });

  it('the connection lease opens for a connection string bounds a connect', async () => {
    let seen: number | undefined;
    vi.spyOn(pg.Client.prototype, 'connect').mockImplementation(function (this: pg.Client) {
      seen = (this as unknown as { _connectionTimeoutMillis: number })._connectionTimeoutMillis;
      return Promise.reject(new Error('not connecting in this test'));
    } as never);
    await expect(lease({ connectionString: 'postgres://127.0.0.1:1/x' })).rejects.toThrow('not connecting in this test');
    expect(seen).toBe(CONNECT_TIMEOUT_MS);
  });

  it('a pool the caller gives keeps its own settings', async () => {
    const pool = new pg.Pool({ connectionString: 'postgres://127.0.0.1:1/x' });
    const connect = vi.spyOn(pool, 'connect').mockImplementation((() => Promise.reject(new Error('no'))) as never);
    await expect(lease({ pool })).rejects.toThrow('no');
    expect(connect).toHaveBeenCalledOnce();
    expect((pool as unknown as { options: pg.PoolConfig }).options.connectionTimeoutMillis).toBeUndefined();
    await pool.end();
  });
});
