import { describe, expect, it } from 'vitest';
import { InvalidOptionError, StoreError, StoreUnavailableError } from '@sureq/core';
import { quoteIdent } from '../src/sql/ident.js';
import { mapPgError } from '../src/errors.js';
import { dropSchema, freshSchema } from './helpers/pg.js';

describe('quoteIdent', () => {
  it('quotes, doubles inner quotes and keeps case', () => {
    expect(quoteIdent('sureq')).toBe('"sureq"');
    expect(quoteIdent('Sureq-Test')).toBe('"Sureq-Test"');
    expect(quoteIdent('a"b')).toBe('"a""b"');
    expect(quoteIdent('x'.repeat(63))).toBe(`"${'x'.repeat(63)}"`);
  });
  it('rejects empty, over 63 bytes (not characters) and NUL', () => {
    expect(() => quoteIdent('')).toThrow(InvalidOptionError);
    expect(() => quoteIdent('x'.repeat(64))).toThrow(InvalidOptionError);
    expect(() => quoteIdent('é'.repeat(32))).toThrow(InvalidOptionError);
    expect(() => quoteIdent('a\0b')).toThrow(InvalidOptionError);
  });
});

describe('mapPgError', () => {
  const pgError = (code: string, extra: Record<string, unknown> = {}) =>
    Object.assign(new globalThis.Error('syntax error near SELECT secret FROM x'), { code, ...extra });

  it('maps shutdown, connection-class and socket errors to StoreUnavailableError with outcomeUnknown = sent', () => {
    for (const code of ['57P01', '08006', '08003']) {
      const e = mapPgError(pgError(code), 'claim', true);
      expect(e).toBeInstanceOf(StoreUnavailableError);
      expect((e as StoreUnavailableError).outcomeUnknown).toBe(true);
    }
    const sock = mapPgError(pgError('ECONNRESET'), 'claim', false);
    expect(sock).toBeInstanceOf(StoreUnavailableError);
    expect((sock as StoreUnavailableError).outcomeUnknown).toBe(false);
  });
  it('maps a server starting up, crash-restarting or out of connections to a retryable StoreUnavailableError', () => {
    // 57P03: a restart or managed failover; 57P02: crash recovery; 53300: too many connections
    for (const code of ['57P02', '57P03', '53300']) {
      const e = mapPgError(pgError(code), 'fail', true);
      expect(e).toBeInstanceOf(StoreUnavailableError);
      expect((e as StoreUnavailableError).retryable).toBe(true);
    }
    expect(mapPgError(pgError('57014'), 'fail', true)).not.toBeInstanceOf(StoreUnavailableError);
  });
  it('maps a pooler refusing the connection settings to a non-retryable StoreError that names the pool option', () => {
    // PgBouncer's two messages for a startup parameter it does not know, top-level or inside `options`
    for (const message of ['unsupported startup parameter: statement_timeout', 'unsupported startup parameter in options: default_transaction_isolation']) {
      const e = mapPgError(Object.assign(new globalThis.Error(message), { code: '08P01' }), 'open', false);
      expect(e).not.toBeInstanceOf(StoreUnavailableError);
      expect(e).toBeInstanceOf(StoreError);
      expect((e as StoreError).retryable).toBe(false);
      expect(e.message).toMatch(/`pool`/);
      expect(e.message).not.toMatch(/statement_timeout|default_transaction_isolation/);
    }
    // the same code for a lost server stays retryable
    expect(mapPgError(Object.assign(new globalThis.Error('server conn crashed?'), { code: '08P01' }), 'open', false)).toBeInstanceOf(StoreUnavailableError);
  });
  it('maps node-pg codeless connection-loss errors to StoreUnavailableError', () => {
    const messages = [
      'Connection terminated',
      'Connection terminated unexpectedly',
      'Connection terminated due to connection timeout',
      'timeout expired',
      'timeout exceeded when trying to connect',
      'Client has encountered a connection error and is not queryable',
      'Client was closed and is not queryable',
    ];
    for (const message of messages) {
      for (const sent of [true, false]) {
        const e = mapPgError(new globalThis.Error(message), 'claim', sent);
        expect(e).toBeInstanceOf(StoreUnavailableError);
        expect((e as StoreUnavailableError).outcomeUnknown).toBe(sent);
        expect(e.message).not.toContain(message);
      }
    }
    expect(mapPgError(new globalThis.Error('something else'), 'claim', true)).not.toBeInstanceOf(StoreUnavailableError);
  });
  it('leaves the brackets out of the message when the error has no code', () => {
    const e = mapPgError(new globalThis.Error('Connection terminated'), 'claim', true);
    expect(e.message).toBe('The store is unavailable during claim');
    expect(e.message).not.toContain('undefined');
    expect(mapPgError(pgError('08006'), 'claim', true).message).toBe('The store is unavailable during claim (08006)');
  });
  it('maps a call on a pool the store already ended to StoreUnavailableError whose outcome is known', () => {
    for (const sent of [true, false]) {
      const e = mapPgError(new globalThis.Error('Cannot use a pool after calling end on the pool'), 'complete', sent) as StoreUnavailableError;
      expect(e).toBeInstanceOf(StoreUnavailableError);
      expect(e.outcomeUnknown).toBe(false);
      expect(e.message).not.toContain('undefined');
    }
    // matched by the exact message only
    expect(mapPgError(new globalThis.Error('Cannot use a pool after calling end on the pool!'), 'complete', true)).not.toBeInstanceOf(StoreUnavailableError);
  });
  it('maps serialization failures and deadlocks to a transient StoreUnavailableError whose outcome is known', () => {
    for (const code of ['40001', '40P01']) {
      const e = mapPgError(pgError(code), 'complete', true) as StoreUnavailableError;
      expect(e).toBeInstanceOf(StoreUnavailableError);
      expect(e.retryable).toBe(true);
      expect(e.outcomeUnknown).toBe(false);
    }
  });
  it('names only the constraint for other 23xxx errors and never leaks the driver message', () => {
    const e = mapPgError(pgError('23503', { constraint: 'jobs_fk' }), 'add', true) as StoreError;
    expect(e).toBeInstanceOf(StoreError);
    expect(e.retryable).toBe(false);
    expect(e.message).toContain('jobs_fk');
    expect(e.message).not.toMatch(/secret|SELECT/);
    const other = mapPgError(pgError('42601'), 'add', true);
    expect(other.message).not.toMatch(/secret|SELECT/);
  });
  it('passes typed SureQ errors through', () => {
    const own = new StoreError('x', { operation: 'a', retryable: false, outcomeUnknown: false });
    expect(mapPgError(own, 'b', true)).toBe(own);
  });
});

describe('test helpers', () => {
  it('dropSchema refuses names that freshSchema did not produce', async () => {
    await expect(dropSchema('postgresql://unused', 'public')).rejects.toThrow(/refus/i);
    await expect(dropSchema('postgresql://unused', 'sureq')).rejects.toThrow(/refus/i);
    await expect(dropSchema('postgresql://unused', 'Sureq-Test')).rejects.toThrow(/refus/i);
    await expect(dropSchema('postgresql://unused', `${freshSchema()}"; DROP`)).rejects.toThrow(/refus/i);
  });
});
