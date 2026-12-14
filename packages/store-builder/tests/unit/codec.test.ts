import { StoreError } from '@sureq/core';
import { describe, expect, it } from 'vitest';
import { decodeJob, encodeJob, jobColumns } from '../../src/index.js';
import { decodeBody, encodeBody } from '../../src/codec.js';
import { freshRecord } from '../helpers/record.js';

describe('codec', () => {
  it('codec: a job with Uint8Array data and string result round-trips with types kept', async () => {
    const rec = { ...(await freshRecord()), data: new Uint8Array([0, 255, 7]), result: 'ok' };
    const decoded = decodeJob(encodeJob(rec));
    expect(decoded).toEqual(rec);
    expect(decoded.data).toBeInstanceOf(Uint8Array);
    expect(typeof decoded.result).toBe('string');
  });

  it('codec: a string that looks like the byte marker stays a string', async () => {
    const rec = { ...(await freshRecord()), data: '{"$u8":"AAA="}' };
    const decoded = decodeJob(encodeJob(rec));
    expect(decoded.data).toBe('{"$u8":"AAA="}');
    expect(decoded).toEqual(rec);
  });

  it('codec: bytes of every length and value round-trip through body text', () => {
    for (let n = 0; n <= 4; n++) {
      const bytes = Uint8Array.from({ length: n }, (_, i) => (i * 97 + 255) % 256);
      const back = decodeBody<{ b: Uint8Array }>(encodeBody({ b: bytes }));
      expect(back.b).toBeInstanceOf(Uint8Array);
      expect([...back.b]).toEqual([...bytes]);
    }
    const all = Uint8Array.from({ length: 256 }, (_, i) => i);
    expect(encodeBody(all)).toBe(JSON.stringify({ $u8: btoa(String.fromCharCode(...all)) }));
    expect([...decodeBody<Uint8Array>(encodeBody(all))]).toEqual([...all]);
  });

  it('codec: an object with a $u8 key among others stays an object', () => {
    const value = { $u8: 'AAA=', other: 1 };
    expect(decodeBody(encodeBody(value))).toEqual(value);
  });

  it('codec: a byte marker with a character outside base64 is refused', () => {
    expect(() => decodeBody('{"$u8":"AA*A"}')).toThrow(StoreError);
    expect(() => decodeBody('{"$u8":"AA*A"}')).toThrow(/invalid base64 character "\*"/);
    expect(() => decodeBody('{"$u8":"AA\u{1F600}A"}')).toThrow('invalid base64 character "\u{1F600}" in stored bytes');
  });

  it('codec: a byte marker with a malformed length or padding is refused', () => {
    for (const bad of ['A', 'AA', 'AAA', 'AAAAA', 'A===', 'AA=A', '=AAA', 'AA==AAAA', 'AAA==']) {
      expect(() => decodeBody(JSON.stringify({ $u8: bad })), bad).toThrow(StoreError);
      expect(() => decodeBody(JSON.stringify({ $u8: bad })), bad).toThrow(/malformed base64/);
    }
  });

  it('codec: Node Buffer data is written as bytes and reads back as a Uint8Array', async () => {
    const rec = { ...(await freshRecord()), data: Buffer.from([1, 2]) };
    const decoded = decodeJob(encodeJob(rec));
    expect(decoded.data).toBeInstanceOf(Uint8Array);
    expect([...(decoded.data as Uint8Array)]).toEqual([1, 2]);
  });

  it('codec: a user object whose only key is $u8 or $obj round-trips as that object', () => {
    for (const value of [
      { $u8: 'AAAA' },
      { $obj: { a: 1 } },
      { $obj: 5 },
      { $obj: { $u8: 'AAAA' } },
      { $u8: { $obj: 'x' } },
      [{ $u8: 'AAAA' }, { $obj: { $obj: null } }],
      { nested: { $u8: 'AAAA', bytes: new Uint8Array([9]) } },
    ]) {
      expect(decodeBody(encodeBody(value))).toEqual(value);
    }
    expect(decodeBody<{ $u8: unknown }>(encodeBody({ $u8: 'AAAA' })).$u8).toBe('AAAA');
  });

  it('codec: a job whose data object looks like the byte marker reads back equal', async () => {
    const base = await freshRecord();
    const rec = { ...base, progress: { value: 'p', updatedAt: 1 }, data: { $u8: 'AAAA' } as unknown as typeof base.data };
    expect(decodeJob(encodeJob(rec))).toEqual(rec);
  });

  it('codec: a __proto__ key in stored text stays a plain own key', () => {
    const back = decodeBody<Record<string, unknown>>('{"__proto__":{"polluted":1}}');
    expect(Object.getPrototypeOf(back)).toBe(Object.prototype);
    expect(Object.keys(back)).toEqual(['__proto__']);
  });

  it('codec: jobColumns flattens lease and dead-letter fields', async () => {
    const base = await freshRecord();
    const rec = {
      ...base,
      state: 'active' as const,
      lease: { owner: 'w1', token: 3, expiresAt: 5000, claimId: 'c1' },
      deadLetter: null,
      singletonKey: 'k',
    };
    expect(jobColumns(rec)).toEqual({
      id: base.id,
      state: 'active',
      name: base.name,
      priority: base.priority,
      seq: base.seq,
      runAt: base.runAt,
      startedAt: base.startedAt,
      finishedAt: base.finishedAt,
      token: base.token,
      leaseExpiresAt: 5000,
      leaseOwner: 'w1',
      claimId: 'c1',
      singletonKey: 'k',
      singletonHeld: base.singletonHeld,
      formatVersion: base.formatVersion,
      deadLetterAt: null,
      deadLetterReason: null,
    });
    const dead = jobColumns({ ...base, state: 'failed', deadLetter: { at: 7, reason: 'exhausted' } });
    expect(dead).toMatchObject({ leaseExpiresAt: null, leaseOwner: null, claimId: null, deadLetterAt: 7, deadLetterReason: 'exhausted' });
  });
});
