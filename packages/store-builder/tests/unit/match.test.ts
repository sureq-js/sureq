import type { JobRecord } from '@sureq/core';
import { beforeAll, describe, expect, it } from 'vitest';
import { matchJobs } from '../../src/index.js';
import { freshRecord } from '../helpers/record.js';

let base: JobRecord;
beforeAll(async () => {
  base = await freshRecord();
});
const rec = (id: string, fields: Partial<JobRecord> = {}): JobRecord => ({ ...base, id, ...fields });
const ids = (records: JobRecord[]): string[] => records.map((r) => r.id);

describe('match', () => {
  it('match: queue order is priority high to low, then seq, and lifo reverses seq only', () => {
    const records = [rec('p0s1', { priority: 0, seq: 1 }), rec('p5s2', { priority: 5, seq: 2 }), rec('p5s3', { priority: 5, seq: 3 })];
    expect(ids(matchJobs(records, { order: { by: 'queue', dir: 'fifo' } }))).toEqual(['p5s2', 'p5s3', 'p0s1']);
    expect(ids(matchJobs(records, { order: { by: 'queue', dir: 'lifo' } }))).toEqual(['p5s3', 'p5s2', 'p0s1']);
  });

  it('match: offset and limit page after ordering, and filters combine', () => {
    const records = [
      rec('w1', { state: 'waiting', name: null, runAt: 10, seq: 1 }),
      rec('w2', { state: 'waiting', name: null, runAt: 20, seq: 2 }),
      rec('w3', { state: 'waiting', name: null, runAt: 30, seq: 3 }),
      rec('late', { state: 'waiting', name: null, runAt: 200, seq: 4 }),
      rec('named', { state: 'waiting', name: 'n', runAt: 5, seq: 5 }),
      rec('delayed', { state: 'delayed', name: null, runAt: 5, seq: 6 }),
    ];
    expect(ids(matchJobs(records, { state: 'waiting', names: [null], runAtAtMost: 100 }))).toEqual(['w1', 'w2', 'w3']);
    expect(ids(matchJobs(records, { state: 'waiting', names: [null], runAtAtMost: 100, offset: 1, limit: 1 }))).toEqual(['w2']);
    expect(ids(matchJobs(records, { state: 'waiting', names: [null], runAtAtMost: 100, order: { by: 'runAt', dir: 'desc' }, offset: 1 }))).toEqual(['w2', 'w1']);
  });

  it('match: deadLetter filter matches only failed records with a marker of that reason and age', () => {
    const records = [
      rec('old', { state: 'failed', deadLetter: { at: 10, reason: 'exhausted' }, seq: 1 }),
      rec('new', { state: 'failed', deadLetter: { at: 50, reason: 'exhausted' }, seq: 2 }),
      rec('other', { state: 'failed', deadLetter: { at: 10, reason: 'crashLimit' }, seq: 3 }),
      rec('plain', { state: 'failed', deadLetter: null, seq: 4 }),
    ];
    expect(ids(matchJobs(records, { deadLetter: { reason: 'exhausted', atAtMost: 20 } }))).toEqual(['old']);
    expect(ids(matchJobs(records, { deadLetter: {} }))).toEqual(['old', 'new', 'other']);
    expect(ids(matchJobs(records, { deadLetter: {}, order: { by: 'deadLetterAt', dir: 'desc' } }))).toEqual(['new', 'other', 'old']);
  });

  it('match: lease, claim, singleton and format filters select only matching records', () => {
    const lease = { owner: 'w', token: 1, expiresAt: 100, claimId: 'c' };
    const records = [
      rec('leased', { state: 'active', lease, seq: 1 }),
      rec('later', { state: 'active', lease: { ...lease, expiresAt: 900, claimId: 'd' }, seq: 2 }),
      rec('holder', { singletonKey: 'k', singletonHeld: true, formatVersion: 2, seq: 3 }),
      rec('released', { singletonKey: 'k', singletonHeld: false, seq: 4 }),
    ];
    expect(ids(matchJobs(records, { leaseExpiresAtAtMost: 100 }))).toEqual(['leased']);
    expect(ids(matchJobs(records, { claim: { owner: 'w', claimId: 'd' } }))).toEqual(['later']);
    expect(ids(matchJobs(records, { holdsKey: 'k' }))).toEqual(['holder']);
    expect(ids(matchJobs(records, { formatAtMost: 1 }))).toEqual(['leased', 'later', 'released']);
    expect(ids(matchJobs(records, { order: { by: 'leaseExpiresAt', dir: 'desc' } }))).toEqual(['later', 'leased', 'released', 'holder']);
  });

  it('match: the result is copies, so editing it leaves the input unchanged', () => {
    const input = [rec('a')];
    const [out] = matchJobs(input, {});
    out!.priority = 99;
    expect(input[0]!.priority).toBe(base.priority);
  });
});
