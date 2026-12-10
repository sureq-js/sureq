import { describe, expect, it } from 'vitest';
import { clusterEventsOf, eventIdOf, polledEventOf } from '../../src/events/cluster-map.js';
import type { JobChange, StoreEvent } from '../../src/store/contract.js';

const ev = (o: Partial<StoreEvent>): StoreEvent => ({ queue: 'q', jobId: 'j1', op: 'add', rev: 3, at: 1000, podId: 'pod-a', ...o });
/** A record with no job, like a queue's pause change. */
const queueEv = (o: Partial<StoreEvent>): StoreEvent => {
  const { jobId: _, ...rest } = ev(o);
  return rest;
};
const names = (r: StoreEvent) => clusterEventsOf('ns', r).map((e) => e.event);
const KEYS = ['eventId', 'event', 'queue', 'jobId', 'state', 'attempt', 'reason', 'progress', 'at', 'origin'];

describe('cluster map', () => {
  it('cluster map: an add to waiting or delayed maps to added', () => {
    expect(names(ev({ op: 'add', to: 'waiting' }))).toEqual(['added']);
    expect(names(ev({ op: 'add', to: 'delayed' }))).toEqual(['added']);
    const [e] = clusterEventsOf('ns', ev({ op: 'add', to: 'waiting', workerId: 'w1', attempt: 0 }));
    expect(e).toMatchObject({ eventId: 'ns:q:j1:0:1000:added', queue: 'q', jobId: 'j1', state: 'waiting', attempt: 0, at: 1000, origin: { podId: 'pod-a', workerId: 'w1' } });
  });
  it('cluster map: a duplicate add maps to duplicate with the action as reason', () => {
    for (const a of ['ignored', 'replaced', 'rejected']) {
      expect(clusterEventsOf('ns', ev({ op: 'add', from: 'waiting', reason: `duplicate:${a}` }))).toMatchObject([{ event: 'duplicate', reason: a, state: 'waiting' }]);
    }
  });
  it('cluster map: a claim maps to active', () => {
    expect(names(ev({ op: 'claim', from: 'waiting', to: 'active' }))).toEqual(['active']);
  });
  it('cluster map: a complete maps to completed', () => {
    expect(names(ev({ op: 'complete', to: 'completed' }))).toEqual(['completed']);
  });
  it('cluster map: a fail back to waiting or delayed maps to retrying', () => {
    expect(names(ev({ op: 'fail', to: 'waiting' }))).toEqual(['retrying']);
    expect(names(ev({ op: 'fail', to: 'delayed' }))).toEqual(['retrying']);
  });
  it('cluster map: a fail to failed maps to failed, and to deadLettered after it for a dead letter', () => {
    expect(names(ev({ op: 'fail', to: 'failed' }))).toEqual(['failed']);
    expect(clusterEventsOf('ns', ev({ op: 'fail', to: 'failed', reason: 'dead-letter' }))).toMatchObject([{ event: 'failed' }, { event: 'deadLettered', reason: 'dead-letter' }]);
  });
  it('cluster map: a sweep maps to stalled, then failed and deadLettered when it failed the job', () => {
    expect(names(ev({ op: 'sweep', to: 'waiting' }))).toEqual(['stalled']);
    expect(names(ev({ op: 'sweep', to: 'failed' }))).toEqual(['stalled', 'failed']);
    expect(names(ev({ op: 'sweep', to: 'failed', reason: 'dead-letter' }))).toEqual(['stalled', 'failed', 'deadLettered']);
  });
  it('cluster map: a cancel maps to cancelled', () => {
    expect(names(ev({ op: 'cancel', to: 'cancelled' }))).toEqual(['cancelled']);
  });
  it('cluster map: a setProgress maps to progress with the decoded value', () => {
    const progress = JSON.stringify({ kind: 'counter', n: 5, total: 10, message: null });
    const [e] = clusterEventsOf('ns', ev({ op: 'setProgress', progress }));
    expect(e!.event).toBe('progress');
    expect(e!.progress).toMatchObject({ kind: 'counter', n: 5, total: 10, percent: 50, updatedAt: 1000 });
  });
  it('cluster map: a setProgress without a value or with an unreadable one has no progress', () => {
    expect(clusterEventsOf('ns', ev({ op: 'setProgress' }))[0]).not.toHaveProperty('progress');
    expect(clusterEventsOf('ns', ev({ op: 'setProgress', progress: '{nope' }))[0]).not.toHaveProperty('progress');
  });
  it('cluster map: a setPaused maps to paused or resumed without a job', () => {
    expect(clusterEventsOf('ns', queueEv({ op: 'setPaused', reason: 'paused' }))).toMatchObject([{ event: 'paused', eventId: 'ns:q:-:0:1000:paused:3' }]);
    expect(names(queueEv({ op: 'setPaused', reason: 'resumed' }))).toEqual(['resumed']);
  });
  it('cluster map: a fired schedule maps to added', () => {
    expect(names(ev({ op: 'fireSchedule', to: 'waiting' }))).toEqual(['added']);
  });
  it('cluster map: release, remove, update and redrive map to nothing', () => {
    for (const op of ['release', 'remove', 'update', 'redrive']) expect(names(ev({ op }))).toEqual([]);
  });
  it('cluster map: an unknown op maps to nothing', () => {
    expect(names(ev({ op: 'teleport' }))).toEqual([]);
  });
  it('cluster map: a polled change maps by state', () => {
    const table: [JobChange['state'], number, string][] = [
      ['active', 1, 'active'], ['completed', 1, 'completed'], ['failed', 2, 'failed'], ['cancelled', 0, 'cancelled'],
      ['waiting', 0, 'added'], ['waiting', 1, 'retrying'], ['delayed', 0, 'added'], ['delayed', 2, 'retrying'],
    ];
    for (const [state, attempt, event] of table) {
      expect(polledEventOf('ns', 'q', { jobId: 'j1', state, attempt, rev: 3, updatedAt: 1000 })).toEqual({
        eventId: `ns:q:j1:${attempt}:1000:${event}`, event, queue: 'q', jobId: 'j1', state, attempt, at: 1000, origin: { podId: '' },
      });
    }
  });
  it('cluster map: a pushed and a polled observation of one write have the same eventId', () => {
    const pairs: [StoreEvent, JobChange][] = [
      [ev({ op: 'claim', to: 'active', attempt: 1 }), { jobId: 'j1', state: 'active', attempt: 1, rev: 3, updatedAt: 1000 }],
      [ev({ op: 'complete', to: 'completed', attempt: 1 }), { jobId: 'j1', state: 'completed', attempt: 1, rev: 3, updatedAt: 1000 }],
      [ev({ op: 'fail', to: 'waiting', attempt: 1 }), { jobId: 'j1', state: 'waiting', attempt: 1, rev: 3, updatedAt: 1000 }],
      [ev({ op: 'add', to: 'waiting', attempt: 0 }), { jobId: 'j1', state: 'waiting', attempt: 0, rev: 3, updatedAt: 1000 }],
      [ev({ op: 'cancel', to: 'cancelled' }), { jobId: 'j1', state: 'cancelled', attempt: 0, rev: 3, updatedAt: 1000 }],
    ];
    for (const [r, c] of pairs) {
      const pushed = clusterEventsOf('ns', r);
      expect(pushed).toHaveLength(1);
      expect(polledEventOf('ns', 'q', c)?.eventId).toBe(pushed[0]!.eventId);
    }
    expect(eventIdOf('ns', 'q', undefined, 7, 2000, 'paused')).toBe('ns:q:-:7:2000:paused');
  });
  it('cluster map: a polled change keeps its eventId while renewals and progress raise its rev', () => {
    const [pushed] = clusterEventsOf('ns', ev({ op: 'claim', to: 'active', attempt: 1, rev: 3 }));
    for (const rev of [3, 4, 9]) expect(polledEventOf('ns', 'q', { jobId: 'j1', state: 'active', attempt: 1, rev, updatedAt: 1000 })?.eventId).toBe(pushed!.eventId);
    // another attempt is another event
    expect(polledEventOf('ns', 'q', { jobId: 'j1', state: 'active', attempt: 2, rev: 3, updatedAt: 1000 })?.eventId).not.toBe(pushed!.eventId);
  });
  it('cluster map: one rev of one job id at another store time has another eventId', () => {
    // A job id removed and added again starts its rev over: only the store time tells the two writes apart.
    const [first] = clusterEventsOf('ns', ev({ op: 'add', to: 'waiting', rev: 1, at: 1000 }));
    const [again] = clusterEventsOf('ns', ev({ op: 'add', to: 'waiting', rev: 1, at: 1001 }));
    expect(first!.eventId).not.toBe(again!.eventId);
    const polled = (updatedAt: number) => polledEventOf('ns', 'q', { jobId: 'j1', state: 'completed', attempt: 1, rev: 3, updatedAt })?.eventId;
    expect(polled(1000)).not.toBe(polled(1001));
  });
  it('cluster map: events carry no data, result or error', () => {
    const ops = ['add', 'claim', 'complete', 'fail', 'sweep', 'cancel', 'setProgress', 'setPaused', 'fireSchedule'];
    for (const op of ops) {
      for (const e of clusterEventsOf('ns', ev({ op, to: 'failed', reason: 'dead-letter', progress: JSON.stringify({ kind: 'object', value: { a: 1 } }) }))) {
        for (const k of Object.keys(e)) expect(KEYS).toContain(k);
      }
    }
    for (const k of Object.keys(polledEventOf('ns', 'q', { jobId: 'j', state: 'active', attempt: 1, rev: 1, updatedAt: 1 })!)) expect(KEYS).toContain(k);
  });
});
