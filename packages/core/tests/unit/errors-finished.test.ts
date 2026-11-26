import { describe, expect, it } from 'vitest';
import {
  FinishedTimeoutError,
  InvalidOptionError,
  JobFailedError,
  SureQError,
  errorCatalogue,
  serializeError,
} from '../../src/index.js';
import * as producerEntry from '../../src/producer.js';
import { Producer } from '../../src/producer.js';
import { resolveQueueOptions } from '../../src/queue/options.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';

describe('errors (finished)', () => {
  it('errors: JobFailedError carries the job id and stored error, and restores the cause chain', () => {
    const inner = new RangeError('inner');
    const outer = new TypeError('boom', { cause: inner });
    const stored = serializeError(outer, { maxErrorBytes: 16_384, storeStacks: false });
    const e = new JobFailedError({ jobId: 'sync-42', error: stored });
    expect(e).toBeInstanceOf(SureQError);
    expect(e.code).toBe('JOB_FAILED');
    expect(e.jobId).toBe('sync-42');
    expect(e.error).toBe(stored);
    expect(e.message).toBe('Job "sync-42" failed: boom');
    expect(e.cause).toBeInstanceOf(Error);
    expect((e.cause as Error).name).toBe('TypeError');
    expect((e.cause as Error).message).toBe('boom');
    expect(((e.cause as Error).cause as Error).message).toBe('inner');
    expect(e.toJSON().details).toEqual({ jobId: 'sync-42', error: stored });
    expect(errorCatalogue['JOB_FAILED']).toBe(JobFailedError);
  });

  it('errors: FinishedTimeoutError carries the job id, timeout and last seen state', () => {
    const e = new FinishedTimeoutError({ jobId: 'sync-42', timeoutMs: 500, state: 'active' });
    expect(e.code).toBe('FINISHED_TIMEOUT');
    expect(e).toMatchObject({ jobId: 'sync-42', timeoutMs: 500, state: 'active' });
    expect(e.message).toBe('Job "sync-42" did not finish within 500 ms (last seen active)');
    expect(e.toJSON().details).toEqual({ jobId: 'sync-42', timeoutMs: 500, state: 'active' });
    const none = new FinishedTimeoutError({ jobId: 'j', timeoutMs: 5, state: null });
    expect(none.state).toBeNull();
    expect(none.message).toBe('Job "j" did not finish within 5 ms (last seen none)');
    expect(errorCatalogue['FINISHED_TIMEOUT']).toBe(FinishedTimeoutError);
  });

  it('errors: the producer entry exports both errors', () => {
    expect(producerEntry.JobFailedError).toBe(JobFailedError);
    expect(producerEntry.FinishedTimeoutError).toBe(FinishedTimeoutError);
  });
});

describe('events options (finishedPollMs)', () => {
  it('events options: finishedPollMs is null when not given and resolves a duration', () => {
    expect(resolveQueueOptions('q', {}).events.finishedPollMs).toBeNull();
    expect(resolveQueueOptions('q', { events: { finishedPollMs: '3s' } }).events.finishedPollMs).toBe(3000);
    expect(resolveQueueOptions('q', { events: { finishedPollMs: 250 } }).events.finishedPollMs).toBe(250);
  });

  it('events options: finishedPollMs below 250 ms or past the timer limit is refused at events.finishedPollMs', () => {
    for (const value of [249, 2_147_483_648]) {
      try {
        resolveQueueOptions('q', { events: { finishedPollMs: value } });
        expect.unreachable();
      } catch (e) {
        expect(e).toBeInstanceOf(InvalidOptionError);
        expect((e as InvalidOptionError).issues.map((i) => i.path)).toEqual(['events.finishedPollMs']);
      }
    }
  });

  it('events options: a producer accepts publish, pollIntervalMs and finishedPollMs and refuses the rest', () => {
    const store = new MemoryStore();
    const p = new Producer('p', { store, events: { publish: false, pollIntervalMs: 500, finishedPollMs: 1000 } });
    void p.close();
    expect(() => new Producer('p', { store: new MemoryStore(), events: { subscribe: true } } as never)).toThrow(InvalidOptionError);
    expect(() => new Producer('p', { store: new MemoryStore(), events: { finishedPollMs: 100 } })).toThrow(InvalidOptionError);
    expect(() => new Producer('p', { store: new MemoryStore(), events: { pollIntervalMs: 100 } })).toThrow(InvalidOptionError);
  });
});
