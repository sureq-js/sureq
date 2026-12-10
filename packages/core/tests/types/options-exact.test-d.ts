import { expectTypeOf, test } from 'vitest';
import type { JobKeep, QueueOptions } from '../../src/index.js';
import { Producer } from '../../src/producer.js';
import { Queue } from '../../src/queue/queue.js';

// The package tsconfig sets exactOptionalPropertyTypes, so an explicit undefined is only accepted where the type says so.
test('options: an explicit undefined on queue options means not given', () => {
  const opts: QueueOptions = { order: undefined, namespace: undefined, logger: undefined, store: undefined, retention: undefined };
  void new Queue('q', opts);
  void new Queue('q', { alerts: { interval: undefined, depth: undefined, age: undefined, failureRate: undefined } });
});

test('options: job keep takes what the runtime takes', () => {
  expectTypeOf<true>().toExtend<JobKeep>();
  expectTypeOf<0>().toExtend<JobKeep>();
  expectTypeOf<'1h'>().toExtend<JobKeep>();
  expectTypeOf<{ age: 3600000 }>().toExtend<JobKeep>();
  const q = new Queue<{ n: number }>('q');
  void q.add({ n: 1 }, { keep: { completed: 0, failed: '7d', cancelled: undefined } });
  // @ts-expect-error: a single job has no newest-N count
  void q.add({ n: 1 }, { keep: { completed: 100 } });
});

test('options: delay or runAt, not both', () => {
  const q = new Queue<{ n: number }>('q');
  void q.add({ n: 1 });
  void q.add({ n: 1 }, { delay: 10 });
  void q.add({ n: 1 }, { runAt: new Date() });
  void q.add({ n: 1 }, { delay: 10, runAt: undefined });
  void q.addBulk([{ data: { n: 1 } }, { data: { n: 2 }, opts: { runAt: 1 } }]);
  void new Producer<{ n: number }>('q', { store: undefined as never }).add({ n: 1 }, { delay: '1s' });
  // @ts-expect-error: both delay and runAt
  void q.add({ n: 1 }, { delay: 10, runAt: 1 });
  // @ts-expect-error: both delay and runAt on a bulk item
  void q.addBulk([{ data: { n: 1 }, opts: { delay: 10, runAt: 1 } }]);
});

test('options: schedule template data has the queue data type', () => {
  const q = new Queue<{ n: number }>('q');
  void q.upsertSchedule('s', { every: '1h', template: { data: { n: 1 } } });
  // @ts-expect-error: data of another shape
  void q.upsertSchedule('s', { every: '1h', template: { data: { wrong: 1 } } });
});
