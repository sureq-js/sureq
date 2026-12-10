import { describe, expect, it } from 'vitest';
import { InvalidOptionError } from '../../src/errors/catalog.js';
import { resolveJobOptions } from '../../src/queue/options.js';
import { Queue } from '../../src/queue/queue.js';
import type { RegisterWorkerRequest, SweepRequest } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { silent } from '../helpers/harness.js';
import { SCOPE, added, newJob, openStore } from '../helpers/store.js';

// Counts and versions are signed 32-bit integers on every store, so a value that works on the memory store works on a
// database store too. The schedule `version` is the exception: it may be a timestamp, up to the safe integer range.
const INT32_MAX = 2_147_483_647;
const OVER = INT32_MAX + 1;

const path = (fn: () => unknown): string | undefined => {
  try {
    fn();
  } catch (e) {
    expect(e).toBeInstanceOf(InvalidOptionError);
    return (e as InvalidOptionError).issues[0]!.path;
  }
  return undefined;
};

describe('int32 limits: core options', () => {
  const queue = (opts: Record<string, unknown> = {}) => new Queue('q', { store: new MemoryStore(), logger: silent, ...opts });

  it('maxAttempts: up to 2147483647 on add and as a queue default', () => {
    expect(resolveJobOptions({}, { maxAttempts: INT32_MAX }, 0).maxAttempts).toBe(INT32_MAX);
    expect(path(() => resolveJobOptions({}, { maxAttempts: OVER }, 0))).toBe('maxAttempts');
    expect(path(() => queue({ defaultJobOptions: { maxAttempts: OVER } }))).toBe('defaultJobOptions.maxAttempts');
  });

  it('concurrency: up to 2147483647', () => {
    const q = queue();
    expect(path(() => q.process(() => 1, { autorun: false, concurrency: INT32_MAX }))).toBeUndefined();
    expect(path(() => q.process(() => 1, { autorun: false, concurrency: OVER }))).toBe('concurrency');
  });

  it('maxCrashes: up to 2147483647', () => {
    expect(queue({ maxCrashes: INT32_MAX }).internals.maxCrashes).toBe(INT32_MAX);
    expect(path(() => queue({ maxCrashes: OVER }))).toBe('maxCrashes');
  });
});

describe('int32 limits: memory store requests', () => {
  const NS = { namespace: 'n' };
  const reg = (over: Record<string, unknown> = {}): RegisterWorkerRequest => ({
    workerId: 'w1', queues: ['q'], concurrency: 1, sureqVersion: '1.1.0', formatVersion: 1, heartbeatIntervalMs: 1000, host: 'h',
    pid: null, labels: {}, scheduler: false, ...over,
  }) as RegisterWorkerRequest;
  const sweep = (over: Partial<SweepRequest> = {}): SweepRequest => ({
    limit: 100, maxCrashes: 3, failError: '{"name":"AttemptsExhausted"}', poisonError: new Uint8Array([1]), ...over,
  });

  it('memstore: job counts and versions accept 2147483647 and refuse one more', async () => {
    const store = await openStore();
    const fields = { priority: INT32_MAX, maxAttempts: INT32_MAX, dataVersion: INT32_MAX, formatVersion: INT32_MAX, missedTicks: INT32_MAX };
    const [job] = added(await store.add(SCOPE, [newJob(fields)]));
    expect(job).toMatchObject(fields);
    for (const key of Object.keys(fields)) {
      await expect(store.add(SCOPE, [newJob({ [key]: OVER })]), key).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    }
    await expect(store.add(SCOPE, [newJob({ priority: -OVER - 1 })])).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
  });

  it('memstore: update refuses a priority or dataVersion past 2147483647', async () => {
    const store = await openStore();
    const [job] = added(await store.add(SCOPE, [newJob()]));
    for (const patch of [{ priority: OVER }, { dataVersion: OVER }]) {
      await expect(store.update(SCOPE, { id: job!.id, expectedRev: job!.rev, patch })).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    }
  });

  it('memstore: worker registry and sweep refuse counts past 2147483647', async () => {
    const store = await openStore();
    const refused = [
      store.registerWorker(NS, reg({ concurrency: OVER })),
      store.registerWorker(NS, reg({ formatVersion: OVER })),
      store.registerWorker(NS, reg({ pid: OVER })),
      store.heartbeatWorker(NS, { workerId: 'w1', activeJobs: OVER, concurrency: 1, status: 'running', scheduler: false }),
      store.heartbeatWorker(NS, { workerId: 'w1', activeJobs: 0, concurrency: OVER, status: 'running', scheduler: false }),
      store.sweep(SCOPE, sweep({ maxCrashes: OVER })),
    ];
    for (const p of refused) await expect(p).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    await expect(store.registerWorker(NS, reg({ concurrency: INT32_MAX }))).resolves.toBeDefined();
  });
});
