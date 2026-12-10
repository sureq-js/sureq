import { afterEach, describe, expect, it } from 'vitest';
import { Queue } from '../../src/queue/queue.js';
import type { FailRequest, FailResult, JobRecord, Scope } from '../../src/store/contract.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { silent } from '../helpers/harness.js';
import { poll } from '../helpers/poll.js';

/** A store where another slot claims the job again between the failed attempt's write and any read after it. */
class ReclaimedStore extends MemoryStore {
  #failed = false;
  override async fail(scope: Scope, req: FailRequest): Promise<FailResult> {
    const r = await super.fail(scope, req);
    this.#failed = true;
    return r;
  }
  override async get(scope: Scope, id: string): Promise<JobRecord | null> {
    const rec = await super.get(scope, id);
    return rec && this.#failed ? { ...rec, attempt: rec.attempt + 1, state: 'active' } : rec;
  }
}

describe('retrying attempt', () => {
  const queues: Queue[] = [];
  afterEach(async () => {
    await Promise.all(queues.splice(0).map((q) => q.close({ timeoutMs: 1000 })));
  });

  it('regression: retrying reports the attempt that failed even when the job is claimed again first', async () => {
    const queue = new Queue('r', { store: new ReclaimedStore(), logger: silent, defaultJobOptions: { backoff: 0 } });
    queues.push(queue);
    const w = queue.process(() => Promise.reject(new TypeError('x')), poll(5));
    const retrying = new Promise<{ job: { attempt: number; state: string; lease: unknown; error: unknown } }>((r) => w.once('retrying', r as never));
    await queue.add(1, { maxAttempts: 3 });
    const { job } = await retrying;
    expect(job.attempt).toBe(1);
    expect(job.state).toBe('waiting');
    expect(job.lease).toBeNull();
    expect(job.error).toMatchObject({ name: 'TypeError', message: 'x' });
  });
});
