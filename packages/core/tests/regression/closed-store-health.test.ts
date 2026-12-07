import { describe, expect, it } from 'vitest';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { Queue } from '../../src/queue/queue.js';
import { silent } from '../helpers/harness.js';

// The application closes the store itself while a queue still uses it: health() must not say 'connected'.
describe('health after the store was closed under the queue (regression)', () => {
  it('regression: health does not report a closed store as connected', async () => {
    const store = new MemoryStore();
    const q = new Queue('closed-health', { store, logger: silent });
    await q.ready();
    expect((await q.health()).store.state).toBe('connected');
    await store.close();
    const h = await q.health();
    expect(h.store.state).not.toBe('connected');
    expect(h.store.ok).toBe(false);
    expect(h.ready).toBe(false);
    await q.close().catch(() => {});
  });
});
