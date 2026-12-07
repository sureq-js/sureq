import { describe, expect, it } from 'vitest';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { Queue } from '../../src/queue/queue.js';
import { silent } from '../helpers/harness.js';

// The application closes the store itself while a queue still uses it: both views must say 'closed'.
describe('connectionState after the store was closed under the queue (regression)', () => {
  it('regression: connectionState agrees with health after the store is closed', async () => {
    const store = new MemoryStore();
    const q = new Queue('closed-state', { store, logger: silent });
    await q.ready();
    await store.close();
    expect((await q.health()).store.state).toBe('closed');
    expect(q.connectionState).toBe('closed');
    await store.open();
    expect((await q.health()).store.state).toBe('connected');
    expect(q.connectionState).toBe('connected');
    await q.close().catch(() => {});
  });
});
