import { describe, expect, it } from 'vitest';
import { InvalidOptionError } from '../../src/errors/catalog.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { Queue } from '../../src/queue/queue.js';

const issuesOf = (f: () => unknown): string[] => {
  try { f(); } catch (e) { expect(e).toBeInstanceOf(InvalidOptionError); return (e as InvalidOptionError).issues.map((i) => `${i.path}:${i.code}`); }
  return [];
};

// A queue's pollMin above its pollMax was accepted, and every later process() threw. Like reconnect, the pair is now
// refused when the queue is built.
describe('queue polling range (regression)', () => {
  it('regression: a queue whose pollMin exceeds its pollMax is refused at construction', () => {
    expect(issuesOf(() => new Queue('q', { store: new MemoryStore(), logger: false, pollMin: 100, pollMax: 50 }))).toEqual(['pollMax:conflict', 'pollMin:conflict']);
  });

  it('regression: a queue pollMin above the default pollMax is refused, and a matching pollMax makes it valid', async () => {
    expect(issuesOf(() => new Queue('q', { store: new MemoryStore(), logger: false, pollMin: '6s' }))).toEqual(['pollMax:conflict', 'pollMin:conflict']);
    const q = new Queue('q', { store: new MemoryStore(), logger: false, pollMin: '6s', pollMax: '6s' });
    expect(() => q.process(async () => undefined, { acknowledgeVolatileStore: true })).not.toThrow();
    await q.close();
  });
});
