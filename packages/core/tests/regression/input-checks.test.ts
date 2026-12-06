import { describe, expect, it } from 'vitest';
import { InvalidOptionError, InvalidTransactionError } from '../../src/errors/catalog.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import { Queue } from '../../src/queue/queue.js';
import { serializeError } from '../../src/serialize/error.js';

const issuesOf = async (f: () => unknown): Promise<string[]> => {
  try {
    await f();
  } catch (e) {
    expect(e).toBeInstanceOf(InvalidOptionError);
    return (e as InvalidOptionError).issues.map((i) => `${i.path}:${i.code}:${i.message}`);
  }
  return [];
};
const queue = (opts: Record<string, unknown> = {}): Queue => new Queue('q', { store: new MemoryStore(), logger: false, ...opts } as never);

// Each of these inputs was accepted, read as a default, or refused by the store layer with an unhelpful message.
describe('option and input checks (regression)', () => {
  it('regression: InvalidTransactionError says nothing was applied', () => {
    const e = new InvalidTransactionError({ reason: 'no-transaction' });
    expect(e.outcomeUnknown).toBe(false);
    expect(e.retryable).toBe(false);
  });

  it('regression: keep none for failed jobs of one name conflicts with dead letters', async () => {
    const issues = await issuesOf(() => queue({ retention: { byName: { email: { failed: false } } } }));
    expect(issues).toEqual([expect.stringMatching(/^retention\.byName\.email\.failed:conflict:keep none for failed jobs conflicts with deadLetter on/)]);
    expect(await issuesOf(() => queue({ retention: { byName: { email: { failed: false } } }, deadLetter: false }).close())).toEqual([]);
  });

  it('regression: getJob, cancel and remove refuse an empty id like redrive does', async () => {
    const q = queue();
    for (const call of [() => q.getJob(''), () => q.cancel(''), () => q.remove(''), () => q.redrive('')]) {
      expect(await issuesOf(call)).toEqual(['id:invalid_value:expected non-empty job ids']);
    }
    await q.close();
  });

  it('regression: redrive names an empty id as the fault', async () => {
    const q = queue();
    expect(await issuesOf(() => q.redrive(['a', '']))).toEqual(['id:invalid_value:expected non-empty job ids']);
    expect(await issuesOf(() => q.redrive(['a', 5 as never]))).toEqual(['id:invalid_type:expected an array of string job ids']);
    await q.close();
  });

  it('regression: a null logger or retention is refused', async () => {
    expect((await issuesOf(() => queue({ logger: null }))).length).toBeGreaterThan(0);
    expect(await issuesOf(() => queue({ retention: null }))).toEqual([expect.stringMatching(/^retention:invalid_type:/)]);
  });

  it('regression: an empty backoff strategy name is refused', async () => {
    const q = queue();
    const issues = await issuesOf(() => q.process(async () => undefined, { acknowledgeVolatileStore: true, backoffStrategies: { '': () => 1, ['x'.repeat(65)]: () => 1 } }));
    expect(issues).toEqual(['backoffStrategies.:invalid_value:expected 1-64 characters', `backoffStrategies.${'x'.repeat(65)}:invalid_value:expected 1-64 characters`]);
    await q.close();
  });

  it('regression: a null schedule definition is named as the fault', async () => {
    const q = queue();
    expect(await issuesOf(() => q.upsertSchedule('k', null as never))).toEqual([expect.stringMatching(/^definition:invalid_type:/)]);
    await q.close();
  });

  it('regression: an over-budget stack is cut, not dropped', () => {
    const err = new Error('boom');
    err.stack = 'Error: boom\n' + 'x'.repeat(3000);
    const out = serializeError(err, { maxErrorBytes: 2000, storeStacks: true });
    expect(out.stack).toBeDefined();
    expect(out.stack!.startsWith('Error: boom\n')).toBe(true);
    expect(new TextEncoder().encode(JSON.stringify(out)).length).toBeLessThanOrEqual(2000);
    expect(out.truncated).toBe(true);
  });
});
