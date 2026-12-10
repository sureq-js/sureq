import { MemoryStore, Queue } from '@sureq/core';
import { afterAll, beforeAll, describe, it } from 'vitest';
import { runStoreConformance } from '../src/index.js';

/** A memory store whose attempt records leave `reason` and `pausedMs` out when unset, as the contract allows. */
class OmittingStore extends MemoryStore {
  override async getAttempts(...args: Parameters<MemoryStore['getAttempts']>): ReturnType<MemoryStore['getAttempts']> {
    const page = await super.getAttempts(...args);
    return {
      ...page,
      attempts: page.attempts.map((a) => {
        const { reason, pausedMs, ...rest } = a;
        return { ...rest, ...(reason != null && { reason }), ...(pausedMs != null && { pausedMs }) };
      }),
    };
  }
}

runStoreConformance({
  name: 'omitted-attempt-fields',
  // only the groups that read attempt records back; the others do not depend on how a store writes unset fields
  runner: {
    describe: (name, fn) => (['history', 'reserved'].includes(name) ? describe(`omitting ${name}`, fn) : undefined),
    it,
    before: beforeAll,
    after: afterAll,
  },
  iterations: 4,
  createStore: async (ctx) => {
    const store = new OmittingStore(ctx.clock ? { clock: () => ctx.clock!.now() } : {});
    return { store, cleanup: () => store.close() };
  },
  core: (store, { namespace, queue }) => new Queue(queue, { store, namespace, logger: false }),
});
