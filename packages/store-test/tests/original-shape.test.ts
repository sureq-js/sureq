import { mkdtempSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MemoryStore, Queue, defineCapabilities } from '@sureq/core';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { runStoreConformance } from '../src/index.js';
import type { ConformanceReport, RunnerHooks } from '../src/types.js';

/** The flags a store had to declare before any flag could be left out. */
const ORIGINAL_FLAGS = [
  'transactions', 'skipLocked', 'notify', 'ttl', 'durable', 'shared', 'claimConstraints', 'boundedAdd', 'flows', 'logs',
  'archive', 'audit', 'metricsHistory', 'changeFeed', 'externalTransaction', 'migrations', 'singleNode', 'patch', 'deadlines',
  'queueRecords',
] as const;

/** A memory store whose capabilities carry only the original flags and the limits, as a store written before later flags would. */
class OriginalShapeStore extends MemoryStore {
  // typed as the base's so the subclass compiles; at runtime the later flags are absent
  override readonly capabilities = ((): MemoryStore['capabilities'] => {
    const full = defineCapabilities({ transactions: true, skipLocked: true, notify: true });
    const flags = Object.fromEntries(ORIGINAL_FLAGS.map((f) => [f, full[f]]));
    return Object.freeze({ ...flags, limits: Object.freeze({ ...full.limits }) }) as unknown as MemoryStore['capabilities'];
  })();
}

const report = join(mkdtempSync(join(tmpdir(), 'sureq-original-shape-')), 'report.json');
// The report is written by the suite's top-level after hook; hold it back so the check below can read it.
let depth = 0;
let writeReport: () => Promise<void> | void = () => undefined;
const runner: RunnerHooks = {
  describe: (name, fn) =>
    describe(`original ${name}`, () => {
      depth++;
      fn();
      depth--;
    }),
  it,
  before: beforeAll,
  after: (fn) => (depth > 0 ? afterAll(fn) : void (writeReport = fn)),
};

runStoreConformance({
  name: 'original-shape',
  runner,
  iterations: 6,
  report,
  createStore: async (ctx) => {
    const store = new OriginalShapeStore(ctx.clock ? { clock: () => ctx.clock!.now() } : {});
    return { store, cleanup: () => store.close() };
  },
  core: (store, { namespace, queue }) => new Queue(queue, { store, namespace, logger: false }),
});

describe('suite: original-shape store', () => {
  it('suite: a store with only the original flags is conformant with every later flag group a gated skip', async () => {
    await writeReport();
    const r = JSON.parse(await readFile(report, 'utf8')) as ConformanceReport;
    expect(r.failed).toBe(0);
    expect(r.skippedGroups).toEqual(
      expect.arrayContaining(['capabilities:events', 'capabilities:changeFeed', 'capabilities:listIds', 'capabilities:externalTransaction']),
    );
    expect(r.conformant).toBe(true);
  });
});
