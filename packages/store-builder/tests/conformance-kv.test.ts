import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { runStoreConformance, type ConformanceReport, type HarnessContext, type RunnerHooks, type StoreHandle } from '@sureq/store-test';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createStore } from '../src/index.js';
import { kvBackend, type KvBackendOptions } from './helpers/kv-backend.js';
import { MemoryKv } from './helpers/memory-kv.js';

// The real-time groups wait for real leases and take minutes, so the runner's own timeouts are raised for this file
// only; the suite enforces its own limit per test.
vi.setConfig({ testTimeout: 600_000, hookTimeout: 600_000 });

const dir = await mkdtemp(join(tmpdir(), 'store-builder-kv-'));

// The suite writes its report in a hook that runs after the last test of the run. The checks below need the report,
// so this runner holds that one hook back (the one registered at the top of the run's describe) and runs it first.
function hooks(): { runner: RunnerHooks; writeReport: () => Promise<void> } {
  let depth = 0;
  let write: () => Promise<void> | void = () => undefined;
  const runner: RunnerHooks = {
    describe: (name, fn) =>
      describe(name, () => {
        depth++;
        fn();
        depth--;
      }),
    it,
    before: beforeAll,
    after: (fn) => (depth > 0 ? afterAll(fn) : void (write = fn)),
  };
  return { runner, writeReport: async () => write() };
}

type Variant = 'local' | 'shared' | 'conflict' | 'lockonly';

function run(variant: Variant): { read: () => Promise<ConformanceReport>; kv: MemoryKv } {
  const { runner, writeReport } = hooks();
  const report = join(dir, `${variant}.json`);
  // shared, conflict and lockonly: every store of the run is another pod over one KV, so real conflicts happen and are
  // retried. conflict also fails the first commit of every transaction on purpose. lockonly checks only the lock keys
  // a run read at commit, which the key-value guide says is enough.
  const kv = new MemoryKv(variant === 'conflict' ? { forcedConflicts: 1 } : variant === 'lockonly' ? { lockKeysOnly: true } : {});
  runStoreConformance({
    name: `kv-${variant}`,
    runner,
    concurrency: 20,
    // The KV backend decodes every job of a queue in each scan, and most calls scan, so a test that adds n jobs costs
    // about n² decodes (the 100k-job claim test's teardown cancels and removes each job). At 20 iterations (10,000
    // jobs) one run took over an hour; 4 (2,000 jobs) keeps the file to minutes.
    iterations: 4,
    report,
    createStore: async (ctx: HarnessContext): Promise<StoreHandle> => {
      const data = variant === 'local' ? new MemoryKv() : kv;
      const options: KvBackendOptions = {
        ...(ctx.clock && { clock: () => ctx.clock!.now() }),
        capabilities: { durable: true, ...(variant !== 'local' && { shared: true }) },
      };
      return { store: createStore(kvBackend(data, options)), reopen: async () => createStore(kvBackend(data, options)), cleanup: async () => undefined };
    },
  });
  return {
    kv,
    read: async () => {
      await writeReport();
      return JSON.parse(await readFile(report, 'utf8')) as ConformanceReport;
    },
  };
}

describe('kv-local', () => {
  const { read } = run('local');
  describe('kv: report', () => {
    it('kv: passes the full conformance suite (local)', async () => {
      const report = await read();
      expect(report.failed).toBe(0);
      expect(report.conformant).toBe(true);
    });
  });
});

for (const variant of ['shared', 'conflict', 'lockonly'] as const) {
  describe(`kv-${variant}`, () => {
    const { read, kv } = run(variant);
    describe('kv: report', () => {
      it(`kv: passes the full conformance suite (${variant})`, async () => {
        const report = await read();
        expect(report.failed).toBe(0);
        expect(report.conformant).toBe(true);
        expect(report.skippedGroups).not.toContain('capabilities:shared');
        // Only forced conflicts are sure to retry; real ones depend on timing.
        if (variant === 'conflict') expect(kv.stats.retries).toBeGreaterThan(0);
      });
    });
  });
}
