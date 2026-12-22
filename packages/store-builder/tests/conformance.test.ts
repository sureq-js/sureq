import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { runStoreConformance, type ConformanceReport, type HarnessContext, type RunnerHooks, type StoreHandle } from '@sureq/store-test';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createStore } from '../src/index.js';
import { MapBackend, newMapData, type MapBackendOptions } from './helpers/map-backend.js';

// The real-time groups wait for real leases and take minutes, so the runner's own timeouts are raised for this file
// only; the suite enforces its own limit per test.
vi.setConfig({ testTimeout: 600_000, hookTimeout: 600_000 });

const dir = await mkdtemp(join(tmpdir(), 'store-builder-'));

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

type Variant = 'local' | 'shared' | 'notify' | 'rerun';

function run(variant: Variant): () => Promise<ConformanceReport> {
  const { runner, writeReport } = hooks();
  const report = join(dir, `${variant}.json`);
  // shared: every store of the run is another pod over the same data.
  const sharedData = newMapData();
  runStoreConformance({
    name: `builder-${variant}`,
    runner,
    concurrency: 20,
    // The reference backend scans every job of a queue per call, so the 100k-job claim test is cut to 20 iterations.
    iterations: 20,
    report,
    createStore: async (ctx: HarnessContext): Promise<StoreHandle> => {
      const data = variant === 'shared' ? sharedData : newMapData();
      const options = (): MapBackendOptions => ({
        data,
        ...(ctx.clock && { clock: () => ctx.clock!.now() }),
        capabilities: { durable: true, ...(variant === 'shared' && { shared: true }) },
        // notify also runs with the optional countJobs; the other variants count by scanning.
        ...(variant === 'notify' && { notify: true, count: true }),
        // rerun: every transaction runs fn twice and throws the first run away. Both runs see the same data, so this
        // proves a thrown-away run leaves no trace; create-store.test.ts covers a rerun that sees different data.
        ...(variant === 'rerun' && { rerun: true }),
      });
      return { store: createStore(new MapBackend(options())), reopen: async () => createStore(new MapBackend(options())), cleanup: async () => undefined };
    },
  });
  return async () => {
    await writeReport();
    return JSON.parse(await readFile(report, 'utf8')) as ConformanceReport;
  };
}

describe('builder-local', () => {
  const read = run('local');
  describe('builder: report', () => {
    it('builder: passes the full conformance suite (local)', async () => {
      const report = await read();
      expect(report.failed).toBe(0);
      expect(report.conformant).toBe(true);
      expect(report.skippedGroups).toContain('capabilities:notify');
      expect(report.skippedGroups).toContain('capabilities:shared');
      for (const gated of ['transactions', 'durable']) expect(report.skippedGroups).not.toContain(`capabilities:${gated}`);
    });
  });
});

describe('builder-shared', () => {
  const read = run('shared');
  describe('builder: report', () => {
    it('builder: passes the full conformance suite (shared)', async () => {
      const report = await read();
      expect(report.failed).toBe(0);
      expect(report.conformant).toBe(true);
      expect(report.skippedGroups).not.toContain('capabilities:shared');
    });
  });
});

describe('builder-notify', () => {
  const read = run('notify');
  describe('builder: report', () => {
    it('builder: passes the full conformance suite (notify)', async () => {
      const report = await read();
      expect(report.failed).toBe(0);
      expect(report.conformant).toBe(true);
      expect(report.skippedGroups).not.toContain('capabilities:notify');
    });
  });
});

describe('builder-rerun', () => {
  const read = run('rerun');
  describe('builder: report', () => {
    it('builder: passes the full conformance suite (rerun)', async () => {
      const report = await read();
      expect(report.failed).toBe(0);
      expect(report.conformant).toBe(true);
    });
  });
});
