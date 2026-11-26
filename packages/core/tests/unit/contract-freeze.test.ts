import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { CapabilityError } from '../../src/errors/catalog.js';
import { Queue } from '../../src/queue/queue.js';
import { defineCapabilities } from '../../src/store/capabilities.js';
import { StoreClient } from '../../src/store/client.js';
import { MemoryStore } from '../../src/store/memory/memory-store.js';
import type { SqlExecutor } from '../../src/store/sql-executor.js';
import { repoRoot } from '../helpers/dev-docs.js';
import { silent } from '../helpers/harness.js';

const REPORTS = ['etc/core.api.md', 'etc/core-producer.api.md'];
const FROZEN = ['Store', 'StoreCapabilities', 'SqlExecutor', 'NewJob', 'JobRecord', 'Scope'];

/** The lines of one declaration in an api report: its release-tag line above it, then up to its closing brace. */
function declaration(report: string, name: string): string[] {
  const lines = report.split('\n');
  const at = lines.findIndex((l) => new RegExp(`^export (declare )?(interface|type|class) ${name}\\b`).test(l));
  expect(at, name).toBeGreaterThan(0);
  const end = lines.findIndex((l, i) => i >= at && (l === '}' || (i === at && l.endsWith(';'))));
  return lines.slice(at - 1, end + 1);
}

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

const open: Queue[] = [];
afterEach(async () => {
  await Promise.all(open.splice(0).map((q) => q.close({ timeoutMs: 100 })));
});

describe('contract freeze', () => {
  it('contract: the store contract has no beta members', () => {
    for (const path of REPORTS) {
      const report = readFileSync(join(repoRoot, path), 'utf8');
      for (const name of FROZEN) {
        expect(declaration(report, name).filter((l) => l.includes('@beta')), `${path} ${name}`).toEqual([]);
      }
      expect(report.split('\n').filter((l) => l.includes('@beta')), path).toEqual([]);
    }
  });

  it('contract: a store with only the original flags loads with every later flag false', async () => {
    const store = new OriginalShapeStore();
    expect(Object.keys(store.capabilities).filter((k) => k !== 'limits').sort()).toEqual([...ORIGINAL_FLAGS].sort());
    const q = new Queue('q', { store, logger: silent });
    open.push(q);
    await expect(q.add(1)).resolves.toBeDefined();
    const caps = new StoreClient(store).capabilities;
    for (const flag of ['listIds', 'events', 'changeFeed', 'externalTransaction'] as const) expect(caps[flag], flag).toBe(false);
    const tx: SqlExecutor = { query: () => Promise.resolve({ rows: [], rowCount: 0 }) };
    await expect(q.add(2, { transaction: tx })).rejects.toBeInstanceOf(CapabilityError);
    await expect(q.add(2, { transaction: tx })).rejects.toMatchObject({ capability: 'externalTransaction' });
  });
});
