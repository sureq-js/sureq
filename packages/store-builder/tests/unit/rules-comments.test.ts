import { readdirSync, readFileSync } from 'node:fs';
import type { Store } from '@sureq/core';
import { describe, expect, it } from 'vitest';

const rules = new URL('../../src/rules/', import.meta.url);
const files = (): string[] => readdirSync(rules).filter((f) => f.endsWith('.ts'));
const read = (file: string): string => readFileSync(new URL(file, rules), 'utf8');

const METHODS = [
  'open', 'close', 'now', 'add', 'claim', 'renew', 'complete', 'fail', 'release', 'sweep', 'cancel', 'remove', 'update', 'get', 'list', 'counts',
  'setPaused', 'isPaused', 'stats', 'getAttempts', 'clean', 'obliterate', 'redrive', 'setProgress', 'registerWorker', 'heartbeatWorker',
  'unregisterWorker', 'listWorkers', 'purgeWorkers', 'ensureNamespaceMeta', 'getNamespaceMeta', 'putSchedule', 'getSchedule',
  'listSchedules', 'deleteSchedule', 'listDueSchedules', 'fireSchedule',
] as const satisfies readonly (keyof Store)[];

describe('rules comments', () => {
  it('builder: every contract method has a SUREQ-CONTRACT block comment with a WHY line', () => {
    const text = files().map(read).join('\n');
    const tags = [...text.matchAll(/SUREQ-CONTRACT: (\w+)/g)].map((m) => m[1]!);
    expect([...tags].sort()).toEqual([...METHODS].sort());
    for (const block of text.split('/*\n').slice(1)) {
      if (!block.includes('SUREQ-CONTRACT:')) continue;
      expect(block.split('*/')[0]).toMatch(/\bWHY: /);
    }
    // REPLACE-ME lines describe a backend; the rules no longer have one.
    expect(text).not.toContain('REPLACE-ME:');
  });

  it('builder: the rules never read Date.now', () => {
    const forbidden = /Date\.now|new Date\(|performance\.now/;
    expect(files().length).toBeGreaterThan(0);
    for (const file of files()) expect(forbidden.test(read(file)), file).toBe(false);
  });
});
