import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { describe, expect, it, onTestFinished } from 'vitest';

const cwd = resolve(import.meta.dirname, '../..');

describe('built sqlite package', () => {
  it.each([
    ['ESM', ['--input-type=module'], "import { createSqliteStore } from '@sureq/sqlite'; import { Queue } from '@sureq/core';"],
    ['CJS', [], "const { createSqliteStore } = require('@sureq/sqlite'); const { Queue } = require('@sureq/core');"],
  ])('pkg: the built package runs a job from %s', (_, flags, load) => {
    const dir = mkdtempSync(join(tmpdir(), 'sureq-sqlite-dist-'));
    onTestFinished(() => rmSync(dir, { recursive: true, force: true }));
    const code = `${load}
      (async () => {
        const store = createSqliteStore({ path: ${JSON.stringify(join(dir, 'jobs.db'))} });
        const queue = new Queue('q', { store });
        queue.process(async (job) => job.data + 1);
        const { job } = await queue.add(41);
        console.log(await job.finished({ timeoutMs: 10000 }));
        await queue.close();
        await store.close();
      })();`;
    expect(execFileSync(process.execPath, [...flags, '-e', code], { cwd, encoding: 'utf8' }).trim()).toBe('42');
  });

  it('pkg: dist holds the store builder, so users need not install it, and its types name neither the builder nor the driver', () => {
    for (const file of ['index.js', 'index.cjs', 'index.d.ts', 'index.d.cts']) expect(readFileSync(join(cwd, 'dist', file), 'utf8'), file).not.toMatch(/['"]@sureq\/store-builder['"]/);
    for (const file of ['index.d.ts', 'index.d.cts']) expect(readFileSync(join(cwd, 'dist', file), 'utf8'), file).not.toContain('better-sqlite3');
  });
});
