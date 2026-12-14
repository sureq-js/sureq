import { execFileSync } from 'node:child_process';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';

const cwd = resolve(import.meta.dirname, '../..');
const run = (args: string[]) => execFileSync(process.execPath, args, { cwd, encoding: 'utf8' }).trim();
const NAMES = ['createStore', 'matchJobs', 'jobColumns', 'encodeJob', 'decodeJob'];

describe('built store-builder package', () => {
  it('pkg: the built package exports createStore, matchJobs, jobColumns, encodeJob and decodeJob from ESM and CJS', () => {
    const expected = NAMES.map(() => 'function').join(' ');
    expect(run(['--input-type=module', '-e', `import * as m from '@sureq/store-builder'; console.log(${JSON.stringify(NAMES)}.map((n) => typeof m[n]).join(' '))`])).toBe(expected);
    expect(run(['-e', `const m = require('@sureq/store-builder'); console.log(${JSON.stringify(NAMES)}.map((n) => typeof m[n]).join(' '))`])).toBe(expected);
  });
});
