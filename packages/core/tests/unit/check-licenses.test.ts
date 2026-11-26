import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { repoRoot } from '../helpers/dev-docs.js';

/** Runs the licence check over a packages dir holding one package with `pkg` as its manifest. */
const check = (pkg: Record<string, unknown>) => {
  const dir = mkdtempSync(join(tmpdir(), 'sureq-licences-'));
  mkdirSync(join(dir, 'a'));
  writeFileSync(join(dir, 'a', 'package.json'), JSON.stringify({ name: '@sureq/a', license: 'MIT', ...pkg }));
  const r = spawnSync(process.execPath, [join(repoRoot, 'scripts/check-licenses.mjs'), dir], { encoding: 'utf8' });
  return { status: r.status, err: r.stderr };
};

describe('check-licenses', () => {
  it('licences: the repo packages pass', () => {
    expect(spawnSync(process.execPath, [join(repoRoot, 'scripts/check-licenses.mjs')], { encoding: 'utf8' }).status).toBe(0);
  });

  it('licences: a @sureq peer and the named driver peer pass; any other peer or a runtime dependency fails', () => {
    expect(check({ peerDependencies: { '@sureq/core': '^1.0.0', pg: '>=8.11' } }).status).toBe(0);
    expect(check({ peerDependencies: { mysql2: '*' } })).toMatchObject({ status: 1, err: expect.stringContaining('peer dependency mysql2 is not allowed') });
    expect(check({ dependencies: { pg: '*' } })).toMatchObject({ status: 1, err: expect.stringContaining('runtime dependency pg is not allowed') });
    expect(check({ license: 'GPL-3.0' })).toMatchObject({ status: 1, err: expect.stringContaining('licence GPL-3.0 is not allowed') });
  });
});
