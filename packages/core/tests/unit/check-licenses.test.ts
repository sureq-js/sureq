import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { repoRoot } from '../helpers/dev-docs.js';

/**
 * Runs the licence check over a packages dir holding one package with `pkg` as its manifest; `installed`, when given,
 * is the node_modules the check reads peers from, as name to licence.
 */
const check = (pkg: Record<string, unknown>, installed?: Record<string, string>) => {
  const dir = mkdtempSync(join(tmpdir(), 'sureq-licences-'));
  mkdirSync(join(dir, 'packages', 'a'), { recursive: true });
  writeFileSync(join(dir, 'packages', 'a', 'package.json'), JSON.stringify({ name: '@sureq/a', license: 'MIT', ...pkg }));
  const args = [join(repoRoot, 'scripts/check-licenses.mjs'), join(dir, 'packages')];
  if (installed) {
    for (const [name, license] of Object.entries(installed)) {
      mkdirSync(join(dir, 'node_modules', name), { recursive: true });
      writeFileSync(join(dir, 'node_modules', name, 'package.json'), JSON.stringify({ name, license }));
    }
    mkdirSync(join(dir, 'node_modules'), { recursive: true });
    args.push(join(dir, 'node_modules'));
  }
  const r = spawnSync(process.execPath, args, { encoding: 'utf8' });
  return { status: r.status, err: r.stderr };
};

describe('check-licenses', () => {
  it('licences: the repo packages pass', () => {
    expect(spawnSync(process.execPath, [join(repoRoot, 'scripts/check-licenses.mjs')], { encoding: 'utf8' }).status).toBe(0);
  });

  it('licences: a @sureq peer and the named driver peer pass; any other peer or a runtime dependency fails', () => {
    expect(check({ peerDependencies: { '@sureq/core': '^1.0.0', pg: '>=8.11' } }).status).toBe(0);
    // the driver's types: the store's declarations name pg's Pool
    expect(check({ peerDependencies: { pg: '^8.11.0', '@types/pg': '^8.11.0' } }, { pg: 'MIT', '@types/pg': 'MIT' }).status).toBe(0);
    expect(check({ peerDependencies: { mysql2: '*' } })).toMatchObject({ status: 1, err: expect.stringContaining('peer dependency mysql2 is not allowed') });
    expect(check({ dependencies: { pg: '*' } })).toMatchObject({ status: 1, err: expect.stringContaining('runtime dependency pg is not allowed') });
    expect(check({ license: 'GPL-3.0' })).toMatchObject({ status: 1, err: expect.stringContaining('licence GPL-3.0 is not allowed') });
  });

  it('licences: a named driver peer that is not installed, or is under a disallowed licence, fails', () => {
    const peer = { peerDependencies: { pg: '>=8.11' } };
    expect(check(peer, { pg: 'MIT' }).status).toBe(0);
    expect(check(peer, {})).toMatchObject({ status: 1, err: expect.stringContaining('peer dependency pg has licence (not installed)') });
    expect(check(peer, { pg: 'GPL-3.0' })).toMatchObject({ status: 1, err: expect.stringContaining('peer dependency pg has licence GPL-3.0') });
  });
});
