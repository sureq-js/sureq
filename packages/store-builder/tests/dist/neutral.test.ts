import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

const root = fileURLToPath(new URL('../../../..', import.meta.url));
const dist = join(root, 'packages/store-builder/dist');

describe('runtime: neutral output', () => {
  it('runtime: the built store-builder dist has no node: specifier, Buffer or process', () => {
    expect(existsSync(join(dist, 'index.js'))).toBe(true);
    const r = spawnSync(process.execPath, [join(root, 'scripts/check-neutral.mjs'), dist], { encoding: 'utf8' });
    expect(r.stdout + r.stderr).toBe('');
    expect(r.status).toBe(0);
  });
});
