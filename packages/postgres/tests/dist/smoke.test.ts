import { execFileSync } from 'node:child_process';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';

const cwd = resolve(import.meta.dirname, '../..');
const run = (args: string[]) => execFileSync(process.execPath, args, { cwd, encoding: 'utf8' }).trim();

// Builds a store without connecting, closes it, and prints what the package exports.
const probe = (load: string) => `${load}
const store = new PostgresStore({ connectionString: 'postgresql://127.0.0.1:1/none', listen: false });
store.close().then(() => console.log([store.contractVersion, typeof migrate, typeof status, typeof verify, schemaCompat.required].join(' ')));`;

describe('built postgres package', () => {
  it('pkg: built postgres package loads in ESM and CJS and builds a store without connecting', () => {
    expect(run(['--input-type=module', '-e', probe("import { PostgresStore, migrate, status, verify, schemaCompat } from '@sureq/postgres';")])).toBe('1 function function function 1');
    expect(run(['-e', probe("const { PostgresStore, migrate, status, verify, schemaCompat } = require('@sureq/postgres');")])).toBe('1 function function function 1');
  });

  it('pkg: built postgres package exports nothing beyond its public names', () => {
    const names = run(['--input-type=module', '-e', "import * as m from '@sureq/postgres'; console.log(Object.keys(m).sort().join(' '))"]);
    expect(names).toBe('PostgresStore migrate schemaCompat status verify');
  });

  it('pkg: the sureq-postgres bin prints its help', () => {
    expect(run(['dist/bin.js', '--help'])).toMatch(/sureq-postgres/);
  });
});
