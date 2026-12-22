import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { describe, expect, it, onTestFinished } from 'vitest';

const here = import.meta.dirname;
const repo = resolve(here, '../../..');
const files = {
  page: join(repo, 'user-docs/04-stores/06-create-store.md'),
  kvPage: join(repo, 'user-docs/04-stores/07-key-value-store.md'),
  readme: join(repo, 'packages/store-builder/README.md'),
};
const text = (f: string): string => (existsSync(f) ? readFileSync(f, 'utf8') : '');

// WHY: the tsc binary, not the compiler API: TypeScript 7 ships no JavaScript API, and CI checks both 5 and 7.
const tsc = join(repo, 'node_modules/.bin/tsc');

/** The member names of an interface declared in a source file: its two-space-indented `name(` or `name:` lines. */
function interfaceMembers(file: string, name: string): string[] {
  const body = new RegExp(`^export interface ${name}\\b[^{]*\\{\\n([\\s\\S]*?)^\\}`, 'm').exec(readFileSync(file, 'utf8'))?.[1];
  expect(body, `interface ${name}`).toBeDefined();
  return [...body!.matchAll(/^ {2}(\w+)\??[(:]/gm)].map((m) => m[1]!);
}

describe('docs', () => {
  it('docs: the create-store page has its sections in order', () => {
    const titles = [...text(files.page).matchAll(/^## (.+)$/gm)].map((m) => m[1]);
    expect(titles).toEqual([
      'When to use it', 'Install', 'A store in 13 functions', 'Tables you need', 'The rules your transact must keep', 'Starting with matchJobs',
      'Wake-ups', 'Capabilities', 'Running the conformance suite', 'When to write the full contract instead',
    ]);
  });

  it('docs: the key-value page has its sections in order', () => {
    const titles = [...text(files.kvPage).matchAll(/^## (.+)$/gm)].map((m) => m[1]);
    expect(titles).toEqual([
      'What your database must give', 'Which databases fit', 'Keys and values', 'The backend', 'Transactions: locks or retries', 'The clock',
      'Faster scans', 'Running the conformance suite',
    ]);
  });

  it("docs: the key-value page's backend sample is tests/helpers/kv-backend.ts", () => {
    const section = text(files.kvPage).split(/^## The backend$/m)[1]?.split(/^## /m)[0] ?? '';
    const sample = /^```ts\n([\s\S]*?)^```/m.exec(section)?.[1];
    expect(sample, 'a ts block under ## The backend').toBeDefined();
    const file = readFileSync(join(here, 'helpers/kv-backend.ts'), 'utf8').replace("from '../../src/index.js'", "from '@sureq/store-builder'");
    expect(sample!.trim()).toBe(file.trim());
  });

  // a full type-check of core and the builder from source: seconds alone, longer under coverage beside other test files
  it('docs: code samples on the create-store and key-value pages and the package README compile', { timeout: 60_000 }, () => {
    const dir = mkdtempSync(join(tmpdir(), 'builder-docs-'));
    onTestFinished(() => rmSync(dir, { recursive: true, force: true }));
    expect(text(files.kvPage), 'the key-value page').not.toBe('');
    const samples: string[] = [];
    for (const file of [files.page, files.kvPage, files.readme]) {
      for (const m of text(file).matchAll(/^```ts\n([\s\S]*?)^```/gm)) {
        const path = join(dir, `sample${samples.length}.ts`);
        // Each sample is its own module: give it an export so top-level names do not collide.
        writeFileSync(path, /^(import|export) /m.test(m[1]!) ? m[1]! : `${m[1]!}\nexport {};\n`);
        samples.push(path);
      }
    }
    expect(samples.length).toBeGreaterThanOrEqual(3);
    const compilerOptions = {
      strict: true, module: 'nodenext', moduleResolution: 'nodenext', target: 'es2023', noEmit: true, skipLibCheck: true,
      exactOptionalPropertyTypes: true, noUncheckedIndexedAccess: true, types: ['node'], typeRoots: [join(repo, 'node_modules/@types')],
      paths: {
        '@sureq/core': [join(repo, 'packages/core/src/index.ts')],
        '@sureq/store-builder': [join(repo, 'packages/store-builder/src/index.ts')],
        '@sureq/store-test': [join(repo, 'packages/store-test/src/index.ts')],
      },
    };
    writeFileSync(join(dir, 'tsconfig.json'), JSON.stringify({ compilerOptions, files: samples }));
    const r = spawnSync(tsc, ['-p', join(dir, 'tsconfig.json'), '--pretty', 'false'], { cwd: dir, encoding: 'utf8' });
    // Errors in the samples only, whatever path form tsc prints; core and the builder are type-checked by their own packages.
    const errors = `${r.stdout}${r.stderr}`.split('\n').filter((l) => /(^|\/)sample\d+\.ts\(/.test(l));
    expect(errors).toEqual([]);
    expect(r.error).toBeUndefined();
  });

  it('docs: the page lists every StoreTx operation', () => {
    const page = text(files.page);
    const members = interfaceMembers(join(here, '../src/types.ts'), 'StoreTx');
    expect(members).toHaveLength(12); // ten required ones and the optional countJobs and scanRetention
    for (const name of members) expect(page, name).toContain(`\`${name}\``);
  });

  it.each([['create-store', files.page], ['key-value', files.kvPage]])('docs: relative links on the %s page resolve', (_, file) => {
    const page = text(file);
    expect(page).not.toBe('');
    const links = [...page.matchAll(/\]\((?!https?:|#|mailto:)([^)\s#]+)(?:#[^)]*)?\)/g)].map((m) => m[1]!);
    expect(links.length).toBeGreaterThan(0);
    for (const link of links) expect(existsSync(resolve(dirname(file), link)), link).toBe(true);
  });

  it('docs: the guides point to createStore backends and keep the text rule', () => {
    // The store template is a hand-written 37-method store, not a createStore backend.
    expect(text(files.page)).not.toContain('examples/store-template');
    // The builder refuses lone surrogates in every name, so no key a backend escapes can hold one.
    expect(text(files.kvPage)).not.toContain('SureQ accepts such ids');
  });
});
