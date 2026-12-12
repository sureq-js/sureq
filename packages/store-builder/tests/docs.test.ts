import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import ts from 'typescript';
import { describe, expect, it, onTestFinished } from 'vitest';

const here = import.meta.dirname;
const repo = resolve(here, '../../..');
const files = {
  page: join(repo, 'user-docs/04-stores/04-create-store.md'),
  kvPage: join(repo, 'user-docs/04-stores/05-key-value-store.md'),
  readme: join(repo, 'packages/store-builder/README.md'),
};
const text = (f: string): string => (existsSync(f) ? readFileSync(f, 'utf8') : '');

/** The member names of an interface declared in a source file, read with the TypeScript API. */
function interfaceMembers(file: string, name: string): string[] {
  const source = ts.createSourceFile(file, readFileSync(file, 'utf8'), ts.ScriptTarget.ES2022, true);
  const decl = source.statements.find((s): s is ts.InterfaceDeclaration => ts.isInterfaceDeclaration(s) && s.name.text === name);
  expect(decl, `interface ${name}`).toBeDefined();
  return decl!.members.flatMap((m) => (m.name && ts.isIdentifier(m.name) ? [m.name.text] : []));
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
    const options: ts.CompilerOptions = {
      strict: true, module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext, target: ts.ScriptTarget.ES2022,
      noEmit: true, skipLibCheck: true, exactOptionalPropertyTypes: true, noUncheckedIndexedAccess: true, types: ['node'],
      typeRoots: [join(repo, 'node_modules/@types')],
      paths: {
        '@sureq/core': [join(repo, 'packages/core/src/index.ts')],
        '@sureq/store-builder': [join(repo, 'packages/store-builder/src/index.ts')],
        '@sureq/store-test': [join(repo, 'packages/store-test/src/index.ts')],
      },
    };
    const program = ts.createProgram(samples, options);
    const diagnostics = ts.getPreEmitDiagnostics(program).filter((d) => d.file && samples.includes(d.file.fileName));
    expect(diagnostics.map((d) => `${d.file!.fileName}: ${ts.flattenDiagnosticMessageText(d.messageText, '\n')}`)).toEqual([]);
  });

  it('docs: the page lists every StoreTx operation', () => {
    const page = text(files.page);
    const members = interfaceMembers(join(here, '../src/types.ts'), 'StoreTx');
    expect(members).toHaveLength(10);
    for (const name of members) expect(page, name).toContain(`\`${name}\``);
  });

  it.each([['create-store', files.page], ['key-value', files.kvPage]])('docs: relative links on the %s page resolve', (_, file) => {
    const page = text(file);
    expect(page).not.toBe('');
    const links = [...page.matchAll(/\]\((?!https?:|#|mailto:)([^)\s#]+)(?:#[^)]*)?\)/g)].map((m) => m[1]!);
    expect(links.length).toBeGreaterThan(0);
    for (const link of links) expect(existsSync(resolve(dirname(file), link)), link).toBe(true);
  });
});
