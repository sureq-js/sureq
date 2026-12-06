import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { buildMigrations, parseMigration, SHIPPED } from '../src/migrations/files.js';
// @ts-expect-error plain script without types
import { collect, render } from '../scripts/gen-migrations.mjs';
import { fixtureSet } from './helpers/migrations.js';

const here = (p: string) => fileURLToPath(new URL(p, import.meta.url));

describe('migration files', () => {
  it('the generated list is up to date with src/migrations/sql', () => {
    const generated = readFileSync(here('../src/migrations/migrations.gen.ts'), 'utf8');
    expect(generated).toBe(render(here('../src/migrations/sql')));
    expect(SHIPPED.map((m) => m.version)).toEqual(Array.from({ length: SHIPPED.length }, (_, i) => i + 1));
  });

  it('a .sql file is embedded through the generator and parses to the same migration', () => {
    const dir = here('./fixtures/migrations/embed');
    const files = collect(dir) as { fileName: string; text: string }[];
    const rendered = render(dir) as string;
    expect(rendered).toContain(JSON.stringify(files[0]?.text));
    const [m] = buildMigrations(files);
    expect(m).toMatchObject({ version: 1, name: 'embed', transactional: true, additive: true });
    expect(m?.sql).toBe(readFileSync(join(dir, '0001_embed.sql'), 'utf8'));
    expect(m?.checksum).toMatch(/^[0-9a-f]{64}$/);
    expect(fixtureSet('embed')[0]?.checksum).toBe(m?.checksum);
  });

  it('the generator reads only .sql files and is deterministic', () => {
    const dir = mkdtempSync(join(tmpdir(), 'sureq-gen-'));
    try {
      writeFileSync(join(dir, '0001_a.sql'), 'SELECT 1;\n');
      writeFileSync(join(dir, 'notes.txt'), 'ignored');
      expect(render(dir)).toBe(render(dir));
      expect((collect(dir) as unknown[]).length).toBe(1);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('parseMigration reads headers, checksum and rejects bad names and gaps', () => {
    const m = parseMigration('0002_more_things.sql', '-- sureq:no-transaction\n-- sureq:breaking\nSELECT 1;\n');
    expect(m).toMatchObject({ version: 2, name: 'more_things', transactional: false, additive: false });
    expect(parseMigration('0001_a.sql', '-- sureq:additive\nSELECT 1;').additive).toBe(true);
    expect(() => parseMigration('1_a.sql', 'x')).toThrow(/migration file name/i);
    expect(() => parseMigration('0001_A.sql', 'x')).toThrow(/migration file name/i);
    expect(() => parseMigration('0000_a.sql', 'x')).toThrow(/migration file name/i);
    expect(() => parseMigration('0001_a.sql', '-- sureq:wat\nx')).toThrow(/sureq:wat/);
    expect(() => parseMigration('0001_a.sql', '-- sureq:breaking\n-- sureq:additive\nx')).toThrow();
    expect(() => buildMigrations([{ fileName: '0002_a.sql', text: '-- sureq:additive\nx' }])).toThrow(/gapless/i);
    expect(() => buildMigrations([{ fileName: '0001_a.sql', text: '-- sureq:additive\nx' }, { fileName: '0001_b.sql', text: '-- sureq:additive\ny' }])).toThrow(/gapless/i);
  });
});
