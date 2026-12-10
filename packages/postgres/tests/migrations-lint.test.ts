import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { lintMigrations } from '../scripts/lint-migrations.mjs';

const minor = { major: false };
const major = { major: true };
const additive = (sql: string) => `-- sureq:additive\n${sql}\n`;
const file = (sql: string, name = '0002_change.sql') => [{ name, sql }];

describe('migrations lint', () => {
  it('upgrade: migrations-lint rejects DROP, RENAME, type change and NOT NULL without default in a minor', () => {
    const cases: [string, string][] = [
      ['DROP', 'ALTER TABLE jobs DROP COLUMN note;'],
      ['RENAME', 'ALTER TABLE jobs RENAME COLUMN note TO memo;'],
      ['ALTER COLUMN TYPE', 'ALTER TABLE jobs ALTER COLUMN note TYPE bigint;'],
      ['SET NOT NULL', 'ALTER TABLE jobs ALTER COLUMN note SET NOT NULL;'],
      ['ADD COLUMN NOT NULL without DEFAULT', 'ALTER TABLE jobs ADD COLUMN note text NOT NULL;'],
    ];
    for (const [construct, sql] of cases) {
      const errors = lintMigrations(file(sql), minor);
      expect(errors, construct).toHaveLength(1);
      expect(errors[0]).toContain('0002_change.sql');
      expect(errors[0]).toContain(construct);
    }
  });

  it('upgrade: migrations-lint allows -- sureq:breaking only in a major', () => {
    const sql = '-- sureq:breaking\nALTER TABLE jobs DROP COLUMN note;\n';
    expect(lintMigrations(file(sql), major)).toEqual([]);
    const errors = lintMigrations(file(sql), minor);
    expect(errors.some((e) => e.includes('sureq:breaking'))).toBe(true);
  });

  it('upgrade: migrations-lint ignores comments and strings', () => {
    const sql = additive(
      [
        '-- DROP TABLE nothing; RENAME',
        "/* ALTER TABLE x DROP COLUMN y;\n   SET NOT NULL */",
        "INSERT INTO t VALUES ('drop table x', 'it''s a rename', 'ALTER COLUMN a TYPE int');",
        'CREATE TABLE "drop" (a int);',
      ].join('\n'),
    );
    expect(lintMigrations(file(sql), minor)).toEqual([]);
  });

  it('upgrade: migrations-lint matches case-insensitively on word boundaries', () => {
    expect(lintMigrations(file('alter table jobs drop column note;'), minor)).toHaveLength(1);
    expect(lintMigrations(file(additive('CREATE TABLE dropped_items (renamed int, undrop int);')), minor)).toEqual([]);
  });

  it('upgrade: ADD COLUMN NOT NULL with DEFAULT passes', () => {
    const sql = additive('ALTER TABLE jobs ADD COLUMN note text NOT NULL DEFAULT \'\';');
    expect(lintMigrations(file(sql), minor)).toEqual([]);
    const mixed = 'ALTER TABLE jobs ADD COLUMN a int NOT NULL DEFAULT 0, ADD COLUMN b int NOT NULL;';
    expect(lintMigrations(file(mixed), minor)).toHaveLength(1);
  });

  it('upgrade: DROP INDEX CONCURRENTLY IF EXISTS in a no-transaction file is still a DROP', () => {
    const sql = '-- sureq:no-transaction\nDROP INDEX CONCURRENTLY IF EXISTS jobs_old;\n';
    const errors = lintMigrations(file(sql), minor);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toContain('DROP');
  });

  it('upgrade: migrations-lint checks the additive header against the code, and every shipped migration passes', () => {
    const withDrop = lintMigrations(file(additive('ALTER TABLE jobs DROP COLUMN note;')), minor);
    expect(withDrop.length).toBeGreaterThan(0);
    expect(withDrop.some((e) => e.includes('sureq:additive'))).toBe(true);
    const missing = lintMigrations(file('CREATE INDEX i ON jobs (id);'), minor);
    expect(missing).toHaveLength(1);
    expect(missing[0]).toContain('sureq:additive');
    expect(lintMigrations(file('-- sureq:breaking\n-- sureq:additive\nSELECT 1;'), major).length).toBeGreaterThan(0);

    const dir = fileURLToPath(new URL('../src/migrations/sql', import.meta.url));
    const real = readdirSync(dir)
      .filter((n) => n.endsWith('.sql'))
      .sort()
      .map((name) => ({ name, sql: readFileSync(join(dir, name), 'utf8') }));
    expect(real.length).toBeGreaterThan(0);
    expect(lintMigrations(real, minor)).toEqual([]);
  });

  it('upgrade: migrations-lint reads backslash escapes in E strings', () => {
    const errors = lintMigrations(file("SELECT E'it\\'s'; ALTER TABLE t DROP COLUMN c;"), minor);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toContain('DROP');
    expect(lintMigrations(file(additive("SELECT E'a\\'drop\\'b';")), minor)).toEqual([]);
  });

  it('upgrade: migrations-lint finds ADD COLUMN NOT NULL inside a DO block', () => {
    const sql = 'DO $$ BEGIN ALTER TABLE t ADD COLUMN c int NOT NULL; END $$;';
    const errors = lintMigrations(file(sql), minor);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toContain('ADD COLUMN NOT NULL without DEFAULT');
  });

  it('upgrade: an apostrophe inside a dollar-quoted body does not hide what follows it', () => {
    for (const sql of ["SELECT $$it's$$; ALTER TABLE t DROP COLUMN c;", "SELECT $q$it's$q$; ALTER TABLE t DROP COLUMN c;"]) {
      const errors = lintMigrations(file(sql), minor);
      expect(errors, sql).toHaveLength(1);
      expect(errors[0]).toContain('DROP');
    }
  });

  it('upgrade: a dollar-quoted body is still read as code, quotes and all', () => {
    const errors = lintMigrations(file("DO $body$ BEGIN RAISE NOTICE 'it''s'; ALTER TABLE t DROP COLUMN c; END $body$;"), minor);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toContain('DROP');
    // a positional parameter or a dollar inside a name is not a dollar quote
    const plain = "PREPARE p(int) AS SELECT $1 + 1; CREATE TABLE a$b$ (c int); SELECT 'x$y$';";
    expect(lintMigrations(file(additive(plain)), minor)).toEqual([]);
  });

  it('upgrade: a comment opener inside a string in a dollar-quoted body does not hide what follows it', () => {
    for (const opener of ['--', '/*']) {
      const sql = `DO $$ BEGIN PERFORM '${opener}'; ALTER TABLE t DROP COLUMN c; END $$;`;
      const errors = lintMigrations(file(sql), minor);
      expect(errors, sql).toHaveLength(1);
      expect(errors[0]).toContain('DROP');
    }
  });
});
