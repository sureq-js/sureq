import { createHash } from 'node:crypto';
import { InvalidOptionError } from '@sureq/core';
import { MIGRATION_FILES, type MigrationFile } from './migrations.gen.js';

export interface Migration {
  version: number;
  name: string;
  sql: string;
  /** SHA-256, hex, of the file text. */
  checksum: string;
  transactional: boolean;
  additive: boolean;
}

const FILE_NAME = /^(\d{4})_([a-z0-9_]+)\.sql$/;
// Any case and indentation counts as an attempt at a directive, so a near miss is rejected instead of read as a comment.
const DIRECTIVE_PREFIX = /^--\s*sureq:/i;
const DIRECTIVE = /^--\s*sureq:(no-transaction|breaking|additive)\s*$/;
const DOLLAR_QUOTE = /\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/;

function bad(path: string, message: string): never {
  throw new InvalidOptionError('@sureq/postgres migrations', [{ path, code: 'invalid_value', message }]);
}

/** Reads one `NNNN_name.sql` file: the header directives, the checksum of the whole text. */
export function parseMigration(fileName: string, text: string): Migration {
  const match = FILE_NAME.exec(fileName);
  const version = match ? Number(match[1]) : 0;
  if (!match || version < 1) bad(fileName, 'Migration file name must look like 0001_name.sql (version from 1, lower-case name)');
  let transactional = true;
  let breaking = false;
  let additive = false;
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (line === '') continue;
    if (!line.startsWith('--')) break;
    if (!DIRECTIVE_PREFIX.test(line)) continue;
    const directive = DIRECTIVE.exec(line)?.[1];
    if (directive === 'no-transaction') transactional = false;
    else if (directive === 'breaking') breaking = true;
    else if (directive === 'additive') additive = true;
    else bad(fileName, `Unknown or malformed directive "${line}"; use exactly sureq:no-transaction, sureq:breaking or sureq:additive`);
  }
  if (breaking && additive) bad(fileName, 'A migration cannot be both sureq:breaking and sureq:additive');
  if (!breaking && !additive) bad(fileName, 'A migration must say -- sureq:additive or sureq:breaking in its header');
  // The no-transaction splitter cuts at every `;` at a line end, which would break a dollar-quoted body apart.
  if (!transactional && DOLLAR_QUOTE.test(text)) bad(fileName, 'A sureq:no-transaction migration cannot use dollar quotes ($$ or $tag$)');
  return {
    version,
    name: match[2] as string,
    sql: text,
    checksum: createHash('sha256').update(text).digest('hex'),
    transactional,
    additive,
  };
}

/** Parses a set of files and checks the versions run 1..n with no gap or repeat. */
export function buildMigrations(files: readonly MigrationFile[]): readonly Migration[] {
  const migrations = files.map((f) => parseMigration(f.fileName, f.text)).sort((a, b) => a.version - b.version);
  migrations.forEach((m, i) => {
    if (m.version !== i + 1) bad(`${String(m.version).padStart(4, '0')}_${m.name}.sql`, 'Migration versions must be gapless from 1');
  });
  return Object.freeze(migrations);
}

/** The migrations this package ships, embedded at build time. */
export const SHIPPED: readonly Migration[] = buildMigrations(MIGRATION_FILES);
