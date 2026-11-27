// Enforces expand-only migrations: a minor release must leave the schema usable by pods still running the previous
// release. Self-contained (the runner's header parser is TypeScript and not reachable from a plain script), so the
// header rules here mirror src/migrations/files.ts.
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const DIRECTIVE_PREFIX = /^--\s*sureq:/i;
const DIRECTIVE = /^--\s*sureq:(no-transaction|breaking|additive)\s*$/;

/** The header directives of a file: the leading comment lines, as the runner reads them. */
function headerOf(sql) {
  const found = { additive: false, breaking: false, malformed: [] };
  for (const raw of sql.split(/\r?\n/)) {
    const line = raw.trim();
    if (line === '') continue;
    if (!line.startsWith('--')) break;
    if (!DIRECTIVE_PREFIX.test(line)) continue;
    const directive = DIRECTIVE.exec(line)?.[1];
    if (directive === 'additive') found.additive = true;
    else if (directive === 'breaking') found.breaking = true;
    else if (directive === undefined) found.malformed.push(line);
  }
  return found;
}

const DOLLAR_TAG = /\$(?:[A-Za-z_\u0080-\uffff][\w\u0080-\uffff]*)?\$/y;

/**
 * The SQL with comments removed and string and quoted-identifier contents emptied, so only code is matched.
 * A dollar-quoted body (`$$...$$`, `$tag$...$tag$`) is kept as code, since a DO block or function body runs, but its
 * quotes and comment openers are plain characters there: an apostrophe, `--` or `/*` inside one cannot open a string
 * or comment that hides what follows. A construct commented out inside a body is still reported, the safe side.
 */
function strip(sql, quotesAreCode = false) {
  let out = '';
  let i = 0;
  while (i < sql.length) {
    const c = sql[i];
    const next = sql[i + 1];
    DOLLAR_TAG.lastIndex = i;
    // `$1` is a parameter and `a$b$` a name, so a tag starts only where no word or dollar comes right before it
    const tag = !quotesAreCode && c === '$' && !/[\w$]/.test(sql[i - 1] ?? '') ? DOLLAR_TAG.exec(sql)?.[0] : undefined;
    if (tag !== undefined) {
      const end = sql.indexOf(tag, i + tag.length);
      const bodyEnd = end === -1 ? sql.length : end;
      out += ` ${strip(sql.slice(i + tag.length, bodyEnd), true)} `;
      i = end === -1 ? sql.length : end + tag.length;
    } else if (!quotesAreCode && c === '-' && next === '-') {
      while (i < sql.length && sql[i] !== '\n') i++;
    } else if (!quotesAreCode && c === '/' && next === '*') {
      const end = sql.indexOf('*/', i + 2);
      i = end === -1 ? sql.length : end + 2;
      out += ' ';
    } else if (!quotesAreCode && (c === "'" || c === '"')) {
      // E'...' is an escape-string literal: a backslash escapes the next character.
      const escapes = c === "'" && /^[eE]$/.test(sql[i - 1] ?? '') && !/\w/.test(sql[i - 2] ?? '');
      i++;
      while (i < sql.length) {
        if (escapes && sql[i] === '\\') i += 2;
        else if (sql[i] === c) {
          if (sql[i + 1] === c) i += 2;
          else break;
        } else i++;
      }
      i++;
      out += c + c;
    } else {
      out += c;
      i++;
    }
  }
  return out;
}

/** Splits at commas outside parentheses. */
function topLevelParts(text) {
  const parts = [];
  let depth = 0;
  let start = 0;
  for (let i = 0; i < text.length; i++) {
    if (text[i] === '(') depth++;
    else if (text[i] === ')') depth--;
    else if (text[i] === ',' && depth === 0) {
      parts.push(text.slice(start, i));
      start = i + 1;
    }
  }
  parts.push(text.slice(start));
  return parts;
}

const IDENT = '(?:\\w+|"")';
const CONSTRUCTS = [
  ['DROP', /\bDROP\b/gi],
  ['RENAME', /\bRENAME\b/gi],
  ['ALTER COLUMN TYPE', new RegExp(`\\bALTER\\s+(?:COLUMN\\s+)?${IDENT}\\s+(?:SET\\s+DATA\\s+)?TYPE\\b`, 'gi')],
  ['SET NOT NULL', /\bSET\s+NOT\s+NULL\b/gi],
];
const ADD_COLUMN = /\bADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?(?!CONSTRAINT\b|PRIMARY\b|UNIQUE\b|CHECK\b|FOREIGN\b|EXCLUDE\b)/i;

/** The constructs a file's code uses that break an older release, one entry per occurrence. */
function constructsIn(sql) {
  const code = strip(sql);
  const found = [];
  for (const [label, re] of CONSTRUCTS) for (const _ of code.matchAll(re)) found.push(label);
  for (const statement of code.split(';')) {
    // Not anchored at the statement start: a DO block holds ALTER TABLE after its opening words.
    const at = statement.search(/\bALTER\s+TABLE\b/i);
    if (at === -1) continue;
    for (const part of topLevelParts(statement.slice(at))) {
      if (ADD_COLUMN.test(part) && /\bNOT\s+NULL\b/i.test(part) && !/\bDEFAULT\b/i.test(part)) found.push('ADD COLUMN NOT NULL without DEFAULT');
    }
  }
  return found;
}

/**
 * Lints migration files. `major` is true only for a major release, where `-- sureq:breaking` is allowed.
 * Returns one message per problem; an empty list means the files pass.
 */
export function lintMigrations(files, opts) {
  const errors = [];
  for (const { name, sql } of files) {
    const header = headerOf(sql);
    const found = constructsIn(sql);
    for (const line of header.malformed) errors.push(`${name}: unknown or malformed directive "${line}"`);
    if (header.breaking && header.additive) {
      errors.push(`${name}: sureq:breaking and sureq:additive cannot appear together`);
      continue;
    }
    if (header.breaking) {
      if (!opts.major) errors.push(`${name}: sureq:breaking is only allowed in a major release`);
      continue;
    }
    for (const construct of found) errors.push(`${name}: ${construct} is not allowed in a minor release; it breaks pods still on the previous release`);
    if (found.length > 0 && header.additive) errors.push(`${name}: header says sureq:additive but the file uses ${[...new Set(found)].join(', ')}`);
    if (found.length === 0 && !header.additive) errors.push(`${name}: missing the sureq:additive header`);
  }
  return errors;
}

/** A major release has minor and patch 0 and a major above 1; the first major has no earlier migration to break. */
export function isMajor(version) {
  const m = /^(\d+)\.(\d+)\.(\d+)/.exec(version);
  return m !== null && Number(m[2]) === 0 && Number(m[3]) === 0 && Number(m[1]) > 1;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const sqlDir = fileURLToPath(new URL('../src/migrations/sql', import.meta.url));
  const pkg = JSON.parse(readFileSync(fileURLToPath(new URL('../package.json', import.meta.url)), 'utf8'));
  const files = readdirSync(sqlDir)
    .filter((n) => n.endsWith('.sql'))
    .sort()
    .map((name) => ({ name, sql: readFileSync(join(sqlDir, name), 'utf8') }));
  const errors = lintMigrations(files, { major: isMajor(pkg.version) });
  for (const e of errors) console.error(e);
  if (errors.length > 0) process.exit(1);
}
