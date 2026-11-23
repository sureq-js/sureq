import { InvalidOptionError } from '@sureq/core';

const MAX_IDENT_BYTES = 63;

/** Quotes a Postgres identifier: double quotes, inner quotes doubled, case and punctuation kept. */
export function quoteIdent(name: string): string {
  const problem =
    name.length === 0
      ? 'must not be empty'
      : name.includes('\0')
        ? 'must not contain a NUL character'
        : Buffer.byteLength(name, 'utf8') > MAX_IDENT_BYTES
          ? `must be at most ${MAX_IDENT_BYTES} bytes`
          : undefined;
  if (problem) {
    throw new InvalidOptionError('@sureq/postgres', [
      { path: 'schema', code: 'invalid_value', message: `A Postgres identifier ${problem}` },
    ]);
  }
  return `"${name.replace(/"/g, '""')}"`;
}
