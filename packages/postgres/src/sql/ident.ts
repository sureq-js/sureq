import { createHash } from 'node:crypto';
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

const PLAIN_NAME = /^[A-Za-z_][A-Za-z0-9_$]*$/;

/** Checks a schema name the store can open: a plain identifier of at most 63 bytes. Returns it quoted. */
export function quoteSchema(name: string): string {
  if (typeof name !== 'string' || !PLAIN_NAME.test(name)) {
    throw new InvalidOptionError('@sureq/postgres', [
      { path: 'schema', code: 'invalid_value', message: 'schema must be a plain identifier: letters, digits, _ and $, not starting with a digit' },
    ]);
  }
  return quoteIdent(name);
}

/**
 * The LISTEN/NOTIFY channel of one queue: `sureq_` and the first 24 hex digits of the SHA-1 of the schema, a NUL, the
 * namespace, a NUL and the queue. Channels are per database, so the schema keeps two installs on one database apart.
 * Short and plain, so it is a valid identifier whatever the names hold.
 */
export function channelName(schema: string, namespace: string, queue: string): string {
  return `sureq_${createHash('sha1').update(`${schema}\0${namespace}\0${queue}`, 'utf8').digest('hex').slice(0, 24)}`;
}
