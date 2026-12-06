import { hostname } from 'node:os';
import type { Pool } from 'pg';
import { InvalidOptionError, type ConfigIssue } from '@sureq/core';
import { quoteIdent } from './sql/ident.js';

/** Something the store noticed that does not stop it from working, such as an untested server version. */
export interface PostgresStoreWarning {
  /** A stable name for the warning, such as `'PG_SYNCHRONOUS_COMMIT_OFF'`. */
  code: string;
  /** What was noticed, in words. */
  message: string;
}

/** Options of `PostgresStore`. Give exactly one of `pool` and `connectionString`. */
export interface PostgresStoreOptions {
  /** A `pg` pool you own; the store never ends it. Its own connection settings apply to every query. */
  pool?: Pool;
  /** Where to connect; the store creates a pool and ends it on `close`. */
  connectionString?: string;
  /** The schema the migrations created. Default `'sureq'`. */
  schema?: string;
  /** Wake-ups through LISTEN/NOTIFY. Default `true`; give a `connectionString` to listen on a direct connection. */
  listen?: boolean | { connectionString?: string };
  /** Server-side limit of each statement on connections the store creates; `0` turns it off. Default 30 000. */
  statementTimeoutMs?: number;
  /** How long wake notifications are coalesced. Default 10. */
  wakeCoalesceMs?: number;
  /** `application_name` of connections the store creates. Default `'sureq:<host>:<pid>'`. */
  applicationName?: string;
  /** How long a finishing write stays repeatable after its job record was deleted; must exceed the longest lease. Default 600 000. */
  finalsTtlMs?: number;
  /** Called for each warning. Default: warnings are dropped. */
  onWarning?: (warning: PostgresStoreWarning) => void;
}

/** The options with every default filled in. */
export interface ResolvedOptions {
  pool?: Pool;
  connectionString?: string;
  schema: string;
  listen: false | { connectionString?: string };
  statementTimeoutMs: number;
  wakeCoalesceMs: number;
  applicationName: string;
  finalsTtlMs: number;
  onWarning: (warning: PostgresStoreWarning) => void;
  clock?: () => number;
}

const SCOPE = '@sureq/postgres';
const KEYS = [
  'pool', 'connectionString', 'schema', 'listen', 'statementTimeoutMs', 'wakeCoalesceMs', 'applicationName', 'finalsTtlMs',
  'onWarning', 'clock',
] as const;
const LISTEN_KEYS = ['connectionString'] as const;
const MAX_NAME_BYTES = 63;
const SCHEMA_NAME = /^[A-Za-z_][A-Za-z0-9_$]*$/;

/** The closest candidate within two edits, for "did you mean". */
function closest(name: string, candidates: readonly string[]): string | undefined {
  let best: string | undefined;
  let bestDistance = 3;
  for (const c of [...candidates].sort()) {
    const d = distance(name, c);
    if (d < bestDistance) [best, bestDistance] = [c, d];
  }
  return best;
}

function distance(a: string, b: string): number {
  let prev = Array.from({ length: b.length + 1 }, (_, j) => j);
  for (let i = 1; i <= a.length; i++) {
    const cur = [i];
    for (let j = 1; j <= b.length; j++) {
      cur[j] = Math.min((prev[j] as number) + 1, (cur[j - 1] as number) + 1, (prev[j - 1] as number) + (a[i - 1] === b[j - 1] ? 0 : 1));
    }
    prev = cur;
  }
  return prev[b.length] as number;
}

function unknownKeys(input: Record<string, unknown>, known: readonly string[], prefix: string, issues: ConfigIssue[]): void {
  for (const key of Object.keys(input)) {
    if (known.includes(key)) continue;
    const suggestion = closest(key, known);
    issues.push({
      path: prefix + key,
      code: 'unknown_option',
      message: `unknown option${suggestion ? ` (did you mean "${suggestion}"?)` : ''}`,
      ...(suggestion && { suggestion }),
    });
  }
}

function truncateBytes(text: string, max: number): string {
  let out = '';
  let bytes = 0;
  for (const ch of text) {
    bytes += Buffer.byteLength(ch, 'utf8');
    if (bytes > max) break;
    out += ch;
  }
  return out;
}

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
const isPool = (v: unknown): v is Pool => isObject(v) && typeof v['connect'] === 'function' && typeof v['query'] === 'function';

/** Checks the options and fills in the defaults; every problem is reported in one `InvalidOptionError`. */
export function resolveOptions(input: PostgresStoreOptions): ResolvedOptions {
  if (!isObject(input)) {
    throw new InvalidOptionError(SCOPE, [{ path: 'options', code: 'invalid_type', message: 'options must be an object' }]);
  }
  const o = input as Record<string, unknown>;
  const issues: ConfigIssue[] = [];
  const add = (path: string, code: ConfigIssue['code'], message: string): void => void issues.push({ path, code, message });
  unknownKeys(o, KEYS, '', issues);

  if ((o['pool'] === undefined) === (o['connectionString'] === undefined)) {
    add('pool', 'conflict', 'Give exactly one of pool or connectionString');
  } else if (o['pool'] !== undefined && !isPool(o['pool'])) {
    add('pool', 'invalid_type', 'pool must be a pg Pool');
  } else if (o['connectionString'] !== undefined && (typeof o['connectionString'] !== 'string' || o['connectionString'] === '')) {
    add('connectionString', 'invalid_type', 'connectionString must be a non-empty string');
  }

  const schema = o['schema'] === undefined ? 'sureq' : o['schema'];
  if (typeof schema !== 'string') add('schema', 'invalid_type', 'schema must be a string');
  else if (!SCHEMA_NAME.test(schema)) {
    add('schema', 'invalid_value', 'schema must be a plain identifier: letters, digits, _ and $, not starting with a digit');
  } else {
    try {
      quoteIdent(schema);
    } catch (error) {
      issues.push(...(error as InvalidOptionError).issues);
    }
  }

  let listen: ResolvedOptions['listen'] = {};
  const rawListen = o['listen'];
  if (rawListen === false) listen = false;
  else if (rawListen === undefined || rawListen === true) listen = {};
  else if (isObject(rawListen)) {
    unknownKeys(rawListen, LISTEN_KEYS, 'listen.', issues);
    const cs = rawListen['connectionString'];
    if (cs !== undefined && (typeof cs !== 'string' || cs === '')) add('listen.connectionString', 'invalid_type', 'listen.connectionString must be a non-empty string');
    listen = typeof cs === 'string' ? { connectionString: cs } : {};
  } else add('listen', 'invalid_type', 'listen must be a boolean or { connectionString }');

  const integer = (key: string, fallback: number, min: number, max = Number.MAX_SAFE_INTEGER): number => {
    const v = o[key] === undefined ? fallback : o[key];
    if (typeof v !== 'number' || !Number.isSafeInteger(v)) add(key, 'invalid_type', `${key} must be an integer`);
    else if (v < min) add(key, 'out_of_range', `${key} must be at least ${min}`);
    else if (v > max) add(key, 'out_of_range', `${key} must be at most ${max}`);
    return v as number;
  };
  const statementTimeoutMs = integer('statementTimeoutMs', 30_000, 0);
  const wakeCoalesceMs = integer('wakeCoalesceMs', 10, 0, 60_000);
  const finalsTtlMs = integer('finalsTtlMs', 600_000, 60_000);

  const applicationName = o['applicationName'] === undefined ? `sureq:${hostname()}:${process.pid}` : o['applicationName'];
  if (typeof applicationName !== 'string') add('applicationName', 'invalid_type', 'applicationName must be a string');

  for (const key of ['onWarning', 'clock'] as const) {
    if (o[key] !== undefined && typeof o[key] !== 'function') add(key, 'invalid_type', `${key} must be a function`);
  }

  if (issues.length > 0) throw new InvalidOptionError(SCOPE, issues);
  return {
    ...(o['pool'] !== undefined && { pool: o['pool'] as Pool }),
    ...(o['connectionString'] !== undefined && { connectionString: o['connectionString'] as string }),
    schema: schema as string,
    listen,
    statementTimeoutMs,
    wakeCoalesceMs,
    applicationName: truncateBytes(applicationName as string, MAX_NAME_BYTES),
    finalsTtlMs,
    onWarning: (o['onWarning'] as ResolvedOptions['onWarning'] | undefined) ?? (() => {}),
    ...(o['clock'] !== undefined && { clock: o['clock'] as () => number }),
  };
}
