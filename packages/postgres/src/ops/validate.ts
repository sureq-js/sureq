import { EXT_MAX_BYTES, MAX_LIST_IDS, StoreRequestError } from '@sureq/core';
import type {
  CancelRequest, ChangedSinceRequest, ClaimRequest, CleanRequest, CompleteRequest, FailRequest, GetAttemptsRequest, ListByIdsRequest, ListRequest, NewJob, ObliterateRequest,
  Payload, RedriveRequest, ReleaseRequest, RenewRequest, Scope, SetProgressRequest, SweepRequest, UpdateRequest,
} from '@sureq/core';

// Request checks: each throws StoreRequestError before anything is sent to the database. They follow the rules the
// memory store applies, which core does not export.

/** The longest namespace, queue, worker id or claim name, in UTF-8 bytes; a btree index entry holds about 2.7 KB. */
export const MAX_NAME_BYTES = 255;

const SCOPE_KEYS = ['namespace', 'queue'];
const NEW_JOB_KEYS = [
  'id', 'name', 'data', 'dataVersion', 'formatVersion', 'priority', 'first', 'delayMs', 'runAt', 'maxAttempts', 'backoff', 'timeout',
  'idempotencyKey', 'uniqueWhile', 'onDuplicate', 'singletonKey', 'defaulted', 'keep', 'tags', 'context', 'codec', 'meta', 'ext',
  'missedTicks',
];
const DEFAULTED = ['priority', 'maxAttempts', 'backoff'];
const ADD_OPTS_KEYS = ['atomic', 'transaction'];
// The 32-bit integer columns.
export const INT32_MIN = -2147483648;
export const INT32_MAX = 2147483647;

/** `id#<seq>`: the key a superseded record moves to. */
export const HISTORY_KEY = /#-?\d+$/;

export const encoder = new TextEncoder();
type Fields = Record<string, unknown>;

export function bad(op: string, message: string): never {
  throw new StoreRequestError(message, { operation: op });
}

/** U+0000, or half of a surrogate pair: Postgres text refuses the first and silently replaces the second. */
const BAD_TEXT = /\0|[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;

export function plainText(op: string, name: string, v: string): void {
  if (BAD_TEXT.test(v)) bad(op, `${name} must not contain U+0000 or an unpaired surrogate`);
}

/** A plain object whose keys are all in `allowed`; a key set to `undefined` counts as absent. */
export function fields(op: string, what: string, v: unknown, allowed: readonly string[]): asserts v is Fields {
  if (typeof v !== 'object' || v === null || Array.isArray(v)) bad(op, `${what} must be an object`);
  for (const [key, value] of Object.entries(v)) if (value !== undefined && !allowed.includes(key)) bad(op, `unknown field ${what}.${key}`);
}

export function int(op: string, name: string, v: unknown, min = Number.MIN_SAFE_INTEGER, max = Number.MAX_SAFE_INTEGER): void {
  if (!Number.isSafeInteger(v) || (v as number) < min || (v as number) > max) bad(op, `${name} must be an integer from ${min} to ${max}`);
}

const isPayload = (v: unknown): v is Payload => typeof v === 'string' || v instanceof Uint8Array;

export function payload(op: string, name: string, v: unknown, nullable: boolean): void {
  if (!isPayload(v) && !(nullable && v === null)) bad(op, `${name} must be a string or Uint8Array${nullable ? ' or null' : ''}`);
}

export function oneOf(op: string, name: string, v: unknown, allowed: readonly unknown[]): void {
  if (!allowed.includes(v)) bad(op, `${name} must be one of ${allowed.join(', ')}`);
}

export function optional(v: unknown, check: () => void): void {
  if (v !== undefined) check();
}

function optionalString(op: string, name: string, v: unknown): void {
  if (v !== undefined && v !== null && typeof v !== 'string') bad(op, `${name} must be a string or null`);
  if (typeof v === 'string') plainText(op, name, v);
}

function stringList(op: string, name: string, v: unknown): void {
  if (v !== null && (!Array.isArray(v) || !v.every((x) => typeof x === 'string'))) bad(op, `${name} must be an array of strings or null`);
  if (v !== null) for (const x of v as string[]) plainText(op, name, x);
}

export function isJson(v: unknown, depth = 0): boolean {
  if (depth > 64) return false;
  if (typeof v === 'string') return !BAD_TEXT.test(v);
  if (v === null || typeof v === 'boolean') return true;
  if (typeof v === 'number') return Number.isFinite(v);
  if (Array.isArray(v)) return v.every((x) => isJson(x, depth + 1));
  if (typeof v !== 'object' || Object.getPrototypeOf(v) !== Object.prototype) return false;
  return Object.entries(v).every(([k, x]) => !BAD_TEXT.test(k) && isJson(x, depth + 1));
}

export function checkScope(op: string, scope: unknown): asserts scope is Scope {
  fields(op, 'scope', scope, SCOPE_KEYS);
  for (const key of SCOPE_KEYS) checkId(op, scope[key], MAX_NAME_BYTES, `scope.${key}`);
}

/** A non-empty string, at most `maxIdBytes` UTF-8 bytes when given. */
export function checkId(op: string, id: unknown, maxIdBytes?: number, name = 'id'): asserts id is string {
  if (typeof id !== 'string' || id === '') bad(op, `${name} must be a non-empty string`);
  if (maxIdBytes !== undefined && encoder.encode(id).length > maxIdBytes) bad(op, `${name} must be at most ${maxIdBytes} UTF-8 bytes`);
  plainText(op, name, id);
}

/** The reserved fields: shapes only, the store never reads them; `ext` is also capped in bytes. */
function checkReserved(op: string, job: Fields): void {
  optional(job['tags'], () => stringList(op, 'tags', job['tags']));
  optional(job['codec'], () => stringList(op, 'codec', job['codec']));
  optional(job['context'], () => payload(op, 'context', job['context'], true));
  optional(job['meta'], () => payload(op, 'meta', job['meta'], true));
  optional(job['missedTicks'], () => {
    if (job['missedTicks'] !== null) int(op, 'missedTicks', job['missedTicks'], 0, INT32_MAX);
  });
  checkExt(op, job['ext']);
}

/** `ext`: left out, null, or a JSON object of at most `EXT_MAX_BYTES` UTF-8 bytes. */
export function checkExt(op: string, ext: unknown): void {
  if (ext === undefined || ext === null) return;
  if (typeof ext !== 'object' || Array.isArray(ext) || !isJson(ext)) bad(op, 'ext must be a JSON object or null, with no U+0000 or unpaired surrogate in its text');
  if (encoder.encode(JSON.stringify(ext)).length > EXT_MAX_BYTES) bad(op, `ext must be at most ${EXT_MAX_BYTES} UTF-8 bytes of JSON`);
}

export function checkNewJob(op: string, job: unknown, maxIdBytes: number): void {
  fields(op, 'job', job, NEW_JOB_KEYS);
  checkId(op, job['id'], maxIdBytes);
  if (HISTORY_KEY.test(job['id'] as string)) bad(op, 'id must not end in "#" and digits');
  optionalString(op, 'name', job['name']);
  payload(op, 'data', job['data'], false);
  if (job['dataVersion'] !== undefined && job['dataVersion'] !== null) int(op, 'dataVersion', job['dataVersion'], INT32_MIN, INT32_MAX);
  int(op, 'formatVersion', job['formatVersion'], 1, INT32_MAX);
  optional(job['priority'], () => int(op, 'priority', job['priority'], INT32_MIN, INT32_MAX));
  optional(job['first'], () => oneOf(op, 'first', job['first'], [true, false]));
  optional(job['delayMs'], () => int(op, 'delayMs', job['delayMs'], 0));
  optional(job['runAt'], () => int(op, 'runAt', job['runAt'], 0));
  if (job['delayMs'] !== undefined && job['runAt'] !== undefined) bad(op, 'delayMs and runAt cannot both be set');
  int(op, 'maxAttempts', job['maxAttempts'], 1, INT32_MAX);
  optional(job['backoff'], () => payload(op, 'backoff', job['backoff'], true));
  optional(job['timeout'], () => payload(op, 'timeout', job['timeout'], true));
  optional(job['keep'], () => payload(op, 'keep', job['keep'], true));
  optionalString(op, 'idempotencyKey', job['idempotencyKey']);
  checkReserved(op, job);
  optional(job['uniqueWhile'], () => oneOf(op, 'uniqueWhile', job['uniqueWhile'], ['pending', 'retained']));
  optional(job['onDuplicate'], () => oneOf(op, 'onDuplicate', job['onDuplicate'], ['ignore', 'replace', 'reject']));
  const key = job['singletonKey'];
  if (key !== undefined && key !== null) checkId(op, key, maxIdBytes, 'singletonKey');
  const defaulted = job['defaulted'];
  if (defaulted !== undefined && (!Array.isArray(defaulted) || !defaulted.every((f) => DEFAULTED.includes(f)))) {
    bad(op, `defaulted must be an array of ${DEFAULTED.join(', ')}`);
  }
}

/** Checks an `add` call; `now` is not known yet, so the safe-range check of `delayMs` is `checkRunAt`'s. */
export function checkAdd(scope: unknown, jobs: unknown, opts: unknown, maxIdBytes: number): asserts jobs is NewJob[] {
  checkScope('add', scope);
  if (opts !== undefined) {
    fields('add', 'opts', opts, ADD_OPTS_KEYS);
    optional(opts['atomic'], () => oneOf('add', 'atomic', opts['atomic'], [true, false]));
    const tx = opts['transaction'] as { query?: unknown } | null | undefined;
    optional(tx, () => {
      if (typeof tx !== 'object' || tx === null || typeof tx.query !== 'function') bad('add', 'transaction must be an object with a query function');
    });
  }
  if (!Array.isArray(jobs)) bad('add', 'jobs must be an array');
  for (const job of jobs) checkNewJob('add', job, maxIdBytes);
}

/** A `delayMs` that would put `runAt` past the safe integer range at store time `now`. */
export function checkRunAt(jobs: readonly NewJob[], now: number): void {
  for (const job of jobs) {
    if (now + (job.delayMs ?? 0) > Number.MAX_SAFE_INTEGER) bad('add', 'delayMs puts runAt beyond the safe integer range');
  }
}

const STATES = ['waiting', 'delayed', 'active', 'completed', 'failed', 'cancelled'];
const LIST_KEYS = ['state', 'offset', 'limit', 'orderBy', 'order', 'deadLetter', 'name'];
const ORDER_BY = ['seq', 'runAt', 'startedAt', 'finishedAt', 'deadLetterAt'];
const DEAD_LETTER_REASONS = ['exhausted', 'unrecoverable', 'retryRejected', 'crashLimit', 'legacy'];
const MAX_LIST_LIMIT = 1000;
const UPDATE_KEYS = ['id', 'expectedRev', 'patch'];
const PATCH_KEYS = ['data', 'priority', 'delayMs', 'runAt', 'dataVersion'];
const CANCEL_KEYS = ['id', 'history', 'retention'];

export function checkList(scope: unknown, req: unknown): asserts req is ListRequest {
  const op = 'list';
  checkScope(op, scope);
  fields(op, 'request', req, LIST_KEYS);
  oneOf(op, 'state', req['state'], STATES);
  int(op, 'offset', req['offset'], 0);
  int(op, 'limit', req['limit'], 1, MAX_LIST_LIMIT);
  optional(req['orderBy'], () => oneOf(op, 'orderBy', req['orderBy'], ORDER_BY));
  oneOf(op, 'order', req['order'], ['asc', 'desc']);
  const dead = req['deadLetter'];
  optional(dead, () => {
    fields(op, 'deadLetter', dead, ['reason', 'olderThanMs']);
    optional(dead['reason'], () => oneOf(op, 'deadLetter.reason', dead['reason'], DEAD_LETTER_REASONS));
    optional(dead['olderThanMs'], () => int(op, 'deadLetter.olderThanMs', dead['olderThanMs'], 0));
    if (req['state'] !== 'failed') bad(op, 'deadLetter needs state failed');
  });
  if (req['orderBy'] === 'deadLetterAt' && dead === undefined) bad(op, 'orderBy deadLetterAt needs the deadLetter filter');
  optionalString(op, 'name', req['name']);
}

/** `{ ids }` alone: 1 to `MAX_LIST_IDS` distinct non-empty strings. */
export function checkListByIds(scope: unknown, req: unknown): asserts req is ListByIdsRequest {
  const op = 'list';
  checkScope(op, scope);
  fields(op, 'request', req, ['ids']);
  const ids = req['ids'];
  if (!Array.isArray(ids)) bad(op, 'ids must be an array');
  if (ids.length < 1 || ids.length > MAX_LIST_IDS) bad(op, `ids must have 1 to ${MAX_LIST_IDS} entries`);
  for (const id of ids) checkId(op, id);
  if (new Set(ids).size !== ids.length) bad(op, 'ids must not repeat an id');
}

export function checkUpdate(scope: unknown, req: unknown): asserts req is UpdateRequest {
  const op = 'update';
  checkScope(op, scope);
  fields(op, 'request', req, UPDATE_KEYS);
  checkId(op, req['id']);
  int(op, 'expectedRev', req['expectedRev'], 1);
  const patch = req['patch'];
  fields(op, 'patch', patch, PATCH_KEYS);
  if (Object.keys(patch).length === 0) bad(op, 'patch must set at least one field');
  optional(patch['data'], () => payload(op, 'data', patch['data'], false));
  optional(patch['priority'], () => int(op, 'priority', patch['priority'], INT32_MIN, INT32_MAX));
  optional(patch['delayMs'], () => int(op, 'delayMs', patch['delayMs'], 0));
  optional(patch['runAt'], () => int(op, 'runAt', patch['runAt'], 0));
  if (patch['dataVersion'] !== undefined && patch['dataVersion'] !== null) int(op, 'dataVersion', patch['dataVersion'], INT32_MIN, INT32_MAX);
  if (patch['delayMs'] !== undefined && patch['runAt'] !== undefined) bad(op, 'delayMs and runAt cannot both be set');
}

/** `{ id }` of `remove`. */
export function checkIdRequest(op: 'remove', scope: unknown, req: unknown): asserts req is { id: string } {
  checkScope(op, scope);
  fields(op, 'request', req, ['id']);
  checkId(op, req['id']);
}

export function checkStats(scope: unknown, req: unknown): asserts req is Record<string, never> {
  checkScope('stats', scope);
  fields('stats', 'request', req, []);
}

export function checkCancel(scope: unknown, req: unknown): asserts req is CancelRequest {
  const op = 'cancel';
  checkScope(op, scope);
  fields(op, 'request', req, CANCEL_KEYS);
  checkId(op, req['id']);
  checkHistory(op, req['history']);
  checkRetention(op, req['retention']);
}

/** `history` of a closer: absent, `false`, or `{ max?: integer >= 1, pausedMs?: integer >= 0 }`. */
function checkHistory(op: string, history: unknown): void {
  if (history === undefined || history === false) return;
  fields(op, 'history', history, ['max', 'pausedMs']);
  optional(history['max'], () => int(op, 'history.max', history['max'], 1));
  optional(history['pausedMs'], () => int(op, 'history.pausedMs', history['pausedMs'], 0));
}

/** `retention` of a finishing write: absent, or `discard: true` or `retainMs` (>= 0), not both. */
function checkRetention(op: string, retention: unknown): void {
  if (retention === undefined) return;
  fields(op, 'retention', retention, ['discard', 'retainMs']);
  optional(retention['discard'], () => oneOf(op, 'retention.discard', retention['discard'], [true]));
  optional(retention['retainMs'], () => int(op, 'retention.retainMs', retention['retainMs'], 0));
  if (retention['discard'] !== undefined && retention['retainMs'] !== undefined) {
    bad(op, 'retention.discard and retention.retainMs cannot both be set');
  }
}

const CLAIM_KEYS = ['workerId', 'limit', 'leaseMs', 'leaseMsByName', 'names', 'order', 'claimId', 'hold', 'maxFormat', 'history'];

/** A job name in a claim filter: may be empty, but no longer than `MAX_NAME_BYTES` and plain text. */
function claimName(op: string, what: string, n: string): void {
  if (encoder.encode(n).length > MAX_NAME_BYTES) bad(op, `${what} entries must be at most ${MAX_NAME_BYTES} UTF-8 bytes`);
  plainText(op, what, n);
}

export function checkClaim(scope: unknown, req: unknown, maxClaimLimit: number): asserts req is ClaimRequest {
  const op = 'claim';
  fields(op, 'request', req, CLAIM_KEYS);
  checkId(op, req['workerId'], MAX_NAME_BYTES, 'workerId');
  checkId(op, req['claimId'], MAX_NAME_BYTES, 'claimId');
  int(op, 'limit', req['limit'], 1, maxClaimLimit);
  int(op, 'leaseMs', req['leaseMs'], 1);
  const byName = req['leaseMsByName'];
  if (byName !== undefined) {
    if (typeof byName !== 'object' || byName === null || Array.isArray(byName)) bad(op, 'leaseMsByName must be an object');
    for (const [name, ms] of Object.entries(byName)) {
      claimName(op, 'leaseMsByName', name);
      int(op, `leaseMsByName.${name}`, ms, 1);
    }
  }
  const names = req['names'];
  if (names !== undefined && (!Array.isArray(names) || !names.every((n) => n === null || typeof n === 'string'))) {
    bad(op, 'names must be an array of strings or null');
  }
  for (const n of names ?? []) if (n !== null) claimName(op, 'names', n);
  optional(req['order'], () => oneOf(op, 'order', req['order'], ['fifo', 'lifo']));
  optional(req['maxFormat'], () => int(op, 'maxFormat', req['maxFormat'], 1));
  const history = req['history'];
  if (history !== undefined && history !== false) {
    fields(op, 'history', history, ['max', 'host']);
    optional(history['max'], () => int(op, 'history.max', history['max'], 1));
    optionalString(op, 'history.host', history['host']);
  }
  optional(req['hold'], () => oneOf(op, 'hold', req['hold'], [true, false]));
  checkScope(op, scope);
}

export function checkPaused(scope: unknown, paused: unknown): asserts paused is boolean {
  checkScope('setPaused', scope);
  if (typeof paused !== 'boolean') bad('setPaused', 'paused must be a boolean');
}

// The fenced writes: `{ id, token }` plus each method's own fields.
const COMPLETE_KEYS = ['id', 'token', 'result', 'history', 'retention'];
const FAIL_KEYS = ['id', 'token', 'error', 'retryInMs', 'history', 'deadLetter', 'retention'];
const RENEW_KEYS = ['id', 'token', 'leaseMs', 'started', 'batchId'];
const RELEASE_KEYS = ['id', 'token', 'delayMs', 'refundAttempt', 'handlerStarted', 'reason', 'history'];
const SET_PROGRESS_KEYS = ['id', 'token', 'progress', 'field', 'publish'];
/** Every reason a release may name. */
const RELEASE_REASONS = ['shutdown', 'pause', 'gate', 'rate-limit', 'snooze', 'data-version'];
/** The dead-letter reasons a fail may send; the store derives the others. */
const FAIL_REASONS = ['exhausted', 'unrecoverable', 'retryRejected'];

function checkFenced(op: string, scope: unknown, req: unknown, allowed: readonly string[]): asserts req is Fields {
  checkScope(op, scope);
  fields(op, 'request', req, allowed);
  checkId(op, req['id']);
  int(op, 'token', req['token'], 0);
}

export function checkComplete(scope: unknown, req: unknown): asserts req is CompleteRequest {
  const op = 'complete';
  checkFenced(op, scope, req, COMPLETE_KEYS);
  payload(op, 'result', req['result'], true);
  checkHistory(op, req['history']);
  checkRetention(op, req['retention']);
}

export function checkFail(scope: unknown, req: unknown): asserts req is FailRequest {
  const op = 'fail';
  checkFenced(op, scope, req, FAIL_KEYS);
  payload(op, 'error', req['error'], false);
  optional(req['retryInMs'], () => int(op, 'retryInMs', req['retryInMs'], 0));
  checkHistory(op, req['history']);
  const dead = req['deadLetter'];
  if (dead !== undefined && dead !== false) {
    fields(op, 'deadLetter', dead, ['reason', 'keepMs']);
    optional(dead['reason'], () => oneOf(op, 'deadLetter.reason', dead['reason'], FAIL_REASONS));
    optional(dead['keepMs'], () => int(op, 'deadLetter.keepMs', dead['keepMs'], 0));
  }
  checkRetention(op, req['retention']);
}

export function checkRenew(scope: unknown, req: unknown): asserts req is RenewRequest {
  const op = 'renew';
  checkFenced(op, scope, req, RENEW_KEYS);
  int(op, 'leaseMs', req['leaseMs'], 1);
  optional(req['started'], () => oneOf(op, 'started', req['started'], [true, false]));
  if (req['batchId'] !== undefined) {
    checkId(op, req['batchId'], undefined, 'batchId');
    if (req['started'] !== true) bad(op, 'batchId needs started: true');
  }
}

export function checkSetProgress(scope: unknown, req: unknown): asserts req is SetProgressRequest {
  const op = 'setProgress';
  checkFenced(op, scope, req, SET_PROGRESS_KEYS);
  payload(op, 'progress', req['progress'], false);
  optional(req['field'], () => oneOf(op, 'field', req['field'], ['progress', 'batchProgress']));
  optional(req['publish'], () => oneOf(op, 'publish', req['publish'], [true, false]));
}

export function checkRelease(scope: unknown, req: unknown): asserts req is ReleaseRequest {
  const op = 'release';
  checkFenced(op, scope, req, RELEASE_KEYS);
  optional(req['delayMs'], () => int(op, 'delayMs', req['delayMs'], 0));
  oneOf(op, 'refundAttempt', req['refundAttempt'], [true, false]);
  oneOf(op, 'handlerStarted', req['handlerStarted'], [true, false]);
  optional(req['reason'], () => oneOf(op, 'reason', req['reason'], RELEASE_REASONS));
  checkHistory(op, req['history']);
}

const SWEEP_KEYS = ['limit', 'maxCrashes', 'failError', 'poisonError', 'maxFormat', 'history', 'deadLetter', 'retention'];

export function checkSweep(scope: unknown, req: unknown, maxClaimLimit: number): asserts req is SweepRequest {
  const op = 'sweep';
  fields(op, 'request', req, SWEEP_KEYS);
  int(op, 'limit', req['limit'], 1, maxClaimLimit);
  int(op, 'maxCrashes', req['maxCrashes'], 1, INT32_MAX);
  payload(op, 'failError', req['failError'], false);
  payload(op, 'poisonError', req['poisonError'], false);
  optional(req['maxFormat'], () => int(op, 'maxFormat', req['maxFormat'], 1));
  checkHistory(op, req['history']);
  const dead = req['deadLetter'];
  if (dead !== undefined && dead !== false) {
    fields(op, 'deadLetter', dead, ['keepMs']);
    optional(dead['keepMs'], () => int(op, 'deadLetter.keepMs', dead['keepMs'], 0));
  }
  checkRetention(op, req['retention']);
  checkScope(op, scope);
}

// The queue-level operations.
const REDRIVE_KEYS = ['ids', 'filter', 'resetAttempts', 'delayMs', 'priority', 'limit'];
const CLEAN_KEYS = ['state', 'olderThanMs', 'keepLast', 'retainExpired', 'name', 'excludeNames', 'limit'];
const CLEANABLE = ['completed', 'failed', 'cancelled', 'waiting', 'delayed'];
/** The largest page `clean` and `obliterate` may ask for. */
const MAX_ADMIN_LIMIT = 5000;

/** Exactly one of `ids` (at most `limit`, each a non-empty string) and `filter`; `limit` 1 to 1000. */
export function checkRedrive(scope: unknown, req: unknown): asserts req is RedriveRequest {
  const op = 'redrive';
  checkScope(op, scope);
  fields(op, 'request', req, REDRIVE_KEYS);
  int(op, 'limit', req['limit'], 1, MAX_LIST_LIMIT);
  const { ids, filter } = req;
  if ((ids === undefined) === (filter === undefined)) bad(op, 'exactly one of ids and filter must be set');
  if (ids !== undefined) {
    if (!Array.isArray(ids)) bad(op, 'ids must be an array');
    for (const id of ids) checkId(op, id);
    if (new Set(ids).size !== ids.length) bad(op, 'ids must not repeat an id');
    if (ids.length > (req['limit'] as number)) bad(op, 'ids must have at most limit entries');
  } else {
    fields(op, 'filter', filter, ['reason', 'olderThanMs']);
    optional(filter['reason'], () => oneOf(op, 'filter.reason', filter['reason'], DEAD_LETTER_REASONS));
    optional(filter['olderThanMs'], () => int(op, 'filter.olderThanMs', filter['olderThanMs'], 0));
  }
  optional(req['resetAttempts'], () => oneOf(op, 'resetAttempts', req['resetAttempts'], [true, false]));
  optional(req['delayMs'], () => int(op, 'delayMs', req['delayMs'], 0));
  optional(req['priority'], () => int(op, 'priority', req['priority'], INT32_MIN, INT32_MAX));
}

/**
 * `state` one of the cleanable states, `olderThanMs` >= 0, `limit` 1 to 5000; `keepLast` (>= 0) or `retainExpired`, only
 * for a finished state; `name` or `excludeNames` (strings).
 */
export function checkClean(scope: unknown, req: unknown): asserts req is CleanRequest {
  const op = 'clean';
  checkScope(op, scope);
  fields(op, 'request', req, CLEAN_KEYS);
  oneOf(op, 'state', req['state'], CLEANABLE);
  optional(req['olderThanMs'], () => int(op, 'olderThanMs', req['olderThanMs'], 0));
  optional(req['keepLast'], () => int(op, 'keepLast', req['keepLast'], 0));
  optional(req['retainExpired'], () => oneOf(op, 'retainExpired', req['retainExpired'], [true, false]));
  optionalString(op, 'name', req['name']);
  const excluded = req['excludeNames'];
  if (excluded !== undefined && (!Array.isArray(excluded) || !excluded.every((n) => typeof n === 'string'))) {
    bad(op, 'excludeNames must be an array of strings');
  }
  if (req['name'] !== undefined && excluded !== undefined) bad(op, 'name and excludeNames cannot both be set');
  if (req['keepLast'] !== undefined && req['retainExpired'] === true) bad(op, 'keepLast and retainExpired cannot both be set');
  if ((req['keepLast'] !== undefined || req['retainExpired'] === true) && (req['state'] === 'waiting' || req['state'] === 'delayed')) {
    bad(op, 'keepLast and retainExpired need a finished state');
  }
  int(op, 'limit', req['limit'], 1, MAX_ADMIN_LIMIT);
}

export function checkObliterate(scope: unknown, req: unknown): asserts req is ObliterateRequest {
  const op = 'obliterate';
  checkScope(op, scope);
  fields(op, 'request', req, ['force', 'limit']);
  optional(req['force'], () => oneOf(op, 'force', req['force'], [true, false]));
  int(op, 'limit', req['limit'], 1, MAX_ADMIN_LIMIT);
}

/** `cursor` is the decimal token of the last record a page returned. */
export function checkGetAttempts(scope: unknown, req: unknown): asserts req is GetAttemptsRequest {
  const op = 'getAttempts';
  checkScope(op, scope);
  fields(op, 'request', req, ['id', 'limit', 'cursor']);
  checkId(op, req['id']);
  optional(req['limit'], () => int(op, 'limit', req['limit'], 1, MAX_LIST_LIMIT));
  const cursor = req['cursor'];
  if (cursor !== undefined && (typeof cursor !== 'string' || !/^\d{1,16}$/.test(cursor) || !Number.isSafeInteger(Number(cursor)))) {
    bad(op, 'cursor must be a decimal token');
  }
}

const CHANGED_SINCE_KEYS = ['cursor', 'limit', 'lookbackMs'];

/** Checks a `changedSince` request: the cursor a string or null (its shape is checked where it is read), limit 1 to 1000, lookbackMs 0 or more. */
export function checkChangedSince(scope: unknown, req: unknown): asserts req is ChangedSinceRequest {
  checkScope('changedSince', scope);
  fields('changedSince', 'request', req, CHANGED_SINCE_KEYS);
  if (req['cursor'] !== null && typeof req['cursor'] !== 'string') bad('changedSince', 'cursor must be a string or null');
  int('changedSince', 'limit', req['limit'], 1, 1000);
  int('changedSince', 'lookbackMs', req['lookbackMs'], 0);
}
