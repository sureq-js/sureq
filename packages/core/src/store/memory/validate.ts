import { StoreRequestError } from '../../errors/catalog.js';
import type { StoreCapabilities } from '../capabilities.js';
import type {
  CancelRequest, ChangedSinceRequest, ClaimRequest, CleanRequest, CompleteRequest, DeleteScheduleRequest, EnsureNamespaceMetaRequest, FailRequest, FireScheduleBatchRequest, FireScheduleRequest, GetAttemptsRequest,
  HeartbeatWorkerRequest, ListByIdsRequest, ListRequest, ListSchedulesRequest, NamespaceScope, NewJob, ObliterateRequest, Payload, PutScheduleRequest, RedriveRequest,
  RegisterWorkerRequest, ReleaseRequest, RenewRequest, Scope, SetProgressRequest, SweepRequest, UpdateRequest,
} from '../contract.js';
import type { StoreOp } from './hooks.js';
import { EXT_MAX_BYTES, MAX_LIST_IDS } from '../contract.js';
import { INT32_MAX, INT32_MIN } from '../../util/int32.js';
import { STATES } from './transitions.js';

// Every check throws StoreRequestError before the store reads or writes anything.

const SCOPE_KEYS = ['namespace', 'queue'];
const NEW_JOB_KEYS = [
  'id', 'name', 'data', 'dataVersion', 'formatVersion', 'priority', 'first', 'delayMs', 'runAt', 'maxAttempts', 'backoff', 'timeout',
  'idempotencyKey', 'uniqueWhile', 'onDuplicate', 'singletonKey', 'defaulted', 'keep',
  'tags', 'context', 'codec', 'meta', 'ext', 'missedTicks',
];
const DEFAULTED = ['priority', 'maxAttempts', 'backoff'];
const ADD_OPTS_KEYS = ['atomic'];
const LIST_KEYS = ['state', 'offset', 'limit', 'orderBy', 'order', 'deadLetter', 'name'];
const UPDATE_KEYS = ['id', 'expectedRev', 'patch'];
const PATCH_KEYS = ['data', 'priority', 'delayMs', 'runAt', 'dataVersion'];
const CLAIM_KEYS = ['workerId', 'limit', 'leaseMs', 'leaseMsByName', 'names', 'order', 'claimId', 'hold', 'maxFormat', 'history'];
const COMPLETE_KEYS = ['id', 'token', 'result', 'history', 'retention'];
const FAIL_KEYS = ['id', 'token', 'error', 'retryInMs', 'history', 'deadLetter', 'retention'];
const RENEW_KEYS = ['id', 'token', 'leaseMs', 'started', 'batchId'];
const SWEEP_KEYS = ['limit', 'maxCrashes', 'failError', 'poisonError', 'maxFormat', 'history', 'deadLetter', 'retention'];
const ENSURE_META_KEYS = ['current', 'minReadable', 'maxReadable', 'sureqVersion'];
/** Every reason a release may name. */
const RELEASE_REASONS = ['shutdown', 'pause', 'gate', 'rate-limit', 'snooze', 'data-version'];
const RELEASE_KEYS = ['id', 'token', 'delayMs', 'refundAttempt', 'handlerStarted', 'reason', 'history'];
const CANCEL_KEYS = ['id', 'history', 'retention'];
const GET_ATTEMPTS_KEYS = ['id', 'limit', 'cursor'];
const ORDER_BY = ['seq', 'runAt', 'startedAt', 'finishedAt', 'deadLetterAt'];
const REDRIVE_KEYS = ['ids', 'filter', 'resetAttempts', 'delayMs', 'priority', 'limit'];
const DEAD_LETTER_REASONS = ['exhausted', 'unrecoverable', 'retryRejected', 'crashLimit', 'legacy'];
/** The reasons core may send on `fail`; the store derives `crashLimit`, and `legacy` marks an absent field. */
const FAIL_REASONS = ['exhausted', 'unrecoverable', 'retryRejected'];
const SET_PROGRESS_KEYS = ['id', 'token', 'progress', 'field', 'publish'];
const MAX_LIST_LIMIT = 1000;
const SCHEDULE_KEYS = [
  'formatVersion', 'key', 'kind', 'cron', 'tz', 'everyMs', 'anchorAt', 'template', 'overlap', 'maxQueued', 'paused', 'nextRunAt',
  'lastFiredFor', 'lastJobId', 'queuedTicks', 'runCount', 'definitionHash', 'definitionVersion',
  'missed', 'toleranceMs', 'catchUp', 'startAt', 'endAt', 'limit', 'endedReason', 'ext',
];
const MAX_SCHEDULE_KEY_BYTES = 200;
const HISTORY_KEY = /#-?\d+$/;

const encoder = new TextEncoder();
type Fields = Record<string, unknown>;

export function bad(op: StoreOp, message: string): never {
  throw new StoreRequestError(message, { operation: op });
}

/** U+0000, or half of a surrogate pair: Postgres text refuses the first and silently replaces the second. */
const BAD_TEXT = /\0|[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;

function plainText(op: StoreOp, name: string, v: string): void {
  if (BAD_TEXT.test(v)) bad(op, `${name} must not contain U+0000 or an unpaired surrogate`);
}

/** A plain object whose keys are all in `allowed`; a key set to `undefined` counts as absent. */
function fields(op: StoreOp, what: string, v: unknown, allowed: readonly string[]): asserts v is Fields {
  if (typeof v !== 'object' || v === null || Array.isArray(v)) bad(op, `${what} must be an object`);
  for (const [key, value] of Object.entries(v)) if (value !== undefined && !allowed.includes(key)) bad(op, `unknown field ${what}.${key}`);
}

function int(op: StoreOp, name: string, v: unknown, min = Number.MIN_SAFE_INTEGER, max = Number.MAX_SAFE_INTEGER): void {
  if (!Number.isSafeInteger(v) || (v as number) < min || (v as number) > max) {
    bad(op, `${name} must be an integer from ${min} to ${max}`);
  }
}

const isPayload = (v: unknown): v is Payload => typeof v === 'string' || v instanceof Uint8Array;

function payload(op: StoreOp, name: string, v: unknown, nullable: boolean): void {
  if (!isPayload(v) && !(nullable && v === null)) bad(op, `${name} must be a string or Uint8Array${nullable ? ' or null' : ''}`);
}

function oneOf(op: StoreOp, name: string, v: unknown, allowed: readonly unknown[]): void {
  if (!allowed.includes(v)) bad(op, `${name} must be one of ${allowed.join(', ')}`);
}

function optional(v: unknown, check: () => void): void {
  if (v !== undefined) check();
}

function optionalString(op: StoreOp, name: string, v: unknown): void {
  if (v !== undefined && v !== null && typeof v !== 'string') bad(op, `${name} must be a string or null`);
  if (typeof v === 'string') plainText(op, name, v);
}

/** A safe integer number of milliseconds, at least `min`. */
export function checkDuration(op: StoreOp, name: string, v: unknown, min: number): asserts v is number {
  int(op, name, v, min);
}

export function checkScope(op: StoreOp, scope: unknown): asserts scope is Scope {
  fields(op, 'scope', scope, SCOPE_KEYS);
  for (const key of SCOPE_KEYS) {
    if (typeof scope[key] !== 'string' || scope[key] === '') bad(op, `scope.${key} must be a non-empty string`);
  }
}

/** Longest `podId` `open` takes, in UTF-8 bytes. */
export const MAX_POD_ID_BYTES = 200;

/** `open`'s `podId`, when given: a string of at most MAX_POD_ID_BYTES UTF-8 bytes. */
export function checkPodId(podId: unknown): void {
  if (podId === undefined) return;
  if (typeof podId !== 'string') bad('open', 'podId must be a string');
  if (encoder.encode(podId).length > MAX_POD_ID_BYTES) bad('open', `podId must be at most ${MAX_POD_ID_BYTES} UTF-8 bytes`);
}

/** A non-empty string, at most `maxIdBytes` UTF-8 bytes when given. */
export function checkId(op: StoreOp, id: unknown, maxIdBytes?: number, name = 'id'): asserts id is string {
  if (typeof id !== 'string' || id === '') bad(op, `${name} must be a non-empty string`);
  if (maxIdBytes !== undefined && encoder.encode(id).length > maxIdBytes) bad(op, `${name} must be at most ${maxIdBytes} UTF-8 bytes`);
  plainText(op, name, id);
}

function stringList(op: StoreOp, name: string, v: unknown): void {
  if (v !== null && (!Array.isArray(v) || !v.every((x) => typeof x === 'string'))) bad(op, `${name} must be an array of strings or null`);
  if (v !== null) for (const x of v as string[]) plainText(op, name, x);
}

function isJson(v: unknown, depth = 0): boolean {
  if (depth > 64) return false;
  if (typeof v === 'string') return !BAD_TEXT.test(v);
  if (v === null || typeof v === 'boolean') return true;
  if (typeof v === 'number') return Number.isFinite(v);
  if (Array.isArray(v)) return v.every((x) => isJson(x, depth + 1));
  if (typeof v !== 'object' || Object.getPrototypeOf(v) !== Object.prototype) return false;
  return Object.entries(v).every(([k, x]) => !BAD_TEXT.test(k) && isJson(x, depth + 1));
}

/** The reserved fields: shapes only, the store never reads them; `ext` is also capped in bytes. */
function checkReserved(op: StoreOp, job: Fields): void {
  optional(job['tags'], () => stringList(op, 'tags', job['tags']));
  optional(job['codec'], () => stringList(op, 'codec', job['codec']));
  optional(job['context'], () => payload(op, 'context', job['context'], true));
  optional(job['meta'], () => payload(op, 'meta', job['meta'], true));
  optional(job['missedTicks'], () => {
    if (job['missedTicks'] !== null) int(op, 'missedTicks', job['missedTicks'], 0, INT32_MAX);
  });
  checkExt(op, job['ext']);
}

function checkExt(op: StoreOp, ext: unknown): void {
  if (ext === undefined || ext === null) return;
  if (typeof ext !== 'object' || Array.isArray(ext) || !isJson(ext)) bad(op, 'ext must be a JSON object or null, with no U+0000 or unpaired surrogate in its text');
  if (encoder.encode(JSON.stringify(ext)).length > EXT_MAX_BYTES) bad(op, `ext must be at most ${EXT_MAX_BYTES} UTF-8 bytes of JSON`);
}

function checkNewJob(job: unknown, maxIdBytes: number, op: StoreOp = 'add'): void {
  fields(op, 'job', job, NEW_JOB_KEYS);
  checkId(op, job['id'], maxIdBytes);
  // `id#<seq>` is the key a superseded record moves to, so a new job may not take one
  if (HISTORY_KEY.test(job['id'] as string)) bad(op, 'id must not end in "#" and digits');
  optionalString(op, 'name', job['name']);
  payload(op, 'data', job['data'], false);
  if (job['dataVersion'] !== undefined && job['dataVersion'] !== null) int(op, 'dataVersion', job['dataVersion'], INT32_MIN, INT32_MAX);
  int(op, 'formatVersion', job['formatVersion'], 1, INT32_MAX);
  optional(job['priority'], () => int(op, 'priority', job['priority'], INT32_MIN, INT32_MAX));
  optional(job['first'], () => oneOf(op, 'first', job['first'], [true, false]));
  optional(job['delayMs'], () => checkDuration(op, 'delayMs', job['delayMs'], 0));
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

export function checkAdd(jobs: unknown, opts: unknown, limits: StoreCapabilities['limits']): asserts jobs is NewJob[] {
  if (opts !== undefined) {
    fields('add', 'opts', opts, ADD_OPTS_KEYS);
    optional(opts['atomic'], () => oneOf('add', 'atomic', opts['atomic'], [true, false]));
  }
  if (!Array.isArray(jobs)) bad('add', 'jobs must be an array');
  for (const job of jobs) checkNewJob(job, limits.maxIdBytes);
}

export function checkList(req: unknown): asserts req is ListRequest {
  fields('list', 'request', req, LIST_KEYS);
  oneOf('list', 'state', req['state'], STATES);
  int('list', 'offset', req['offset'], 0);
  int('list', 'limit', req['limit'], 1, MAX_LIST_LIMIT);
  optional(req['orderBy'], () => oneOf('list', 'orderBy', req['orderBy'], ORDER_BY));
  oneOf('list', 'order', req['order'], ['asc', 'desc']);
  optional(req['deadLetter'], () => {
    checkDeadLetterFilter('list', 'deadLetter', req['deadLetter']);
    if (req['state'] !== 'failed') bad('list', 'deadLetter needs state failed');
  });
  if (req['orderBy'] === 'deadLetterAt' && req['deadLetter'] === undefined) bad('list', 'orderBy deadLetterAt needs the deadLetter filter');
  optionalString('list', 'name', req['name']);
}

/** `{ ids }` alone: 1 to `MAX_LIST_IDS` distinct non-empty strings. */
export function checkListByIds(req: unknown): asserts req is ListByIdsRequest {
  fields('list', 'request', req, ['ids']);
  const ids = req['ids'];
  if (!Array.isArray(ids)) bad('list', 'ids must be an array');
  if (ids.length < 1 || ids.length > MAX_LIST_IDS) bad('list', `ids must have 1 to ${MAX_LIST_IDS} entries`);
  for (const id of ids) checkId('list', id);
  if (new Set(ids).size !== ids.length) bad('list', 'ids must not repeat an id');
}

/** `{ reason?, olderThanMs? }`: dead letters of one reason, at least `olderThanMs` old. */
function checkDeadLetterFilter(op: StoreOp, what: string, v: unknown): void {
  fields(op, what, v, ['reason', 'olderThanMs']);
  optional(v['reason'], () => oneOf(op, `${what}.reason`, v['reason'], DEAD_LETTER_REASONS));
  optional(v['olderThanMs'], () => checkDuration(op, `${what}.olderThanMs`, v['olderThanMs'], 0));
}

/** The `deadLetter` field of `fail` (`reason?`, `keepMs?`) or `sweep` (`keepMs?` only): absent, `false` or an object. */
function checkDeadLetterExt(op: 'fail' | 'sweep', v: unknown): void {
  if (v === undefined || v === false) return;
  fields(op, 'deadLetter', v, op === 'fail' ? ['reason', 'keepMs'] : ['keepMs']);
  optional(v['reason'], () => oneOf(op, 'deadLetter.reason', v['reason'], FAIL_REASONS));
  optional(v['keepMs'], () => checkDuration(op, 'deadLetter.keepMs', v['keepMs'], 0));
}

/** Exactly one of `ids` (at most `limit`, each a non-empty string) and `filter`; `limit` 1 to 1000. */
export function checkRedrive(req: unknown): asserts req is RedriveRequest {
  const op = 'redrive';
  fields(op, 'request', req, REDRIVE_KEYS);
  int(op, 'limit', req['limit'], 1, MAX_LIST_LIMIT);
  const { ids, filter } = req;
  if ((ids === undefined) === (filter === undefined)) bad(op, 'exactly one of ids and filter must be set');
  if (ids !== undefined) {
    if (!Array.isArray(ids)) bad(op, 'ids must be an array');
    for (const id of ids) checkId(op, id);
    if (new Set(ids).size !== ids.length) bad(op, 'ids must not repeat an id');
    if (ids.length > (req['limit'] as number)) bad(op, 'ids must have at most limit entries');
  } else checkDeadLetterFilter(op, 'filter', filter);
  optional(req['resetAttempts'], () => oneOf(op, 'resetAttempts', req['resetAttempts'], [true, false]));
  optional(req['delayMs'], () => checkDuration(op, 'delayMs', req['delayMs'], 0));
  optional(req['priority'], () => int(op, 'priority', req['priority'], INT32_MIN, INT32_MAX));
}

const CLEANABLE = ['completed', 'failed', 'cancelled', 'waiting', 'delayed'];
/** The largest page an admin call may ask for. */
const MAX_ADMIN_LIMIT = 5000;

/**
 * `state` one of the cleanable states, `olderThanMs` >= 0, `limit` 1 to 5000; `keepLast` (>= 0) or `retainExpired`, only
 * for a finished state; `name` or `excludeNames` (strings).
 */
export function checkClean(req: unknown): asserts req is CleanRequest {
  const op = 'clean';
  fields(op, 'request', req, ['state', 'olderThanMs', 'keepLast', 'retainExpired', 'name', 'excludeNames', 'limit']);
  oneOf(op, 'state', req['state'], CLEANABLE);
  optional(req['olderThanMs'], () => checkDuration(op, 'olderThanMs', req['olderThanMs'], 0));
  optional(req['keepLast'], () => int(op, 'keepLast', req['keepLast'], 0));
  optional(req['retainExpired'], () => oneOf(op, 'retainExpired', req['retainExpired'], [true, false]));
  optionalString(op, 'name', req['name']);
  const excluded = req['excludeNames'];
  if (excluded !== undefined && (!Array.isArray(excluded) || !excluded.every((n) => typeof n === 'string'))) bad(op, 'excludeNames must be an array of strings');
  if (req['name'] !== undefined && excluded !== undefined) bad(op, 'name and excludeNames cannot both be set');
  if (req['keepLast'] !== undefined && req['retainExpired'] === true) bad(op, 'keepLast and retainExpired cannot both be set');
  if ((req['keepLast'] !== undefined || req['retainExpired'] === true) && (req['state'] === 'waiting' || req['state'] === 'delayed')) {
    bad(op, 'keepLast and retainExpired need a finished state');
  }
  int(op, 'limit', req['limit'], 1, MAX_ADMIN_LIMIT);
}

export function checkObliterate(req: unknown): asserts req is ObliterateRequest {
  const op = 'obliterate';
  fields(op, 'request', req, ['force', 'limit']);
  optional(req['force'], () => oneOf(op, 'force', req['force'], [true, false]));
  int(op, 'limit', req['limit'], 1, MAX_ADMIN_LIMIT);
}

export function checkUpdate(req: unknown): asserts req is UpdateRequest {
  const op = 'update';
  fields(op, 'request', req, UPDATE_KEYS);
  checkId(op, req['id']);
  int(op, 'expectedRev', req['expectedRev'], 1);
  const patch = req['patch'];
  fields(op, 'patch', patch, PATCH_KEYS);
  if (Object.keys(patch).length === 0) bad(op, 'patch must set at least one field');
  optional(patch['data'], () => payload(op, 'data', patch['data'], false));
  optional(patch['priority'], () => int(op, 'priority', patch['priority'], INT32_MIN, INT32_MAX));
  optional(patch['delayMs'], () => checkDuration(op, 'delayMs', patch['delayMs'], 0));
  optional(patch['runAt'], () => int(op, 'runAt', patch['runAt'], 0));
  if (patch['dataVersion'] !== undefined && patch['dataVersion'] !== null) int(op, 'dataVersion', patch['dataVersion'], INT32_MIN, INT32_MAX);
  if (patch['delayMs'] !== undefined && patch['runAt'] !== undefined) bad(op, 'delayMs and runAt cannot both be set');
}

export function checkIdRequest(op: 'cancel' | 'remove', req: unknown): asserts req is { id: string } {
  fields(op, 'request', req, ['id']);
  checkId(op, req['id']);
}

export function checkStats(req: unknown): asserts req is Record<string, never> {
  fields('stats', 'request', req, []);
}

export function checkCancel(req: unknown): asserts req is CancelRequest {
  fields('cancel', 'request', req, CANCEL_KEYS);
  checkId('cancel', req['id']);
  checkHistory('cancel', req['history'], false);
  checkRetention('cancel', req['retention']);
}

/** The `retention` field of a finishing write: absent, or an object with `discard: true` or `retainMs` (>= 0), not both. */
function checkRetention(op: StoreOp, v: unknown): void {
  if (v === undefined) return;
  fields(op, 'retention', v, ['discard', 'retainMs']);
  optional(v['discard'], () => oneOf(op, 'retention.discard', v['discard'], [true]));
  optional(v['retainMs'], () => checkDuration(op, 'retention.retainMs', v['retainMs'], 0));
  if (v['discard'] !== undefined && v['retainMs'] !== undefined) bad(op, 'retention.discard and retention.retainMs cannot both be set');
}

/** `history`: absent, `false`, or `{ max?: integer >= 1, pausedMs?: integer >= 0 }`; on claim `host?: string | null` instead of `pausedMs`. */
export function checkHistory(op: StoreOp, v: unknown, claim: boolean): void {
  if (v === undefined || v === false) return;
  fields(op, 'history', v, claim ? ['max', 'host'] : ['max', 'pausedMs']);
  optional(v['max'], () => int(op, 'history.max', v['max'], 1));
  optional(v['pausedMs'], () => int(op, 'history.pausedMs', v['pausedMs'], 0));
  optionalString(op, 'history.host', v['host']);
}

/** `cursor` is the decimal token of the last record a page returned. */
export function checkGetAttempts(req: unknown): asserts req is GetAttemptsRequest {
  const op = 'getAttempts';
  fields(op, 'request', req, GET_ATTEMPTS_KEYS);
  checkId(op, req['id']);
  optional(req['limit'], () => int(op, 'limit', req['limit'], 1, MAX_LIST_LIMIT));
  const cursor = req['cursor'];
  if (cursor !== undefined && (typeof cursor !== 'string' || !/^\d{1,16}$/.test(cursor) || !Number.isSafeInteger(Number(cursor)))) {
    bad(op, 'cursor must be a decimal token');
  }
}

export function checkPaused(paused: unknown): asserts paused is boolean {
  if (typeof paused !== 'boolean') bad('setPaused', 'paused must be a boolean');
}

export function checkClaim(req: unknown, limits: StoreCapabilities['limits']): asserts req is ClaimRequest {
  const op = 'claim';
  fields(op, 'request', req, CLAIM_KEYS);
  checkId(op, req['workerId'], undefined, 'workerId');
  checkId(op, req['claimId'], undefined, 'claimId');
  int(op, 'limit', req['limit'], 1, limits.maxClaimLimit);
  checkDuration(op, 'leaseMs', req['leaseMs'], 1);
  const byName = req['leaseMsByName'];
  if (byName !== undefined) {
    if (typeof byName !== 'object' || byName === null || Array.isArray(byName)) bad(op, 'leaseMsByName must be an object');
    for (const [name, ms] of Object.entries(byName)) checkDuration(op, `leaseMsByName.${name}`, ms, 1);
  }
  const names = req['names'];
  if (names !== undefined && (!Array.isArray(names) || !names.every((n) => n === null || typeof n === 'string'))) {
    bad(op, 'names must be an array of strings or null');
  }
  optional(req['order'], () => oneOf(op, 'order', req['order'], ['fifo', 'lifo']));
  optional(req['maxFormat'], () => int(op, 'maxFormat', req['maxFormat'], 1));
  checkHistory(op, req['history'], true);
  optional(req['hold'], () => oneOf(op, 'hold', req['hold'], [true, false]));
}

function checkFenced(op: StoreOp, req: unknown, allowed: readonly string[]): asserts req is Fields {
  fields(op, 'request', req, allowed);
  checkId(op, req['id']);
  int(op, 'token', req['token'], 0);
}

export function checkComplete(req: unknown): asserts req is CompleteRequest {
  checkFenced('complete', req, COMPLETE_KEYS);
  payload('complete', 'result', req['result'], true);
  checkHistory('complete', req['history'], false);
  checkRetention('complete', req['retention']);
}

export function checkFail(req: unknown): asserts req is FailRequest {
  checkFenced('fail', req, FAIL_KEYS);
  payload('fail', 'error', req['error'], false);
  optional(req['retryInMs'], () => checkDuration('fail', 'retryInMs', req['retryInMs'], 0));
  checkHistory('fail', req['history'], false);
  checkDeadLetterExt('fail', req['deadLetter']);
  checkRetention('fail', req['retention']);
}

export function checkRenew(req: unknown): asserts req is RenewRequest {
  checkFenced('renew', req, RENEW_KEYS);
  checkDuration('renew', 'leaseMs', req['leaseMs'], 1);
  optional(req['started'], () => oneOf('renew', 'started', req['started'], [true, false]));
  if (req['batchId'] !== undefined) {
    checkId('renew', req['batchId'], undefined, 'batchId');
    if (req['started'] !== true) bad('renew', 'batchId needs started: true');
  }
}

export function checkSetProgress(req: unknown): asserts req is SetProgressRequest {
  checkFenced('setProgress', req, SET_PROGRESS_KEYS);
  payload('setProgress', 'progress', req['progress'], false);
  optional(req['field'], () => oneOf('setProgress', 'field', req['field'], ['progress', 'batchProgress']));
  optional(req['publish'], () => oneOf('setProgress', 'publish', req['publish'], [true, false]));
}

export function checkRelease(req: unknown): asserts req is ReleaseRequest {
  const op = 'release';
  checkFenced(op, req, RELEASE_KEYS);
  optional(req['delayMs'], () => checkDuration(op, 'delayMs', req['delayMs'], 0));
  oneOf(op, 'refundAttempt', req['refundAttempt'], [true, false]);
  oneOf(op, 'handlerStarted', req['handlerStarted'], [true, false]);
  optional(req['reason'], () => oneOf(op, 'reason', req['reason'], RELEASE_REASONS));
  checkHistory(op, req['history'], false);
}

export function checkSweep(req: unknown, limits: StoreCapabilities['limits']): asserts req is SweepRequest {
  const op = 'sweep';
  fields(op, 'request', req, SWEEP_KEYS);
  int(op, 'limit', req['limit'], 1, limits.maxClaimLimit);
  int(op, 'maxCrashes', req['maxCrashes'], 1, INT32_MAX);
  payload(op, 'failError', req['failError'], false);
  payload(op, 'poisonError', req['poisonError'], false);
  optional(req['maxFormat'], () => int(op, 'maxFormat', req['maxFormat'], 1));
  checkHistory(op, req['history'], false);
  checkDeadLetterExt(op, req['deadLetter']);
  checkRetention(op, req['retention']);
}

export function checkNamespace(op: StoreOp, ns: unknown): asserts ns is NamespaceScope {
  fields(op, 'scope', ns, ['namespace']);
  if (typeof ns['namespace'] !== 'string' || ns['namespace'] === '') bad(op, 'scope.namespace must be a non-empty string');
}

/** Format versions are integers from 1 with `minReadable <= current <= maxReadable`. */
export function checkEnsureMeta(req: unknown): asserts req is EnsureNamespaceMetaRequest {
  const op = 'ensureNamespaceMeta';
  fields(op, 'request', req, ENSURE_META_KEYS);
  for (const key of ['current', 'minReadable', 'maxReadable']) int(op, key, req[key], 1, INT32_MAX);
  const { current, minReadable, maxReadable } = req as unknown as EnsureNamespaceMetaRequest;
  if (minReadable > current || current > maxReadable) bad(op, 'versions must satisfy minReadable <= current <= maxReadable');
  checkId(op, req['sureqVersion'], undefined, 'sureqVersion');
}

/** A schedule key: non-empty, at most 200 UTF-8 bytes. */
export function checkScheduleKey(op: StoreOp, req: unknown, allowed: readonly string[] = ['key']): asserts req is { key: string } {
  fields(op, 'request', req, allowed);
  checkId(op, req['key'], MAX_SCHEDULE_KEY_BYTES, 'key');
}

function nullable(v: unknown, check: () => void): void {
  if (v !== null) check();
}

export function checkPutSchedule(req: unknown, limits: StoreCapabilities['limits']): asserts req is PutScheduleRequest {
  const op = 'putSchedule';
  fields(op, 'request', req, ['schedule', 'expectedRev', 'firstJob']);
  nullable(req['expectedRev'], () => int(op, 'expectedRev', req['expectedRev'], 1));
  if (req['firstJob'] !== undefined) {
    if (req['expectedRev'] !== null) bad(op, 'firstJob is only sent with expectedRev null');
    checkNewJob(req['firstJob'], limits.maxIdBytes, op);
  }
  const s = req['schedule'];
  fields(op, 'schedule', s, SCHEDULE_KEYS);
  checkId(op, s['key'], MAX_SCHEDULE_KEY_BYTES, 'key');
  int(op, 'formatVersion', s['formatVersion'], 1, INT32_MAX);
  oneOf(op, 'kind', s['kind'], ['cron', 'every']);
  if (s['kind'] === 'cron' ? s['cron'] === undefined : s['everyMs'] === undefined) bad(op, `kind ${String(s['kind'])} needs ${s['kind'] === 'cron' ? 'cron' : 'everyMs'}`);
  for (const name of ['cron', 'tz']) optional(s[name], () => checkId(op, s[name], undefined, name));
  optional(s['everyMs'], () => int(op, 'everyMs', s['everyMs'], 1));
  optional(s['anchorAt'], () => int(op, 'anchorAt', s['anchorAt'], 0));
  const t = s['template'];
  fields(op, 'template', t, ['name', 'data', 'opts']);
  nullable(t['name'], () => checkId(op, t['name'], undefined, 'template.name'));
  payload(op, 'template.data', t['data'], false);
  fields(op, 'template.opts', t['opts'], Object.keys(t['opts'] ?? {}));
  oneOf(op, 'overlap', s['overlap'], ['skip', 'queue', 'allow']);
  int(op, 'maxQueued', s['maxQueued'], 1, 1000);
  oneOf(op, 'paused', s['paused'], [true, false]);
  int(op, 'nextRunAt', s['nextRunAt'], 0);
  nullable(s['lastFiredFor'], () => int(op, 'lastFiredFor', s['lastFiredFor'], 0));
  nullable(s['lastJobId'], () => checkId(op, s['lastJobId'], undefined, 'lastJobId'));
  const ticks = s['queuedTicks'];
  if (!Array.isArray(ticks) || !ticks.every((n) => Number.isSafeInteger(n))) bad(op, 'queuedTicks must be an array of integers');
  int(op, 'runCount', s['runCount'], 0);
  checkId(op, s['definitionHash'], undefined, 'definitionHash');
  int(op, 'definitionVersion', s['definitionVersion'], 0);
  checkScheduleReserved(op, s);
}

/** The reserved schedule fields: shapes only, the store never reads them. */
function checkScheduleReserved(op: StoreOp, s: Fields): void {
  const opt = (name: string, check: () => void): void => optional(s[name], () => nullable(s[name], check));
  opt('missed', () => oneOf(op, 'missed', s['missed'], ['skip', 'runOnce', 'catchUp']));
  opt('toleranceMs', () => int(op, 'toleranceMs', s['toleranceMs'], 0));
  opt('catchUp', () => {
    fields(op, 'catchUp', s['catchUp'], ['max', 'windowMs']);
    const c = s['catchUp'] as Fields;
    optional(c['max'], () => int(op, 'catchUp.max', c['max'], 0));
    optional(c['windowMs'], () => int(op, 'catchUp.windowMs', c['windowMs'], 0));
  });
  opt('startAt', () => int(op, 'startAt', s['startAt'], 0));
  opt('endAt', () => int(op, 'endAt', s['endAt'], 0));
  opt('limit', () => int(op, 'limit', s['limit'], 0, INT32_MAX));
  opt('endedReason', () => oneOf(op, 'endedReason', s['endedReason'], ['endAt', 'limit']));
  checkExt(op, s['ext']);
}

export function checkListSchedules(req: unknown): asserts req is ListSchedulesRequest {
  const op = 'listSchedules';
  fields(op, 'request', req, ['cursor', 'limit']);
  optional(req['cursor'], () => checkId(op, req['cursor'], undefined, 'cursor'));
  int(op, 'limit', req['limit'], 1, MAX_LIST_LIMIT);
}

export function checkDeleteSchedule(req: unknown): asserts req is DeleteScheduleRequest {
  const op = 'deleteSchedule';
  checkScheduleKey(op, req, ['key', 'expectedRev']);
  optional((req as Fields)['expectedRev'], () => int(op, 'expectedRev', (req as Fields)['expectedRev'], 1));
}

export function checkListDue(req: unknown): asserts req is { limit: number } {
  fields('listDueSchedules', 'request', req, ['limit']);
  int('listDueSchedules', 'limit', req['limit'], 1, MAX_LIST_LIMIT);
}

/** The batch form of a fire request: `jobs` given, not left out or set to `undefined`. */
export const isBatchFire = (req: FireScheduleRequest | FireScheduleBatchRequest): req is FireScheduleBatchRequest =>
  (req as { jobs?: unknown }).jobs !== undefined;

export function checkFire(req: unknown, limits: StoreCapabilities['limits']): asserts req is FireScheduleRequest | FireScheduleBatchRequest {
  const op = 'fireSchedule';
  fields(op, 'request', req, ['key', 'expectedRev', 'mode', 'nextRunAt', 'job', 'jobs', 'bypassOverlap', 'endedReason']);
  checkId(op, req['key'], MAX_SCHEDULE_KEY_BYTES, 'key');
  int(op, 'expectedRev', req['expectedRev'], 1);
  oneOf(op, 'mode', req['mode'], ['tick', 'backlog']);
  if (req['mode'] === 'tick') {
    if (req['nextRunAt'] !== null) int(op, 'nextRunAt', req['nextRunAt'], 1);
  } else if (req['nextRunAt'] !== undefined) bad(op, 'nextRunAt is only sent in tick mode');
  if (req['job'] !== undefined) {
    if (req['nextRunAt'] === null) bad(op, 'nextRunAt null is only sent with jobs');
    for (const name of ['jobs', 'bypassOverlap', 'endedReason']) if (req[name] !== undefined) bad(op, `${name} is only sent with jobs, not job`);
  }
  optional(req['bypassOverlap'], () => oneOf(op, 'bypassOverlap', req['bypassOverlap'], [true, false]));
  if (req['nextRunAt'] === null) oneOf(op, 'endedReason', req['endedReason'], ['endAt', 'limit']);
  else if (req['endedReason'] !== undefined) bad(op, 'endedReason is only sent when nextRunAt is null');
  if ((req['job'] === undefined) === (req['jobs'] === undefined)) bad(op, 'send exactly one of job and jobs');
  const jobs = req['jobs'] === undefined ? [req['job']] : req['jobs'];
  if (!Array.isArray(jobs)) bad(op, 'jobs must be an array');
  for (const j of jobs) {
    checkNewJob(j, limits.maxIdBytes, op);
    if ((j as Fields)['singletonKey'] !== undefined && (j as Fields)['singletonKey'] !== null) bad(op, 'a fired job takes no singletonKey');
  }
}

const REGISTER_WORKER_KEYS = [
  'workerId', 'queues', 'names', 'concurrency', 'sureqVersion', 'formatVersion', 'heartbeatIntervalMs', 'host', 'pid', 'labels', 'scheduler',
];
const WORKER_STATUS = ['running', 'paused', 'draining'];

/** The longest queue, worker id or claim name, in UTF-8 bytes (the limit core puts on worker ids). */
const MAX_NAME_BYTES = 255;
/** Worker labels, as core limits them: at most 10, each key and value 1 to 64 characters. */
const MAX_LABELS = 10;
const MAX_LABEL_CHARS = 64;

export function checkWorkerId(op: StoreOp, req: unknown): asserts req is { workerId: string } {
  fields(op, 'request', req, ['workerId']);
  checkId(op, req['workerId'], MAX_NAME_BYTES, 'workerId');
}

/** A queue or worker name list: strings, plain text, at most MAX_NAME_BYTES each; `null` is a name when `orNull`. */
function nameList(op: StoreOp, what: string, v: unknown, orNull: boolean): void {
  if (!Array.isArray(v) || !v.every((n) => typeof n === 'string' || (orNull && n === null))) {
    bad(op, `${what} must be an array of ${orNull ? 'strings or null' : 'non-empty strings'}`);
  }
  for (const n of v as Array<string | null>) {
    if (n === null) continue;
    if (n === '' && !orNull) bad(op, `${what} must be an array of non-empty strings`);
    if (encoder.encode(n).length > MAX_NAME_BYTES) bad(op, `${what} entries must be at most ${MAX_NAME_BYTES} UTF-8 bytes`);
    plainText(op, what, n);
  }
}

function checkLabels(op: StoreOp, labels: unknown): void {
  if (typeof labels !== 'object' || labels === null || Array.isArray(labels) || !Object.values(labels).every((v) => typeof v === 'string')) {
    bad(op, 'labels must be an object of strings');
  }
  const entries = Object.entries(labels);
  if (entries.length > MAX_LABELS) bad(op, `labels must have at most ${MAX_LABELS} entries`);
  for (const [k, v] of entries as Array<[string, string]>) {
    for (const x of [k, v]) {
      if (x.length < 1 || x.length > MAX_LABEL_CHARS) bad(op, `a label key and value must be 1 to ${MAX_LABEL_CHARS} characters`);
      plainText(op, 'labels', x);
    }
  }
}

export function checkRegisterWorker(req: unknown): asserts req is RegisterWorkerRequest {
  const op = 'registerWorker';
  fields(op, 'request', req, REGISTER_WORKER_KEYS);
  checkId(op, req['workerId'], MAX_NAME_BYTES, 'workerId');
  nameList(op, 'queues', req['queues'], false);
  if (req['names'] !== undefined) nameList(op, 'names', req['names'], true);
  int(op, 'concurrency', req['concurrency'], 1, INT32_MAX);
  checkId(op, req['sureqVersion'], undefined, 'sureqVersion');
  int(op, 'formatVersion', req['formatVersion'], 1, INT32_MAX);
  int(op, 'heartbeatIntervalMs', req['heartbeatIntervalMs'], 1);
  if (typeof req['host'] !== 'string') bad(op, 'host must be a string');
  plainText(op, 'host', req['host']);
  nullable(req['pid'], () => int(op, 'pid', req['pid'], 0, INT32_MAX));
  checkLabels(op, req['labels']);
  oneOf(op, 'scheduler', req['scheduler'], [true, false]);
}

export function checkHeartbeatWorker(req: unknown): asserts req is HeartbeatWorkerRequest {
  const op = 'heartbeatWorker';
  fields(op, 'request', req, ['workerId', 'activeJobs', 'concurrency', 'status', 'scheduler']);
  checkId(op, req['workerId'], MAX_NAME_BYTES, 'workerId');
  int(op, 'activeJobs', req['activeJobs'], 0, INT32_MAX);
  int(op, 'concurrency', req['concurrency'], 1, INT32_MAX);
  oneOf(op, 'status', req['status'], WORKER_STATUS);
  oneOf(op, 'scheduler', req['scheduler'], [true, false]);
}

export function checkListWorkers(req: unknown): asserts req is { queue?: string } {
  fields('listWorkers', 'request', req, ['queue']);
  optional(req['queue'], () => checkId('listWorkers', req['queue'], MAX_NAME_BYTES, 'queue'));
}

export function checkPurgeWorkers(req: unknown): asserts req is { staleIntervals: number; limit: number } {
  fields('purgeWorkers', 'request', req, ['staleIntervals', 'limit']);
  int('purgeWorkers', 'staleIntervals', req['staleIntervals'], 0);
  int('purgeWorkers', 'limit', req['limit'], 1, MAX_LIST_LIMIT);
}

const CHANGED_SINCE_KEYS = ['cursor', 'limit', 'lookbackMs'];

/** A `changedSince` request: a cursor string or null, a limit of 1 to 1000, a lookback of 0 or more. */
export function checkChangedSince(req: unknown): asserts req is ChangedSinceRequest {
  const op = 'changedSince';
  fields(op, 'request', req, CHANGED_SINCE_KEYS);
  if (req['cursor'] !== null && typeof req['cursor'] !== 'string') bad(op, 'cursor must be a string or null');
  int(op, 'limit', req['limit'], 1, 1000);
  int(op, 'lookbackMs', req['lookbackMs'], 0);
}
