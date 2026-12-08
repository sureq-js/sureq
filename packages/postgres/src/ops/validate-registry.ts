import type {
  DeleteScheduleRequest, EnsureNamespaceMetaRequest, FireScheduleBatchRequest, FireScheduleRequest, HeartbeatWorkerRequest,
  ListSchedulesRequest, NamespaceScope, PutScheduleRequest, RegisterWorkerRequest,
} from '@sureq/core';
import {
  INT32_MAX, MAX_NAME_BYTES, bad, checkExt, checkId, checkNewJob, checkScope, fields, int, isJson, oneOf, optional, payload, plainText,
} from './validate.js';

// Request checks of the worker registry, the namespace format record and schedules, as the memory store applies them.
// Values stored in 32-bit integer columns are also bounded to that range.

type Fields = Record<string, unknown>;

const MAX_LIST_LIMIT = 1000;
const MAX_SCHEDULE_KEY_BYTES = 200;
const ENSURE_META_KEYS = ['current', 'minReadable', 'maxReadable', 'sureqVersion'];
const SCHEDULE_KEYS = [
  'formatVersion', 'key', 'kind', 'cron', 'tz', 'everyMs', 'anchorAt', 'template', 'overlap', 'maxQueued', 'paused', 'nextRunAt',
  'lastFiredFor', 'lastJobId', 'queuedTicks', 'runCount', 'definitionHash', 'definitionVersion',
  'missed', 'toleranceMs', 'catchUp', 'startAt', 'endAt', 'limit', 'endedReason', 'ext',
];
const REGISTER_WORKER_KEYS = [
  'workerId', 'queues', 'names', 'concurrency', 'sureqVersion', 'formatVersion', 'heartbeatIntervalMs', 'host', 'pid', 'labels', 'scheduler',
];
// Worker labels, as core limits them: at most 10, each key and value 1 to 64 characters.
const MAX_LABELS = 10;
const MAX_LABEL_CHARS = 64;
const WORKER_STATUS = ['running', 'paused', 'draining'];

function nullable(v: unknown, check: () => void): void {
  if (v !== null) check();
}

export function checkNamespace(op: string, ns: unknown): asserts ns is NamespaceScope {
  fields(op, 'scope', ns, ['namespace']);
  if (typeof ns['namespace'] !== 'string' || ns['namespace'] === '') bad(op, 'scope.namespace must be a non-empty string');
}

/** Format versions are integers from 1 with `minReadable <= current <= maxReadable`. */
export function checkEnsureMeta(ns: unknown, req: unknown): asserts req is EnsureNamespaceMetaRequest {
  const op = 'ensureNamespaceMeta';
  checkNamespace(op, ns);
  fields(op, 'request', req, ENSURE_META_KEYS);
  for (const key of ['current', 'minReadable', 'maxReadable']) int(op, key, req[key], 1, INT32_MAX);
  const { current, minReadable, maxReadable } = req as unknown as EnsureNamespaceMetaRequest;
  if (minReadable > current || current > maxReadable) bad(op, 'versions must satisfy minReadable <= current <= maxReadable');
  checkId(op, req['sureqVersion'], undefined, 'sureqVersion');
}

/** A schedule key: non-empty, at most 200 UTF-8 bytes. */
export function checkScheduleKey(op: string, scope: unknown, req: unknown, allowed: readonly string[] = ['key']): asserts req is { key: string } {
  checkScope(op, scope);
  fields(op, 'request', req, allowed);
  checkId(op, req['key'], MAX_SCHEDULE_KEY_BYTES, 'key');
}

export function checkPutSchedule(scope: unknown, req: unknown, maxIdBytes: number): asserts req is PutScheduleRequest {
  const op = 'putSchedule';
  checkScope(op, scope);
  fields(op, 'request', req, ['schedule', 'expectedRev', 'firstJob']);
  nullable(req['expectedRev'], () => int(op, 'expectedRev', req['expectedRev'], 1));
  if (req['firstJob'] !== undefined) {
    if (req['expectedRev'] !== null) bad(op, 'firstJob is only sent with expectedRev null');
    checkNewJob(op, req['firstJob'], maxIdBytes);
  }
  const s = req['schedule'];
  fields(op, 'schedule', s, SCHEDULE_KEYS);
  checkId(op, s['key'], MAX_SCHEDULE_KEY_BYTES, 'key');
  int(op, 'formatVersion', s['formatVersion'], 1, INT32_MAX);
  oneOf(op, 'kind', s['kind'], ['cron', 'every']);
  if (s['kind'] === 'cron' ? s['cron'] === undefined : s['everyMs'] === undefined) {
    bad(op, `kind ${String(s['kind'])} needs ${s['kind'] === 'cron' ? 'cron' : 'everyMs'}`);
  }
  for (const name of ['cron', 'tz']) optional(s[name], () => checkId(op, s[name], undefined, name));
  optional(s['everyMs'], () => int(op, 'everyMs', s['everyMs'], 1));
  optional(s['anchorAt'], () => int(op, 'anchorAt', s['anchorAt'], 0));
  const t = s['template'];
  fields(op, 'template', t, ['name', 'data', 'opts']);
  nullable(t['name'], () => checkId(op, t['name'], undefined, 'template.name'));
  payload(op, 'template.data', t['data'], false);
  fields(op, 'template.opts', t['opts'], Object.keys(t['opts'] ?? {}));
  if (!isJson(t['opts'])) bad(op, 'template.opts must be JSON, with no U+0000 or unpaired surrogate in its text');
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
function checkScheduleReserved(op: string, s: Fields): void {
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

export function checkListSchedules(scope: unknown, req: unknown): asserts req is ListSchedulesRequest {
  const op = 'listSchedules';
  checkScope(op, scope);
  fields(op, 'request', req, ['cursor', 'limit']);
  optional(req['cursor'], () => checkId(op, req['cursor'], undefined, 'cursor'));
  int(op, 'limit', req['limit'], 1, MAX_LIST_LIMIT);
}

export function checkDeleteSchedule(scope: unknown, req: unknown): asserts req is DeleteScheduleRequest {
  const op = 'deleteSchedule';
  checkScheduleKey(op, scope, req, ['key', 'expectedRev']);
  optional((req as Fields)['expectedRev'], () => int(op, 'expectedRev', (req as Fields)['expectedRev'], 1));
}

export function checkListDue(scope: unknown, req: unknown): asserts req is { limit: number } {
  checkScope('listDueSchedules', scope);
  fields('listDueSchedules', 'request', req, ['limit']);
  int('listDueSchedules', 'limit', req['limit'], 1, MAX_LIST_LIMIT);
}

/** The batch form of a fire request: `jobs` given, not left out or set to `undefined`. */
export const isBatchFire = (req: FireScheduleRequest | FireScheduleBatchRequest): req is FireScheduleBatchRequest =>
  (req as { jobs?: unknown }).jobs !== undefined;

export function checkFire(scope: unknown, req: unknown, maxIdBytes: number): asserts req is FireScheduleRequest | FireScheduleBatchRequest {
  const op = 'fireSchedule';
  checkScope(op, scope);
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
    checkNewJob(op, j, maxIdBytes);
    if ((j as Fields)['singletonKey'] !== undefined && (j as Fields)['singletonKey'] !== null) bad(op, 'a fired job takes no singletonKey');
  }
}

export function checkWorkerId(op: string, ns: unknown, req: unknown): asserts req is { workerId: string } {
  checkNamespace(op, ns);
  fields(op, 'request', req, ['workerId']);
  checkId(op, req['workerId'], MAX_NAME_BYTES, 'workerId');
}

/** A queue or worker name list: strings, plain text, at most MAX_NAME_BYTES each; `null` is a name when `orNull`. */
function nameList(op: string, what: string, v: unknown, orNull: boolean): void {
  if (!Array.isArray(v) || !v.every((n) => typeof n === 'string' || (orNull && n === null))) {
    bad(op, `${what} must be an array of ${orNull ? 'strings or null' : 'non-empty strings'}`);
  }
  for (const n of v as Array<string | null>) {
    if (n === null) continue;
    if (n === '' && !orNull) bad(op, `${what} must be an array of non-empty strings`);
    if (new TextEncoder().encode(n).length > MAX_NAME_BYTES) bad(op, `${what} entries must be at most ${MAX_NAME_BYTES} UTF-8 bytes`);
    plainText(op, what, n);
  }
}

function checkLabels(op: string, labels: unknown): void {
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

export function checkRegisterWorker(ns: unknown, req: unknown): asserts req is RegisterWorkerRequest {
  const op = 'registerWorker';
  checkNamespace(op, ns);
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

export function checkHeartbeatWorker(ns: unknown, req: unknown): asserts req is HeartbeatWorkerRequest {
  const op = 'heartbeatWorker';
  checkNamespace(op, ns);
  fields(op, 'request', req, ['workerId', 'activeJobs', 'concurrency', 'status', 'scheduler']);
  checkId(op, req['workerId'], MAX_NAME_BYTES, 'workerId');
  int(op, 'activeJobs', req['activeJobs'], 0, INT32_MAX);
  int(op, 'concurrency', req['concurrency'], 1, INT32_MAX);
  oneOf(op, 'status', req['status'], WORKER_STATUS);
  oneOf(op, 'scheduler', req['scheduler'], [true, false]);
}

export function checkListWorkers(ns: unknown, req: unknown): asserts req is { queue?: string } {
  checkNamespace('listWorkers', ns);
  fields('listWorkers', 'request', req, ['queue']);
  optional(req['queue'], () => checkId('listWorkers', req['queue'], MAX_NAME_BYTES, 'queue'));
}

export function checkPurgeWorkers(ns: unknown, req: unknown): asserts req is { staleIntervals: number; limit: number } {
  checkNamespace('purgeWorkers', ns);
  fields('purgeWorkers', 'request', req, ['staleIntervals', 'limit']);
  int('purgeWorkers', 'staleIntervals', req['staleIntervals'], 0);
  int('purgeWorkers', 'limit', req['limit'], 1, MAX_LIST_LIMIT);
}
