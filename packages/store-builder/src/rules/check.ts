// Request checks (rule 3): every request is checked before anything is read or written; a bad request throws
// `StoreRequestError`. Unknown fields are refused, so a field the store does not handle yet never slips through.
import { EXT_MAX_BYTES, StoreRequestError } from '@sureq/core';

export type Pred = (v: unknown) => boolean;

export const bad = (op: string, message: string): never => {
  throw new StoreRequestError(message, { operation: op });
};
export const isObj = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
export const int = (min: number, max = Number.MAX_SAFE_INTEGER): Pred => (v) => Number.isSafeInteger(v) && (v as number) >= min && (v as number) <= max;
// WHY: U+0000 and half of a surrogate pair are refused in every string kept as text: Postgres text refuses the first
// and silently replaces the second, so a store that kept them would read back something else.
const BAD_TEXT = /\0|[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
/** A string with no U+0000 and no unpaired surrogate. */
export const goodText = (v: string): boolean => !BAD_TEXT.test(v);
export const str: Pred = (v) => typeof v === 'string' && goodText(v);
export const text: Pred = (v) => str(v) && v !== '';
export const optText: Pred = (v) => v === null || str(v);
export const bool: Pred = (v) => typeof v === 'boolean';
export const payload: Pred = (v) => typeof v === 'string' || v instanceof Uint8Array;
export const optPayload: Pred = (v) => v === null || payload(v);
export const oneOf = (...values: unknown[]): Pred => (v) => values.includes(v);
export const idOf = (maxBytes: number): Pred => (v) => text(v) && new TextEncoder().encode(v as string).length <= maxBytes;

const INT32_MAX = 2_147_483_647;
const INT32_MIN = -2_147_483_648;
const encoder = new TextEncoder();
/** An array of text strings, or null. */
export const strList: Pred = (v) => v === null || (Array.isArray(v) && v.every(str));
/** A plain JSON value whose strings and keys are good text, at most 64 levels deep. */
function isJson(v: unknown, depth = 0): boolean {
  if (depth > 64) return false;
  if (typeof v === 'string') return goodText(v);
  if (v === null || typeof v === 'boolean') return true;
  if (typeof v === 'number') return Number.isFinite(v);
  if (Array.isArray(v)) return v.every((x) => isJson(x, depth + 1));
  if (typeof v !== 'object' || Object.getPrototypeOf(v) !== Object.prototype) return false;
  return Object.entries(v).every(([k, x]) => goodText(k) && isJson(x, depth + 1));
}

/** `ext`: absent, null, or a JSON object of at most `EXT_MAX_BYTES` UTF-8 bytes of JSON. */
export function checkExt(op: string, ext: unknown): void {
  if (ext === undefined || ext === null) return;
  if (!isObj(ext) || !isJson(ext)) bad(op, 'ext must be a JSON object or null, with no U+0000 or unpaired surrogate in its text');
  if (encoder.encode(JSON.stringify(ext)).length > EXT_MAX_BYTES) bad(op, `ext must be at most ${EXT_MAX_BYTES} UTF-8 bytes of JSON`);
}

/** The object has only the listed fields, each passing its check, and all of `required`. Unknown fields are refused. */
export function check(op: string, what: string, v: unknown, spec: Record<string, Pred>, required: readonly string[] = []): void {
  if (!isObj(v)) return bad(op, `${what} must be an object`);
  for (const [key, value] of Object.entries(v)) {
    if (value === undefined) continue;
    if (!spec[key]) bad(op, `unknown field ${what}.${key}`);
    else if (!spec[key]!(value)) bad(op, `${what}.${key} is invalid`);
  }
  for (const key of required) if (v[key] === undefined) bad(op, `${what}.${key} is required`);
}

/** Core never sees an instant past the safe integer range. */
export function safeAt(op: string, at: number, what: string): void {
  if (at > Number.MAX_SAFE_INTEGER) bad(op, `${what} beyond the safe integer range`);
}

export const SCOPE = { namespace: text, queue: text };
export const FENCED = { id: text, token: int(0) };

/** A job to insert (`add`, and the job a `fireSchedule` inserts). */
export function checkJob(op: string, job: unknown, maxIdBytes: number): void {
  check(op, 'job', job, {
    id: idOf(maxIdBytes), name: optText, data: payload, dataVersion: (v) => v === null || int(INT32_MIN, INT32_MAX)(v), formatVersion: int(1),
    priority: int(Number.MIN_SAFE_INTEGER), first: bool, delayMs: int(0), runAt: int(0), maxAttempts: int(1), backoff: optPayload, timeout: optPayload,
    idempotencyKey: optText, keep: optPayload, uniqueWhile: oneOf('pending', 'retained'), onDuplicate: oneOf('ignore', 'replace', 'reject'),
    singletonKey: (v) => v === null || idOf(maxIdBytes)(v), defaulted: (v) => Array.isArray(v) && v.every((f) => ['priority', 'maxAttempts', 'backoff'].includes(f)),
    // Reserved: shapes only, the store never reads them; `ext` is checked below.
    tags: strList, codec: strList, context: optPayload, meta: optPayload, ext: () => true, missedTicks: (v) => v === null || int(0, INT32_MAX)(v),
  }, ['id', 'data', 'formatVersion', 'maxAttempts']);
  checkExt(op, (job as { ext?: unknown }).ext);
  // WHY: `id#<seq>` is the key a superseded record moves to (history), so a new job may not take one.
  if (/#-?\d+$/.test((job as { id: string }).id)) bad(op, 'id must not end in "#" and digits');
  const { delayMs, runAt } = job as { delayMs?: unknown; runAt?: unknown };
  if (delayMs !== undefined && runAt !== undefined) bad(op, 'delayMs and runAt cannot both be set');
}
