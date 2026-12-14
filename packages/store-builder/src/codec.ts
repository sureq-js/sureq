import { StoreError, type JobRecord, type JobState } from '@sureq/core';

/** The flat fields of a job that `scanJobs` filters and orders on, ready to store as columns next to its text. */
export interface JobColumns {
  /** The job id. */
  id: string;
  /** The job's state. */
  state: JobState;
  /** The job name, or null for an unnamed job. */
  name: string | null;
  /** Higher runs first. */
  priority: number;
  /** Insertion order in the scope. */
  seq: number;
  /** When the job is due. */
  runAt: number;
  /** When it was last claimed, or null. */
  startedAt: number | null;
  /** When it finished, or null. */
  finishedAt: number | null;
  /** The last fencing token issued to it. */
  token: number;
  /** When its lease expires, or null without a lease. */
  leaseExpiresAt: number | null;
  /** Its lease owner, or null without a lease. */
  leaseOwner: string | null;
  /** The id of the claim call that took it, or null without a lease. */
  claimId: string | null;
  /** Its singleton key, or null. */
  singletonKey: string | null;
  /** True while it holds its singleton key. */
  singletonHeld: boolean;
  /** The record format it was written in. */
  formatVersion: number;
  /** When it became a dead letter, or null. */
  deadLetterAt: number | null;
  /** Why it became a dead letter, or null. */
  deadLetterReason: string | null;
}

const ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
const INDEX = new Map([...ALPHABET].map((c, i) => [c, i]));

function toBase64(bytes: Uint8Array): string {
  let out = '';
  for (let i = 0; i < bytes.length; i += 3) {
    const a = bytes[i]!;
    const b = bytes[i + 1];
    const c = bytes[i + 2];
    const n = (a << 16) | ((b ?? 0) << 8) | (c ?? 0);
    out += ALPHABET[n >> 18]! + ALPHABET[(n >> 12) & 63]!;
    out += b === undefined ? '=' : ALPHABET[(n >> 6) & 63]!;
    out += c === undefined ? '=' : ALPHABET[n & 63]!;
  }
  return out;
}

const corrupt = (message: string): StoreError => new StoreError(message, { operation: 'decode', retryable: false, outcomeUnknown: false });
// Any character outside the base64 alphabet and `=`.
const NON_BASE64 = /[^A-Za-z0-9+/=]/u;
// Whole groups of four, with the last group padded to four by one or two `=`.
const CANONICAL = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

function fromBase64(text: string): Uint8Array {
  // WHY: a regex finds the first bad character without spreading a large payload into an array; `u` reports a whole code point.
  const bad = NON_BASE64.exec(text)?.[0];
  if (bad !== undefined) throw corrupt(`invalid base64 character ${JSON.stringify(bad)} in stored bytes`);
  if (!CANONICAL.test(text)) throw corrupt(`malformed base64 of length ${text.length} in stored bytes`);
  const digits = text.replace(/=+$/, '');
  const bytes = new Uint8Array(Math.floor((digits.length * 3) / 4));
  let bits = 0;
  let acc = 0;
  let at = 0;
  for (const ch of digits) {
    acc = ((acc << 6) | INDEX.get(ch)!) & 0xffffff;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      bytes[at++] = (acc >> bits) & 255;
    }
  }
  return bytes;
}

// JSON has no byte arrays: a Uint8Array (a Node Buffer too) is written as {"$u8":"<base64>"} and read back as one. So
// that no user object is mistaken for a marker, an object whose only key is `$u8` or `$obj` is written wrapped as
// {"$obj":<object>} and unwrapped on read. Reading goes top down, so the inside of a wrapper is never read as a marker.
const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
const looksLikeMarker = (v: Record<string, unknown>): boolean => {
  const keys = Object.keys(v);
  return keys.length === 1 && (keys[0] === '$u8' || keys[0] === '$obj');
};
const wrappers = new WeakSet<object>();

// A function, not an arrow: `this[key]` is the raw value, before JSON.stringify calls a Buffer's toJSON.
function replacer(this: Record<string, unknown>, key: string, value: unknown): unknown {
  const raw = this[key];
  if (raw instanceof Uint8Array) return { $u8: toBase64(raw) };
  if (isRecord(value) && !wrappers.has(this) && looksLikeMarker(value)) {
    const wrapper = { $obj: value };
    wrappers.add(wrapper);
    return wrapper;
  }
  return value;
}

function revive(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(revive);
  if (!isRecord(value)) return value;
  const keys = Object.keys(value);
  const only = keys.length === 1 ? keys[0] : undefined;
  if (only === '$u8' && typeof value['$u8'] === 'string') return fromBase64(value['$u8']);
  if (only === '$obj' && isRecord(value['$obj'])) return reviveFields(value['$obj']);
  return reviveFields(value);
}

// Object.fromEntries defines own keys, so a stored `__proto__` key stays a key and never sets the prototype.
function reviveFields(value: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, revive(v)]));
}

/** Any record to text, with byte arrays kept. */
export function encodeBody(value: unknown): string {
  return JSON.stringify(value, replacer);
}

/** Text written by `encodeBody` back to the value, with byte arrays restored. */
export function decodeBody<T>(text: string): T {
  return revive(JSON.parse(text)) as T;
}

/** A job record to text. `decodeJob` reads it back equal, with `Uint8Array` payloads kept as bytes. */
export function encodeJob(rec: JobRecord): string {
  return encodeBody(rec);
}

/** Text written by `encodeJob` back to the job record. */
export function decodeJob(text: string): JobRecord {
  return decodeBody<JobRecord>(text);
}

/** The flat fields of a job that `scanJobs` filters and orders on. */
export function jobColumns(rec: JobRecord): JobColumns {
  return {
    id: rec.id,
    state: rec.state,
    name: rec.name,
    priority: rec.priority,
    seq: rec.seq,
    runAt: rec.runAt,
    startedAt: rec.startedAt,
    finishedAt: rec.finishedAt,
    token: rec.token,
    leaseExpiresAt: rec.lease?.expiresAt ?? null,
    leaseOwner: rec.lease?.owner ?? null,
    claimId: rec.lease?.claimId ?? null,
    singletonKey: rec.singletonKey,
    singletonHeld: rec.singletonHeld,
    formatVersion: rec.formatVersion,
    deadLetterAt: rec.deadLetter?.at ?? null,
    deadLetterReason: rec.deadLetter?.reason ?? null,
  };
}
