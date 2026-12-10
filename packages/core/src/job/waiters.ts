import { SureQError } from '../errors/base.js';
import {
  DeserializationError, FinishedTimeoutError, InvalidOptionError, JobCancelledError, JobFailedError, JobNotFoundError,
} from '../errors/catalog.js';
import { wrapStoreError } from '../errors/store.js';
import type { ClusterHub } from '../events/cluster-hub.js';
import type { ClusterEvent } from '../events/cluster-types.js';
import type { Unsubscribe } from '../events/types.js';
import { checkReadable, type FormatSupport } from '../format/support.js';
import { MAX_TIMER_MS, platform, type Timer } from '../platform/index.js';
import type { SerializedError } from '../serialize/error.js';
import type { StoreClient } from '../store/client.js';
import type { JobRecord, JobState, Scope } from '../store/contract.js';
import { payloadText, storedError } from './job.js';
import { isTerminal } from './states.js';

/** What the waiter registry needs from its queue object. */
export interface WaiterDeps {
  client: StoreClient;
  scope: Scope;
  /** `null`: the queue does not subscribe (`subscribe: false`). */
  hub: ClusterHub | null;
  /** `events.finishedPollMs` as resolved; `null` picks by the hub's status. */
  pollMs: number | null;
  random: () => number;
  /** The queue's result decoder. */
  deserialize(s: string): unknown;
  format: FormatSupport;
  /** Must not throw. */
  reportStore(e: SureQError, operation: string): void;
  closedError(): Error;
  /**
   * This object is still finishing job `id` itself (its outcome written or being written, not yet passed to
   * `local`): a read that finds no record keeps waiting, since the store may have deleted it with that write.
   */
  settling(id: string): boolean;
}

/** A terminal event of this queue object's own write. */
export interface LocalOutcome {
  id: string;
  seq: number;
  outcome: 'completed' | 'failed' | 'cancelled';
  /** The result as a store read decodes it: the stored text deserialized, `undefined` when none was stored. */
  result?: unknown;
  error?: SerializedError;
  /** The store deleted the job with the write, so no record is left to read. */
  removed: boolean;
}

type Outcome = { ok: true; value: unknown } | { ok: false; error: unknown };

interface Waiter {
  /** How many reads were sent before it registered: only a later read settles it. */
  after: number;
  settle(o: Outcome): void;
}

interface Entry {
  /** The waiters of each job generation (`seq`) that held this id. */
  bySeq: Map<number, Set<Waiter>>;
  /** The state last read, for the timeout error. */
  state: JobState | null;
}

/** For a failed record without a stored error, which the contract does not allow; better than hanging. */
const NO_ERROR: SerializedError = { v: 1, name: 'Error', message: 'the job failed without a stored error' };
const TIMEOUT_RULE = `an integer from 1 to ${MAX_TIMER_MS}`;
const SIGNAL_RULE = 'an AbortSignal';

/** Has what the waiter uses of an `AbortSignal`. */
const isSignal = (s: unknown): s is AbortSignal => typeof s === 'object' && s !== null && 'aborted' in s
  && typeof (s as AbortSignal).addEventListener === 'function' && typeof (s as AbortSignal).removeEventListener === 'function';

const failure = (error: unknown): Outcome => ({ ok: false, error });

/**
 * The pending `finished()` calls of one queue object. Events and polls only trigger reads; a waiter settles from a
 * stored record read after it registered (or from a local terminal event of a job the store already deleted). All
 * triggers of one turn are coalesced into one `listByIds`, one read at a time. While anything waits it holds one hub
 * retain and one poll timer; when nothing waits it holds nothing.
 */
export class FinishedWaiters {
  readonly #deps: WaiterDeps;
  readonly #entries = new Map<string, Entry>();
  /** Ids to read at the next flush. */
  readonly #pending = new Set<string>();
  #flushScheduled = false;
  #reading = false;
  /** Reads sent so far. */
  #sent = 0;
  /** The last read failed; the streak was reported. */
  #failing = false;
  #poll: Timer | undefined;
  #unsubscribe: Unsubscribe | undefined;
  #closed = false;

  constructor(deps: WaiterDeps) {
    this.#deps = deps;
  }

  /** Waiting ids. */
  get size(): number {
    return this.#entries.size;
  }

  wait(id: string, seq: number, opts: { timeoutMs?: number; signal?: AbortSignal } = {}): Promise<unknown> {
    if (this.#closed) return Promise.reject(this.#deps.closedError());
    const { timeoutMs, signal } = opts;
    if (timeoutMs !== undefined && !(Number.isInteger(timeoutMs) && timeoutMs >= 1 && timeoutMs <= MAX_TIMER_MS)) {
      const code = typeof timeoutMs === 'number' && !Number.isNaN(timeoutMs) ? 'out_of_range' : 'invalid_type';
      return Promise.reject(new InvalidOptionError('finished', [{ path: 'timeoutMs', code, message: `expected ${TIMEOUT_RULE}`, expected: TIMEOUT_RULE }]));
    }
    if (signal !== undefined && !isSignal(signal)) {
      return Promise.reject(new InvalidOptionError('finished', [{ path: 'signal', code: 'invalid_type', message: `expected ${SIGNAL_RULE}`, expected: SIGNAL_RULE }]));
    }
    if (signal?.aborted) return Promise.reject(signal.reason);
    return new Promise((resolve, reject) => {
      let timer: Timer | undefined;
      const onAbort = () => waiter.settle(failure(signal!.reason));
      const waiter: Waiter = {
        after: this.#sent,
        settle: (o) => {
          if (!this.#remove(id, seq, waiter)) return;
          timer?.cancel();
          signal?.removeEventListener('abort', onAbort);
          if (o.ok) resolve(o.value);
          else reject(o.error);
        },
      };
      this.#add(id, seq, waiter);
      if (timeoutMs !== undefined) {
        // Ref'd, like the poll: the caller awaits it.
        timer = platform.setTimer(() => {
          const state = this.#entries.get(id)?.state ?? null;
          waiter.settle(failure(new FinishedTimeoutError({ jobId: id, timeoutMs, state })));
        }, timeoutMs, { ref: true });
      }
      signal?.addEventListener('abort', onAbort, { once: true });
      this.#want([id]);
    });
  }

  /** A terminal local event of this queue object: re-read at once; settle from it when the store deleted the job. */
  local(e: LocalOutcome): void {
    const waiters = this.#entries.get(e.id)?.bySeq.get(e.seq);
    if (e.removed && waiters) {
      const o: Outcome = e.outcome === 'completed' ? { ok: true, value: e.result }
        : e.outcome === 'cancelled' ? failure(new JobCancelledError({ jobId: e.id }))
        : failure(new JobFailedError({ jobId: e.id, error: e.error ?? NO_ERROR }));
      for (const w of [...waiters]) w.settle(o);
    }
    this.#want([e.id]);
  }

  /** Something this object did may have ended job `id` (a remove): re-read it at once. */
  recheck(id: string): void {
    this.#want([id]);
  }

  /** The store is back: re-read every waiting id. */
  reconnected(): void {
    this.#want(this.#entries.keys());
  }

  /** Reject every pending waiter with `closedError()` and release everything; later waits reject the same way. */
  close(): void {
    this.#closed = true;
    for (const entry of [...this.#entries.values()]) {
      for (const set of [...entry.bySeq.values()]) for (const w of [...set]) w.settle(failure(this.#deps.closedError()));
    }
    this.#pending.clear();
  }

  #add(id: string, seq: number, w: Waiter): void {
    // Subscribe, then read: the retain is taken before the first read is sent.
    if (this.#entries.size === 0) this.#hold();
    let entry = this.#entries.get(id);
    if (!entry) this.#entries.set(id, (entry = { bySeq: new Map(), state: null }));
    let set = entry.bySeq.get(seq);
    if (!set) entry.bySeq.set(seq, (set = new Set()));
    set.add(w);
  }

  /** Drop one waiter; `false` when it was already gone. The last one to leave releases everything. */
  #remove(id: string, seq: number, w: Waiter): boolean {
    const entry = this.#entries.get(id);
    const set = entry?.bySeq.get(seq);
    if (!entry || !set?.delete(w)) return false;
    if (set.size === 0) entry.bySeq.delete(seq);
    if (entry.bySeq.size === 0) {
      this.#entries.delete(id);
      this.#pending.delete(id);
    }
    if (this.#entries.size === 0) this.#letGo();
    return true;
  }

  #hold(): void {
    const { hub } = this.#deps;
    if (hub) {
      hub.retain();
      this.#unsubscribe = hub.onEvent((e) => this.#onEvent(e));
    }
    this.#armPoll();
  }

  #letGo(): void {
    this.#poll?.cancel();
    this.#poll = undefined;
    this.#pending.clear();
    // Nobody waits through the outage any more: the next waiter that meets one reports it.
    this.#failing = false;
    if (this.#unsubscribe) {
      this.#unsubscribe();
      this.#unsubscribe = undefined;
      this.#deps.hub?.release();
    }
  }

  #onEvent(e: ClusterEvent): void {
    if (e.event === 'resync') this.#want(this.#entries.keys());
    else if (e.jobId !== undefined && e.state !== undefined && isTerminal(e.state)) this.#want([e.jobId]);
  }

  #armPoll(): void {
    const { pollMs, hub, random } = this.#deps;
    const status = hub?.status();
    const base = pollMs ?? (status?.mode === 'notify' && status.connected ? 10_000 : 1_000);
    // Ref'd: a pending finished() is work its caller awaits, so it keeps the process alive.
    this.#poll = platform.setTimer(() => {
      this.#want(this.#entries.keys());
      this.#armPoll();
    }, Math.min(MAX_TIMER_MS, base * (0.8 + 0.4 * random())), { ref: true });
  }

  /** Add the waited ones of `ids` to the next read, flushed on a later turn once no read is in flight. */
  #want(ids: Iterable<string>): void {
    if (this.#closed) return;
    for (const id of ids) if (this.#entries.has(id)) this.#pending.add(id);
    if (this.#pending.size === 0 || this.#flushScheduled || this.#reading) return;
    this.#flushScheduled = true;
    platform.defer(() => {
      this.#flushScheduled = false;
      void this.#read();
    });
  }

  async #read(): Promise<void> {
    const ids = [...this.#pending];
    this.#pending.clear();
    if (ids.length === 0 || this.#closed) return;
    this.#reading = true;
    const readNo = ++this.#sent;
    let recs: JobRecord[] | undefined;
    try {
      recs = await this.#deps.client.listByIds(this.#deps.scope, ids);
      this.#failing = false;
    } catch (e) {
      // The waiters stay; the next trigger reads again.
      if (!this.#failing) this.#deps.reportStore(e instanceof SureQError ? e : wrapStoreError('list', e), 'list');
      // A streak lasts only while someone waits (see #letGo).
      this.#failing = this.#entries.size > 0;
    } finally {
      this.#reading = false;
    }
    if (recs) this.#apply(ids, recs, readNo);
    this.#want([]);
  }

  #apply(ids: readonly string[], recs: readonly JobRecord[], readNo: number): void {
    const byId = new Map(recs.map((r) => [r.id, r]));
    for (const id of ids) {
      const entry = this.#entries.get(id);
      if (!entry) continue;
      const rec = byId.get(id);
      if (rec) entry.state = rec.state;
      for (const [seq, set] of [...entry.bySeq]) {
        const ready = [...set].filter((w) => w.after < readNo);
        if (ready.length === 0) continue;
        const o = this.#outcome(id, seq, rec);
        if (o) for (const w of ready) w.settle(o);
      }
    }
  }

  /** How the record settles a waiter of generation `seq`; `undefined` keeps it waiting. */
  #outcome(id: string, seq: number, rec: JobRecord | undefined): Outcome | undefined {
    // The store may have deleted the job with this object's own write: its local event settles it.
    if (!rec && this.#deps.settling(id)) return undefined;
    if (!rec || rec.seq !== seq) return failure(new JobNotFoundError({ jobId: id }));
    if (!isTerminal(rec.state)) return undefined;
    try {
      checkReadable(rec, this.#deps.format);
      if (rec.state === 'cancelled') return failure(new JobCancelledError({ jobId: id }));
      if (rec.state === 'failed') return failure(new JobFailedError({ jobId: id, error: storedError(rec) ?? NO_ERROR }));
      return { ok: true, value: rec.result === null ? undefined : this.#decode(id, rec.result) };
    } catch (e) {
      return failure(e);
    }
  }

  #decode(id: string, result: NonNullable<JobRecord['result']>): unknown {
    try {
      return this.#deps.deserialize(payloadText(result));
    } catch {
      // The native parse error can quote the stored text, so it is not kept as the cause.
      throw new DeserializationError(`the stored result of job "${id}" cannot be deserialized`, { details: { jobId: id, field: 'result' } });
    }
  }
}
