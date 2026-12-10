import type { SureQError } from '../errors/base.js';
import { InvalidOptionError, StoreContractVersionError, StoreError, StoreFormatError, StoreUnavailableError } from '../errors/catalog.js';
import { wrapStoreError } from '../errors/store.js';
import type { Unsubscribe } from '../events/types.js';
import { FORMAT_SUPPORT, SUREQ_VERSION, metaError, type FormatSupport } from '../format/support.js';
import { readCapabilities, type ReadCapabilities, type StoreCapabilities } from './capabilities.js';
import type { SqlExecutor } from './sql-executor.js';
import { SUPPORTED_CONTRACT_VERSIONS, type AddOutcome, type ChangedSinceRequest, type ChangedSinceResult, type JobRecord, MAX_LIST_IDS, type NewJob, type Scope, type Store, type StoreEventHandlers } from './contract.js';
import { uuidv7 } from '../util/uuidv7.js';
import { MAX_TIMER_MS, platform, type Timer } from '../platform/index.js';
import { STORE_UNAVAILABLE } from '../errors/codes.js';

/** The store operations a client forwards with error wrapping. */
export type CallOp = Exclude<keyof Store, 'open' | 'close' | 'subscribe' | 'subscribeEvents' | 'changedSince' | 'contractVersion' | 'capabilities'>;
type Fn = (...args: unknown[]) => Promise<unknown>;
/** Operations that run before, or as part of, the namespace format check. */
const UNGATED: ReadonlySet<CallOp> = new Set<CallOp>(['now', 'ensureNamespaceMeta', 'getNamespaceMeta']);

/** Whether the store is reachable: `'connected'`, `'reconnecting'` during an outage, or `'closed'`. */
export type ConnectionState = 'connected' | 'reconnecting' | 'closed';
export type ConnectionEvent = { type: 'disconnected'; error: Error } | { type: 'reconnected'; downForMs: number; attempts: number };
/** The probe schedule: `min(maxDelayMs, initialDelayMs * factor^n)`, then ± `jitter`. */
export type ReconnectPolicy = { initialDelayMs: number; maxDelayMs: number; factor: number; jitter: number; random: () => number };
export const RECONNECT_DEFAULTS: ReconnectPolicy = Object.freeze({ initialDelayMs: 100, maxDelayMs: 30_000, factor: 2, jitter: 0.2, random: Math.random });

/** A healthy store answers `now()` well within a second; longer waits grow with the backoff. */
const PROBE_TIMEOUT_MIN_MS = 1000;
/** The most `get` calls `listByIds` keeps in flight on a store without `listIds`. */
const GET_CONCURRENCY = 16;
/** The default for `storeCallTimeout`. */
const CALL_TIMEOUT_MS = 30_000;

/** The same store error with `outcomeUnknown: false`, keeping its class family, cause, retryable, operation, job ids and other details. */
function knownOutcome(err: SureQError): SureQError {
  if (!(err instanceof StoreError) || !err.outcomeUnknown) return err;
  const { outcomeUnknown: _drop, operation: _op, retryable: _r, jobId: _j, jobIds: _js, ...details } = (err.details ?? {}) as Record<string, unknown>;
  const opts = {
    operation: err.operation, retryable: err.retryable, outcomeUnknown: false, cause: err.cause, details,
    ...(err.jobId !== undefined && { jobId: err.jobId }), ...(err.jobIds !== undefined && { jobIds: err.jobIds }),
  };
  const fixed = err instanceof StoreUnavailableError ? new StoreUnavailableError(err.message, opts) : new StoreError(err.message, opts);
  if (err.stack !== undefined) fixed.stack = err.stack;
  return fixed;
}

/** A connection error: the store could not be reached (any foreign error is wrapped as one). */
export function isUnavailable(e: unknown): e is StoreUnavailableError {
  return typeof e === 'object' && e !== null && (e as { code?: unknown }).code === STORE_UNAVAILABLE;
}

/** The job id a request names, so a wrapped error can carry it. */
function jobIdOf(args: unknown[]): string | undefined {
  const req = args[1];
  if (typeof req === 'string') return req;
  const id = typeof req === 'object' && req !== null ? (req as { id?: unknown }).id : undefined;
  return typeof id === 'string' ? id : undefined;
}

/** Core's one handle on a store object: opens it once, checks its contract version, wraps its errors. */
export class StoreClient {
  readonly store: Store;
  #opening: Promise<void> | undefined;
  #attached = 0;
  #generation = 0;
  #owned = false;
  #opened = false;
  #state: ConnectionState = 'connected';
  #policy: ReconnectPolicy | undefined;
  #callTimeoutMs: number | undefined;
  #publish: boolean | undefined;
  /** The publish value the last successful `store.open` was given. */
  #openedPublish: boolean | undefined;
  /** This pod's id for the store, made once per client. */
  readonly podId: string = uuidv7();
  readonly #listeners = new Set<(e: ConnectionEvent) => void>();
  readonly #waiters = new Set<(connected: boolean) => void>();
  /** The next probe, while one is scheduled. */
  #probe: Timer | undefined;
  /** The timeout of the probe in flight, if any. */
  #probeLimit: Timer | undefined;
  /** Raised when an outage ends outside the prober: a probe started before then is stale and changes nothing. */
  #probeGen = 0;
  #downSince = 0;
  #attempts = 0;
  /** The not-durable warning was logged for this store object. */
  volatileWarned = false;
  /** @internal The formats this client's pod writes and reads; tests set it to simulate another release. */
  __formatSupport: FormatSupport & { sureqVersion: string } = { ...FORMAT_SUPPORT, sureqVersion: SUREQ_VERSION };
  /** The format check per namespace: kept once it passed or refused, dropped after any other failure. */
  readonly #formatChecks = new Map<string, Promise<number>>();
  /** The namespace's stored format as last read. */
  readonly #formats = new Map<string, number>();
  /** The namespaces whose format check passed (kept for good, like the check). */
  readonly #formatsPassed = new Set<string>();

  constructor(store: Store) {
    this.store = store;
  }

  /**
   * What core reads of the store's capabilities: a frozen copy made once, with a later flag the store left out set to
   * `false`, and `changeFeed` set to `false` when the store has no `changedSince` method.
   */
  get capabilities(): ReadCapabilities {
    const raw = this.store.capabilities;
    if (this.#caps?.raw !== raw) {
      let read = readCapabilities(raw);
      if (read.changeFeed && typeof this.store.changedSince !== 'function') read = Object.freeze({ ...read, changeFeed: false });
      this.#caps = { raw, read };
    }
    return this.#caps.read;
  }
  #caps: { raw: StoreCapabilities; read: ReadCapabilities } | undefined;

  /** One state per store object, shared by every queue on it; `'closed'` once its last user left. */
  get state(): ConnectionState {
    return this.#state;
  }

  /** `store.open()` has succeeded (and the store was not closed since). */
  get opened(): boolean {
    return this.#opened;
  }

  /** Goes up each time the last user leaves: the queues attached since share settings their first caller set. */
  get generation(): number {
    return this.#generation;
  }

  /** Set the probe schedule and the call deadline; the first caller wins, so later queues on the same store do not change them, until the last one closes. */
  configure(policy: ReconnectPolicy, callTimeoutMs?: number): void {
    this.#policy ??= policy;
    this.#callTimeoutMs ??= callTimeoutMs;
  }

  /** The probe schedule `configure` set, or the defaults; the cluster event subscription retries on it too. */
  get reconnectPolicy(): ReconnectPolicy {
    return this.#policy ?? RECONNECT_DEFAULTS;
  }

  /** Set whether this store object publishes events; the first caller sets it, a later one with another value throws. */
  configureEvents(publish: boolean, scope: string): void {
    if (this.#publish !== undefined && this.#publish !== publish) {
      throw new InvalidOptionError(scope, [{
        path: 'events.publish',
        code: 'conflict',
        message: `this store object already publishes with events.publish ${this.#publish}; got ${publish}`,
      }]);
    }
    const fresh = this.#publish === undefined;
    this.#publish = publish;
    // A store opened by an earlier generation of queues is told the new setting: a later `open` call's options apply.
    if (fresh && this.#opened && this.#openedPublish !== publish) {
      const prior = this.#opening;
      // Holds the promise, so its own failure handler can tell whether it is still the open under way.
      const self: { reopening?: Promise<void> } = {};
      const reopening = (async () => {
        try {
          await prior;
          await this.store.open({ publish, podId: this.podId });
          this.#openedPublish = publish;
        } catch (e) {
          // Forgotten, so the next `open` calls `store.open` again with the new setting.
          if (this.#opening === self.reopening) this.#opening = undefined;
          throw this.#failed(wrapStoreError('open', e));
        }
      })();
      self.reopening = this.#opening = reopening;
      // Nobody may be waiting for it: its failure reaches the next `open` instead, never as an unhandled rejection.
      void reopening.catch(() => {});
    }
  }

  onConnection(fn: (e: ConnectionEvent) => void): Unsubscribe {
    this.#listeners.add(fn);
    return () => void this.#listeners.delete(fn);
  }

  /** `true` once connected; `false` when `signal` aborts or the client closes first. */
  waitConnected(signal?: AbortSignal): Promise<boolean> {
    if (this.#state !== 'reconnecting') return Promise.resolve(this.#state === 'connected');
    if (signal?.aborted) return Promise.resolve(false);
    return new Promise((resolve) => {
      const done = (connected: boolean) => {
        this.#waiters.delete(done);
        signal?.removeEventListener('abort', onAbort);
        resolve(connected);
      };
      const onAbort = () => done(false);
      this.#waiters.add(done);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }

  /** One more user (a queue); `owned` when that queue created the store and so closes it. */
  attach(owned = false): void {
    if (this.#state === 'closed') this.#state = 'connected';
    this.#attached++;
    this.#owned ||= owned;
  }

  /**
   * Open the store once. An unsupported contract version fails for good, before `store.open`;
   * any other failure is forgotten so the next call retries.
   */
  open(): Promise<void> {
    this.#opening ??= (async () => {
      const v = this.store.contractVersion;
      const [lo, hi] = SUPPORTED_CONTRACT_VERSIONS;
      if (!(v >= lo && v <= hi)) throw new StoreContractVersionError({ core: SUPPORTED_CONTRACT_VERSIONS, store: v });
      try {
        const publish = this.#publish ?? true;
        await this.store.open({ publish, podId: this.podId });
        this.#openedPublish = publish;
        this.#opened = true;
      } catch (e) {
        this.#opening = undefined;
        throw this.#failed(wrapStoreError('open', e));
      }
    })();
    return this.#opening;
  }

  /**
   * Check once per namespace that this pod reads its stored format, creating or raising the namespace record.
   * A refusal (StoreFormatError) is kept for good; any other failure is forgotten so the next call retries.
   */
  checkFormat(namespace: string): Promise<number> {
    let check = this.#formatChecks.get(namespace);
    if (!check) {
      check = (async () => {
        await this.open();
        const { sureqVersion, ...support } = this.__formatSupport;
        let f: number;
        try {
          ({ formatVersion: f } = await this.store.ensureNamespaceMeta({ namespace }, { ...support, sureqVersion }));
        } catch (e) {
          throw this.#failed(wrapStoreError('ensureNamespaceMeta', e));
        }
        this.#formats.set(namespace, f);
        const refused = metaError(f, support, sureqVersion);
        if (refused) throw refused;
        this.#formatsPassed.add(namespace);
        return f;
      })();
      this.#formatChecks.set(namespace, check);
      check.catch((e: unknown) => {
        if (!(e instanceof StoreFormatError) && this.#formatChecks.get(namespace) === check) this.#formatChecks.delete(namespace);
      });
    }
    return check;
  }

  /** The namespace's stored format as last read, or null before the first read. */
  formatOf(namespace: string): number | null {
    return this.#formats.get(namespace) ?? null;
  }

  /**
   * Call one store operation after opening (and, for a scoped one, the format check); a foreign error comes back as
   * StoreUnavailableError. The whole call has one deadline: past it the call fails like an unreachable store and a late
   * answer is dropped.
   */
  call<K extends CallOp>(op: K, ...args: Parameters<Store[K]>): ReturnType<Store[K]> {
    return this.#send(op, args) as ReturnType<Store[K]>;
  }

  /**
   * One page of the scope's change feed, as `call` sends a request: after the format check, under the call deadline,
   * a foreign error wrapped. Only for a store that declares `changeFeed`.
   */
  changedSince(scope: Scope, req: ChangedSinceRequest): Promise<ChangedSinceResult> {
    if (!this.store.changedSince || !this.capabilities.changeFeed) {
      return Promise.reject(wrapStoreError('changedSince', new TypeError('the store has no change feed')));
    }
    return this.#send('changedSince', [scope, req]) as Promise<ChangedSinceResult>;
  }

  /**
   * The current records of the ids that exist, in no promised order. Repeats are read once. One `list` call per
   * `MAX_LIST_IDS` ids when the store declares `listIds`, else one `get` per id, `GET_CONCURRENCY` at a time; both go
   * through the client's send path, so outage handling and the call deadline apply.
   */
  async listByIds(scope: Scope, ids: readonly string[]): Promise<JobRecord[]> {
    const unique = [...new Set(ids)];
    const out: JobRecord[] = [];
    if (this.capabilities.listIds) {
      for (let i = 0; i < unique.length; i += MAX_LIST_IDS) {
        out.push(...(await (this.#send('list', [scope, { ids: unique.slice(i, i + MAX_LIST_IDS) }]) as Promise<JobRecord[]>)));
      }
      return out;
    }
    let next = 0;
    const lane = async (): Promise<void> => {
      while (next < unique.length) {
        const rec = await (this.#send('get', [scope, unique[next++]!]) as Promise<JobRecord | null>);
        if (rec) out.push(rec);
      }
    };
    await Promise.all(Array.from({ length: Math.min(GET_CONCURRENCY, unique.length) }, lane));
    return out;
  }

  /**
   * `add` on the caller's own transaction. It waits for the open and the format check like `call`, but has no deadline
   * (the caller's transaction bounds it) and never starts an outage: a failure is about that transaction, not the
   * store. Every error has `outcomeUnknown: false`, as a failed call leaves the caller's transaction unable to commit the job.
   * A failure of `open()` or the format check itself is a store failure and is handled as for any call.
   */
  async addInTransaction(scope: Scope, jobs: NewJob[], opts: { atomic?: boolean; transaction: SqlExecutor }): Promise<AddOutcome[]> {
    try {
      await this.#ready(scope.namespace);
      return await this.store.add(scope, jobs, opts);
    } catch (e) {
      throw knownOutcome(wrapStoreError('add', e));
    }
  }

  /** `undefined` when the store is opened and the namespace format-checked; else a promise of both. */
  #ready(namespace: string | undefined): Promise<unknown> | undefined {
    if (this.#opened && (namespace === undefined || this.#formatsPassed.has(namespace))) return undefined;
    return this.open().then((): unknown => namespace !== undefined && this.checkFormat(namespace));
  }

  #send(op: string, args: unknown[]): Promise<unknown> {
    const ms = this.#callTimeoutMs ?? CALL_TIMEOUT_MS;
    const store = this.store as unknown as Record<string, Fn>;
    return new Promise<unknown>((resolve, reject) => {
      const namespace = UNGATED.has(op as CallOp) ? undefined : (args[0] as { namespace: string }).namespace;
      let expired = false;
      // Unref'd: a caller that must hold the process open has its own ref'd bound (health, ready, maxWait, the worker loop).
      const timer = platform.setTimer(() => {
        expired = true;
        reject(this.#failed(wrapStoreError(op, new RangeError(`no answer within ${ms} ms`), jobIdOf(args))));
      }, ms);
      let sent: Promise<unknown>;
      const wait = this.#ready(namespace);
      if (!wait) {
        // Opened and format-checked already: send at once, without waiting on the settled open and check.
        try {
          sent = Promise.resolve(store[op]!.apply(this.store, args));
        } catch (e) {
          sent = Promise.reject(e);
        }
      } else {
        // the caller already got the timeout: sending now would make a change nobody waits for
        sent = wait.then(() => (expired ? undefined : store[op]!.apply(this.store, args)));
      }
      // A late answer or failure, after the deadline, is dropped.
      sent.then(
        (v) => {
          timer.cancel();
          resolve(v);
        },
        (e: unknown) => {
          timer.cancel();
          if (!expired) reject(this.#failed(wrapStoreError(op, e, jobIdOf(args))));
        },
      );
    });
  }

  /** A connection error while connected starts an outage: tell the listeners once and start probing. */
  #failed(error: SureQError): SureQError {
    if (this.#state === 'connected' && this.#attached > 0 && isUnavailable(error)) {
      this.#state = 'reconnecting';
      this.#downSince = platform.monotonicMs();
      this.#attempts = 0;
      this.#emit({ type: 'disconnected', error });
      this.#scheduleProbe();
    }
    return error;
  }

  #scheduleProbe(): void {
    const { initialDelayMs, maxDelayMs, factor, jitter, random } = this.#policy ?? RECONNECT_DEFAULTS;
    const base = Math.min(maxDelayMs, initialDelayMs * factor ** this.#attempts);
    // Capped at the timer limit: a longer timer would fire after 1 ms and probe without pause.
    const delay = Math.min(MAX_TIMER_MS, base * (1 + jitter * (2 * random() - 1)));
    this.#probe = platform.setTimer(() => void this.#runProbe(delay), delay);
  }

  /**
   * `now()` once the store was opened, else `open()`; the first success ends the outage. A probe
   * that does not answer within the wait before it (at least PROBE_TIMEOUT_MIN_MS) counts as failed.
   */
  async #runProbe(delay: number): Promise<void> {
    this.#probe = undefined;
    this.#attempts++;
    const gen = this.#probeGen;
    let limit: Timer | undefined;
    let ok = true;
    try {
      await new Promise<unknown>((resolve, reject) => {
        // Kept in #probeLimit while the probe runs, so close clears it too.
        limit = this.#probeLimit = platform.setTimer(() => reject(new RangeError('probe timed out')), Math.max(PROBE_TIMEOUT_MIN_MS, delay));
        (this.#opened ? this.store.now() : this.open()).then(resolve, reject);
      });
    } catch {
      ok = false;
    }
    limit?.cancel();
    if (this.#probeLimit === limit) this.#probeLimit = undefined;
    // The outage it probed for already ended; a later outage has its own probe.
    if (gen !== this.#probeGen) return;
    if (ok) this.#endOutage();
    else if (this.#state === 'reconnecting') this.#scheduleProbe();
  }

  /**
   * @internal A call outside the prober (a `ready()` attempt) just got an answer from the store: end an outage now
   * instead of at the next backoff probe. A probe already in flight is stale from here: it changes nothing when it settles.
   */
  markReachable(): void {
    if (this.#state !== 'reconnecting') return;
    this.#probeGen++;
    this.#probe?.cancel();
    this.#probe = undefined;
    this.#endOutage();
  }

  #endOutage(): void {
    if (this.#state !== 'reconnecting') return;
    this.#state = 'connected';
    this.#emit({ type: 'reconnected', downForMs: platform.monotonicMs() - this.#downSince, attempts: this.#attempts });
    this.#settleWaiters(true);
  }

  #emit(e: ConnectionEvent): void {
    for (const fn of [...this.#listeners]) {
      try {
        fn(e);
      } catch {
        // Queues relay through their own emitters, which never throw; nothing else listens.
      }
    }
  }

  #settleWaiters(connected: boolean): void {
    for (const done of [...this.#waiters]) done(connected);
  }

  /** Subscribe to wake-ups after the format check; `undefined` when the store has no `subscribe`. */
  async subscribe(scope: Scope, onWake: () => void): Promise<(() => Promise<void>) | undefined> {
    if (!this.store.subscribe) return undefined;
    await this.open();
    await this.checkFormat(scope.namespace);
    try {
      return await this.store.subscribe(scope, onWake);
    } catch (e) {
      throw wrapStoreError('subscribe', e);
    }
  }

  /**
   * Subscribe to event records after the format check; `undefined` when the store does not declare `events` or lacks
   * `subscribeEvents`. The call and the returned unsubscribe each have the call deadline: past it they fail like an
   * unreachable store (starting an outage, as `call` does), and a subscription that lands later is released at once.
   */
  async subscribeEvents(scope: Scope, handlers: StoreEventHandlers): Promise<(() => Promise<void>) | undefined> {
    const subscribeEvents = this.store.subscribeEvents;
    if (!subscribeEvents || !this.capabilities.events) return undefined;
    const off = await this.#withDeadline(
      async () => {
        await this.open();
        await this.checkFormat(scope.namespace);
        return subscribeEvents.call(this.store, scope, handlers);
      },
      (late) => void late().catch(() => {}),
    );
    return () => this.#withDeadline(off);
  }

  /**
   * Run one event-channel operation under the call deadline. Its own failures are wrapped but start no outage (the
   * channel may fail on its own); no answer in time is treated like a call that timed out. `late` gets an answer that
   * arrives after the deadline.
   */
  #withDeadline<T>(run: () => Promise<T>, late?: (v: T) => void): Promise<T> {
    const ms = this.#callTimeoutMs ?? CALL_TIMEOUT_MS;
    return new Promise<T>((resolve, reject) => {
      let expired = false;
      const timer = platform.setTimer(() => {
        expired = true;
        reject(this.#failed(wrapStoreError('subscribeEvents', new RangeError(`no answer within ${ms} ms`))));
      }, ms);
      let sent: Promise<T>;
      try {
        sent = run();
      } catch (e) {
        sent = Promise.reject(e);
      }
      sent.then(
        (v) => {
          timer.cancel();
          if (!expired) resolve(v);
          else late?.(v);
        },
        (e: unknown) => {
          timer.cancel();
          if (!expired) reject(wrapStoreError('subscribeEvents', e));
        },
      );
    });
  }

  /** One user is done; the last one closes the store, and only if a user owned it. */
  async close(): Promise<void> {
    if (this.#attached === 0) return;
    if (--this.#attached > 0) return;
    // The next queue to attach sets the schedule afresh.
    this.#generation++;
    this.#policy = undefined;
    this.#callTimeoutMs = undefined;
    this.#publish = undefined;
    this.#probe?.cancel();
    this.#probe = undefined;
    this.#probeLimit?.cancel();
    this.#probeLimit = undefined;
    this.#probeGen++;
    this.#state = 'closed';
    this.#settleWaiters(false);
    if (!this.#owned) return;
    this.#owned = false;
    this.#opening = undefined;
    this.#opened = false;
    try {
      await this.store.close();
    } catch (e) {
      throw wrapStoreError('close', e);
    }
  }
}

const clients = new WeakMap<Store, StoreClient>();

/** The one client for a store object. */
export function clientFor(store: Store): StoreClient {
  let c = clients.get(store);
  if (!c) clients.set(store, (c = new StoreClient(store)));
  return c;
}
