import { InvalidOptionError, ListenerError } from '../errors/catalog.js';
import type { ClusterHub } from '../events/cluster-hub.js';
import type { ClusterEvent } from '../events/cluster-types.js';
import type { ErrorEvent, Unsubscribe } from '../events/types.js';
import type { Logger } from '../logger/logger.js';
import { platform } from '../platform/index.js';
import type { StoreClient } from '../store/client.js';
import type { JobRecord, Scope } from '../store/contract.js';
import type { JobProgress } from './progress.js';
import { isTerminal } from './states.js';
import { CLUSTER_EVENTS_UNAVAILABLE } from '../errors/codes.js';

/** The events `job.on` delivers. */
export type JobEventName = 'active' | 'progress' | 'completed' | 'failed';

/** What a `job.on` handler receives: a hint that the event happened, with no job data beyond progress. */
export interface JobEvent {
  /** The job the event is about. */
  jobId: string;
  /** What happened. */
  event: JobEventName;
  /** Store time of the write. */
  at: number;
  /** The job's attempt number after the write; 0 when the event carries none. */
  attempt: number;
  /** The stored progress, for `progress` events that carry it. */
  progress?: JobProgress;
}

/** What the watchers need from their queue object. `hub` is `null` when the queue does not subscribe. */
export interface WatcherDeps {
  hub: ClusterHub | null;
  /** Reads the watched jobs, so handlers of a job that already ended are dropped. */
  client: StoreClient;
  scope: Scope;
  /** The queue's `error` event (handler failures). */
  reportError(e: ErrorEvent): void;
  queue: string;
  logger: Logger;
}

type Handler = (e: JobEvent) => unknown;

interface Registration {
  event: JobEventName;
  fn: Handler;
  once: boolean;
  /** How many checks were sent before it registered: only a later check drops it. */
  after: number;
  /** The attempt whose `active` it received, from an event or a check: each attempt is delivered once. */
  activeAttempt?: number;
}

const NAMES: readonly string[] = ['active', 'progress', 'completed', 'failed'];
const EXPECTED = `one of ${NAMES.join(', ')}`;
/** Ends the job's handlers; `cancelled` is not deliverable but still ends them. */
const ENDS: readonly string[] = ['completed', 'failed', 'cancelled'];

/**
 * The `job.on` handlers of one queue object. While any handler exists it holds one hub retain and one hub
 * subscription; when none does it holds nothing. A job's handlers are dropped once its terminal event is delivered,
 * or when a check finds its record ended or gone: on registration (coalesced per turn) and on every `resync`. Without
 * a hub nothing is delivered or checked; handlers stay until removed or closed.
 */
export class JobWatchers {
  readonly #deps: WatcherDeps;
  readonly #byId = new Map<string, Registration[]>();
  #count = 0;
  #unsubscribe: Unsubscribe | undefined;
  #unsubscribeConnect: Unsubscribe | undefined;
  #warned = false;
  #closed = false;
  /** Ids to check at the next flush. */
  readonly #pending = new Set<string>();
  #flushScheduled = false;
  #checking = false;
  /** Checks sent so far. */
  #sent = 0;

  constructor(deps: WatcherDeps) {
    this.#deps = deps;
  }

  /** Run `fn` on `event` of job `id`; returns a function that removes this registration. */
  on(id: string, event: JobEventName, fn: Handler, once: boolean): Unsubscribe {
    if (!NAMES.includes(event)) {
      throw new InvalidOptionError('job.on', [{ path: 'event', code: 'invalid_value', message: `expected ${EXPECTED}`, expected: EXPECTED }]);
    }
    if (typeof fn !== 'function') {
      throw new InvalidOptionError('job.on', [{ path: 'fn', code: 'invalid_type', message: 'expected a function' }]);
    }
    const reg: Registration = { event, fn, once, after: this.#sent };
    if (this.#closed) return () => {};
    const list = this.#byId.get(id) ?? [];
    list.push(reg);
    this.#byId.set(id, list);
    if (++this.#count === 1) this.#hold();
    this.#check([id]);
    return () => this.#remove(id, reg);
  }

  /** Remove one registration of `fn` for `event`. */
  off(id: string, event: string, fn: (e: JobEvent) => unknown): void {
    const reg = this.#byId.get(id)?.find((r) => r.event === event && r.fn === fn);
    if (reg) this.#remove(id, reg);
  }

  /** Drop every handler and release the hub. */
  close(): void {
    this.#closed = true;
    this.#byId.clear();
    this.#pending.clear();
    this.#count = 0;
    this.#letGo();
  }

  #remove(id: string, reg: Registration): void {
    const list = this.#byId.get(id);
    const i = list?.indexOf(reg) ?? -1;
    if (!list || i < 0) return;
    list.splice(i, 1);
    if (list.length === 0) this.#byId.delete(id);
    this.#dropped(1);
  }

  #dropped(n: number): void {
    this.#count -= n;
    if (this.#count === 0) this.#letGo();
  }

  #hold(): void {
    const { hub, logger, queue } = this.#deps;
    if (!hub) {
      if (!this.#warned) {
        this.#warned = true;
        logger.warn('the queue does not subscribe to events; job.on handlers receive nothing', { queue, code: CLUSTER_EVENTS_UNAVAILABLE });
      }
      return;
    }
    if (hub.status().mode === 'off' && !this.#warned) {
      this.#warned = true;
      logger.warn('the store has neither live events nor a change feed; job.on handlers receive nothing', { queue, code: CLUSTER_EVENTS_UNAVAILABLE });
    }
    hub.retain();
    this.#unsubscribe = hub.onEvent((e) => this.#onEvent(e));
    // A job claimed between the registration check and the subscription coming up sent its `active` to no one.
    this.#unsubscribeConnect = hub.onConnect(() => this.#check(this.#byId.keys()));
  }

  #letGo(): void {
    if (!this.#unsubscribe) return;
    this.#unsubscribe();
    this.#unsubscribe = undefined;
    this.#unsubscribeConnect?.();
    this.#unsubscribeConnect = undefined;
    this.#deps.hub?.release();
  }

  #onEvent(e: ClusterEvent): void {
    if (e.event === 'resync') {
      // A job may have ended in the gap: its terminal event will not come.
      this.#check(this.#byId.keys());
      return;
    }
    if (e.jobId === undefined) return;
    const list = this.#byId.get(e.jobId);
    if (!list) return;
    const attempt = e.attempt ?? 0;
    const hits = list.filter((r) => r.event === e.event && !(e.event === 'active' && r.activeAttempt === attempt));
    if (e.event === 'active') for (const r of hits) r.activeAttempt = attempt;
    if (ENDS.includes(e.event)) {
      this.#byId.delete(e.jobId);
      this.#dropped(list.length);
    } else {
      for (const r of hits) if (r.once) this.#remove(e.jobId, r);
    }
    const event: JobEvent = {
      jobId: e.jobId, event: e.event as JobEventName, at: e.at, attempt, ...(e.progress !== undefined && { progress: e.progress }),
    };
    for (const r of hits) this.#run(r, event);
  }

  /** Add the watched ones of `ids` to the next check, flushed on a later turn once no check is in flight. */
  #check(ids: Iterable<string>): void {
    if (this.#closed || !this.#deps.hub) return;
    for (const id of ids) if (this.#byId.has(id)) this.#pending.add(id);
    if (this.#pending.size === 0 || this.#flushScheduled || this.#checking) return;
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
    this.#checking = true;
    const checkNo = ++this.#sent;
    try {
      const recs = await this.#deps.client.listByIds(this.#deps.scope, ids);
      const byId = new Map(recs.map((r) => [r.id, r]));
      for (const id of ids) {
        const rec = byId.get(id);
        if (!rec || isTerminal(rec.state)) this.#dropEnded(id, checkNo, rec);
        else if (rec.state === 'active') this.#deliverActive(id, checkNo, rec);
      }
    } catch {
      // Nothing changes: the handlers stay and the next registration or resync checks again. The client reports
      // the outage itself (`storeDisconnected`).
    } finally {
      this.#checking = false;
    }
    this.#check([]);
  }

  /**
   * The job ended (or is gone): drop the handlers of `id` registered before check `checkNo` was sent. A completed or
   * failed record delivers its terminal event to them, once, since the hub's may not have arrived yet; a hub event
   * that came first already removed them, and one that comes later finds them gone. Cancelled or gone: nothing.
   */
  #dropEnded(id: string, checkNo: number, rec: JobRecord | undefined): void {
    const list = this.#byId.get(id);
    if (!list) return;
    const ended = list.filter((r) => r.after < checkNo);
    if (ended.length === 0) return;
    const keep = list.filter((r) => r.after >= checkNo);
    if (keep.length === 0) this.#byId.delete(id);
    else this.#byId.set(id, keep);
    this.#dropped(ended.length);
    if (rec?.state !== 'completed' && rec?.state !== 'failed') return;
    const event: JobEvent = { jobId: id, event: rec.state, at: rec.finishedAt ?? rec.startedAt ?? rec.createdAt, attempt: rec.attempt };
    for (const r of ended) if (r.event === rec.state) this.#run(r, event);
  }

  /** The record is running: its `active` handlers registered before check `checkNo` get it, unless they already did. */
  #deliverActive(id: string, checkNo: number, rec: JobRecord): void {
    const hits = (this.#byId.get(id) ?? []).filter((r) => r.event === 'active' && r.after < checkNo && r.activeAttempt !== rec.attempt);
    const event: JobEvent = { jobId: id, event: 'active', at: rec.startedAt ?? rec.createdAt, attempt: rec.attempt };
    for (const r of hits) {
      r.activeAttempt = rec.attempt;
      if (r.once) this.#remove(id, r);
      this.#run(r, event);
    }
  }

  #run(reg: Registration, event: JobEvent): void {
    try {
      const r: unknown = reg.fn(event);
      if (r !== null && typeof r === 'object' && typeof (r as { then?: unknown }).then === 'function') {
        (r as Promise<unknown>).then(undefined, (err: unknown) => this.#failed(event, err));
      }
    } catch (err) {
      this.#failed(event, err);
    }
  }

  #failed(e: JobEvent, cause: unknown): void {
    const event = `job.${e.event}`;
    this.#deps.reportError({ error: new ListenerError({ event, cause }), source: 'listener', context: { queue: this.#deps.queue, event, jobId: e.jobId } });
  }
}
