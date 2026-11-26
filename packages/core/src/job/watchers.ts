import { InvalidOptionError, ListenerError } from '../errors/catalog.js';
import type { ClusterHub } from '../events/cluster-hub.js';
import type { ClusterEvent } from '../events/cluster-types.js';
import type { ErrorEvent, Unsubscribe } from '../events/types.js';
import type { Logger } from '../logger/logger.js';
import type { JobProgress } from './progress.js';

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
}

const NAMES: readonly string[] = ['active', 'progress', 'completed', 'failed'];
const EXPECTED = `one of ${NAMES.join(', ')}`;
/** Ends the job's handlers; `cancelled` is not deliverable but still ends them. */
const ENDS: readonly string[] = ['completed', 'failed', 'cancelled'];

/**
 * The `job.on` handlers of one queue object. While any handler exists it holds one hub retain and one hub
 * subscription; when none does it holds nothing. A job's handlers are dropped once its last event was delivered.
 */
export class JobWatchers {
  readonly #deps: WatcherDeps;
  readonly #byId = new Map<string, Registration[]>();
  #count = 0;
  #unsubscribe: Unsubscribe | undefined;
  #warned = false;
  #closed = false;

  constructor(deps: WatcherDeps) {
    this.#deps = deps;
  }

  /** Run `fn` on `event` of job `id`; returns a function that removes this registration. */
  on(id: string, event: JobEventName, fn: Handler, once: boolean): Unsubscribe {
    if (!NAMES.includes(event)) {
      throw new InvalidOptionError('job.on', [{ path: 'event', code: 'invalid_value', message: `expected ${EXPECTED}`, expected: EXPECTED }]);
    }
    const reg: Registration = { event, fn, once };
    if (this.#closed) return () => {};
    const list = this.#byId.get(id) ?? [];
    list.push(reg);
    this.#byId.set(id, list);
    if (++this.#count === 1) this.#hold();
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
        logger.warn('the queue does not subscribe to events; job.on handlers receive nothing', { queue, code: 'CLUSTER_EVENTS_UNAVAILABLE' });
      }
      return;
    }
    if (hub.status().mode === 'off' && !this.#warned) {
      this.#warned = true;
      logger.warn('the store has neither live events nor a change feed; job.on handlers receive nothing', { queue, code: 'CLUSTER_EVENTS_UNAVAILABLE' });
    }
    hub.retain();
    this.#unsubscribe = hub.onEvent((e) => this.#onEvent(e));
  }

  #letGo(): void {
    if (!this.#unsubscribe) return;
    this.#unsubscribe();
    this.#unsubscribe = undefined;
    this.#deps.hub?.release();
  }

  #onEvent(e: ClusterEvent): void {
    if (e.event === 'resync' || e.jobId === undefined) return;
    const list = this.#byId.get(e.jobId);
    if (!list) return;
    const hits = list.filter((r) => r.event === e.event);
    if (ENDS.includes(e.event)) {
      this.#byId.delete(e.jobId);
      this.#dropped(list.length);
    } else {
      for (const r of hits) if (r.once) this.#remove(e.jobId, r);
    }
    const event: JobEvent = {
      jobId: e.jobId, event: e.event as JobEventName, at: e.at, attempt: e.attempt ?? 0, ...(e.progress !== undefined && { progress: e.progress }),
    };
    for (const r of hits) this.#run(r, event);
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
