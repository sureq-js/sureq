import type { SureQError } from '../errors/base.js';
import { ListenerError } from '../errors/catalog.js';
import type { Logger } from '../logger/logger.js';
import type { ClusterHub } from './cluster-hub.js';
import type { ClusterEvent, ClusterEventName, ClusterStatus } from './cluster-types.js';
import type { ErrorEvent, Unsubscribe } from './types.js';
import { CLUSTER_EVENTS_UNAVAILABLE } from '../errors/codes.js';
import { platform } from '../platform/index.js';

/** A cluster listener: gets every event of its name, or every event for `'*'`. */
export type ClusterListener = (e: ClusterEvent) => unknown;

/**
 * `queue.cluster`: events from every pod on this queue, this pod's own included (once). Events are hints that carry
 * no job data; read the job for certainty. `resync` reaches only `'*'` and `'resync'` listeners.
 */
export interface QueueCluster {
  /** Listen for one event name, or `'*'` for all; returns a function that stops listening. */
  on(event: ClusterEventName | '*', fn: ClusterListener): Unsubscribe;
  /** Listen for the next matching event only. */
  once(event: ClusterEventName | '*', fn: ClusterListener): Unsubscribe;
  /** Remove one registration of `fn`. */
  off(event: ClusterEventName | '*', fn: ClusterListener): void;
  /** How events arrive now. */
  status(): ClusterStatus;
}

interface Registration {
  fn: ClusterListener;
  once: boolean;
}

/** What one queue object's `cluster` needs from its queue. */
export interface ClusterDeps {
  hub: ClusterHub;
  subscribe: boolean | 'auto';
  queue: string;
  logger: Logger;
  /** The queue's `error` event (listener failures). */
  reportError(e: ErrorEvent): void;
  /** How often a store that cannot push events is polled. */
  pollIntervalMs: number;
  /** The queue's store-error reporter (subscription and polling failures). */
  reportStore(e: SureQError, operation: string): void;
}

/** One queue object's cluster listeners over the shared hub. */
export class ClusterListeners {
  readonly api: QueueCluster;
  readonly #deps: ClusterDeps;
  readonly #listeners = new Map<string, Registration[]>();
  #count = 0;
  /** This object holds one retain on the hub for its listeners. */
  #retained = false;
  /** `subscribe: true`: one retain from creation to close. */
  #pinned = false;
  #warned = false;
  #closed = false;
  readonly #detach: Unsubscribe[] = [];

  constructor(deps: ClusterDeps) {
    this.#deps = deps;
    if (deps.subscribe !== false) {
      deps.hub.configure(deps.pollIntervalMs);
      this.#detach.push(deps.hub.onEvent((e) => this.#dispatch(e)), deps.hub.onError((e, operation) => deps.reportStore(e, operation)));
    }
    if (deps.subscribe === true) {
      this.#pinned = true;
      deps.hub.retain();
    }
    this.api = Object.freeze({
      on: (event, fn) => this.#add(event, fn, false),
      once: (event, fn) => this.#add(event, fn, true),
      off: (event, fn) => {
        const list = this.#listeners.get(event);
        const i = list?.findIndex((r) => r.fn === fn) ?? -1;
        if (i >= 0) this.#remove(list!, list![i]!);
      },
      status: () => (this.#deps.subscribe === false ? { mode: 'off', connected: false } : this.#deps.hub.status()),
    } satisfies QueueCluster);
  }

  /** The store can deliver no cluster events and something listens. */
  get unavailable(): boolean {
    return this.#count > 0 && this.#deps.subscribe !== false && this.#deps.hub.status().mode === 'off';
  }

  /**
   * Resolve once this object's listeners hear events: the subscription is up, or polling has started (or the store can
   * report nothing), true; at once when this object holds no subscription. False once `giveUpAt` (pod-monotonic ms) passes.
   */
  async listening(giveUpAt: number): Promise<boolean> {
    // shortcut: reads the hub's status every 10 ms, since a hook in the hub would grow the producer bundle; fine while only ready() waits
    for (;;) {
      const { mode, connected } = this.#deps.hub.status();
      if (!(this.#retained || this.#pinned) || mode !== 'notify' || connected) return true;
      if (platform.monotonicMs() >= giveUpAt) return false;
      await new Promise<void>((r) => platform.setTimer(r, 10, { ref: true }));
    }
  }

  /**
   * Release the hub, wait (within `bound`) for what its subscription still delivers, then detach. Called once the
   * workers are done.
   */
  async close(bound: (settled: Promise<void>) => Promise<void>): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#retained) this.#deps.hub.release();
    if (this.#pinned) this.#deps.hub.release();
    this.#retained = this.#pinned = false;
    try {
      // Bounded: a release that never answers must not keep this object's listeners attached.
      await bound(this.#deps.hub.settle());
    } finally {
      for (const off of this.#detach.splice(0)) off();
    }
  }

  #add(event: ClusterEventName | '*', fn: ClusterListener, once: boolean): Unsubscribe {
    const reg: Registration = { fn, once };
    const list = this.#listeners.get(event) ?? [];
    list.push(reg);
    this.#listeners.set(event, list);
    if (++this.#count === 1) this.#firstListener();
    return () => this.#remove(list, reg);
  }

  #remove(list: Registration[], reg: Registration): void {
    const i = list.indexOf(reg);
    if (i < 0) return;
    list.splice(i, 1);
    if (--this.#count === 0 && this.#retained) {
      this.#retained = false;
      this.#deps.hub.release();
    }
  }

  #firstListener(): void {
    const { hub, subscribe, logger, queue } = this.#deps;
    if (subscribe !== false && hub.status().mode === 'off' && !this.#warned) {
      this.#warned = true;
      logger.warn('the store has neither live events nor a change feed; queue.cluster listeners receive nothing', {
        queue, code: CLUSTER_EVENTS_UNAVAILABLE,
      });
    }
    if (subscribe === 'auto' && !this.#closed) {
      this.#retained = true;
      hub.retain();
    }
  }

  /** Run the listeners of `e.event`, then the `'*'` ones; a failure becomes an `error` event and the rest still run. */
  #dispatch(e: ClusterEvent): void {
    for (const name of [e.event, '*']) {
      const list = this.#listeners.get(name);
      if (!list?.length) continue;
      for (const reg of [...list]) {
        if (reg.once) this.#remove(list, reg);
        try {
          const r: unknown = reg.fn(e);
          if (r !== null && typeof r === 'object' && typeof (r as { then?: unknown }).then === 'function') {
            (r as Promise<unknown>).then(undefined, (err: unknown) => this.#failed(e, err));
          }
        } catch (err) {
          this.#failed(e, err);
        }
      }
    }
  }

  #failed(e: ClusterEvent, cause: unknown): void {
    const event = `cluster.${e.event}`;
    this.#deps.reportError({ error: new ListenerError({ event, cause }), source: 'listener', context: { queue: this.#deps.queue, event } });
  }
}
