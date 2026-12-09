import type { SureQError } from '../errors/base.js';
import { wrapStoreError } from '../errors/store.js';
import { MAX_TIMER_MS, platform, type Timer } from '../platform/index.js';
import type { StoreClient } from '../store/client.js';
import type { Scope, StoreEvent } from '../store/contract.js';
import { clusterEventsOf } from './cluster-map.js';
import { ClusterPoller } from './cluster-poller.js';
import type { ClusterEvent, ClusterStatus } from './cluster-types.js';
import type { Unsubscribe } from './types.js';

/** An event id seen this recently (pod-monotonic ms) is a repeat and is dropped. */
export const DEDUPE_WINDOW_MS = 60_000;
/** Most event ids remembered for dedupe; past it the oldest is forgotten, even inside the window. */
export const DEDUPE_CAP = 100_000;
/** Most events waiting for delivery; past it the oldest are dropped and one `resync` is delivered. */
export const BACKLOG_CAP = 10_000;
/** The default of `events.pollIntervalMs`. */
const POLL_INTERVAL_MS = 2000;
/** Most events delivered in one macrotask turn, so a burst never holds the event loop. */
const BATCH = 1000;

/** One subscription attempt chain; `stopped` once dropped, even while a subscribe is in flight. */
interface Subscription {
  stopped: boolean;
  /** Records and statuses still count until the unsubscribe has finished. */
  live: boolean;
  /** Failed attempts in a row: the backoff exponent. */
  failures: number;
  reported: boolean;
  /** It came up after failed attempts: its first connected status raises a `resync`. */
  owesResync: boolean;
  unsubscribe?: (() => Promise<void>) | undefined;
  retry?: Timer | undefined;
}

/**
 * The cluster event feed of one store client and scope, shared by every queue object of this pod on that scope.
 * It holds the store subscription while anything retains it, drops repeated event ids, and delivers to its sinks
 * on a later tick, in batches, through a capped backlog. When the store cannot push events (no `events`, or the
 * subscription down for longer than the poll interval) it polls the store's change feed instead.
 */
export class ClusterHub {
  readonly #client: StoreClient;
  readonly #scope: Scope;
  #retains = 0;
  readonly #sinks = new Set<(e: ClusterEvent) => void>();
  readonly #reporters = new Set<(e: SureQError, operation: string) => void>();
  readonly #connects = new Set<() => void>();
  /** Event id → when it was first seen (pod-monotonic ms), oldest first; at most DEDUPE_CAP entries. */
  readonly #seen = new Map<string, number>();
  /** Undelivered events from `#head` on. */
  #backlog: ClusterEvent[] = [];
  #head = 0;
  /** Events were dropped from the backlog: the next delivery starts with a `resync`. */
  #overflowed = false;
  #flushScheduled = false;
  #sub: Subscription | undefined;
  /** The releases of dropped subscriptions still under way; each settles on its own. */
  readonly #drops = new Set<Promise<void>>();
  #connected = false;
  #pollIntervalMs: number | undefined;
  /** The client generation `#pollIntervalMs` was set in; a later generation sets it afresh. */
  #pollIntervalGen = -1;
  readonly #poller: ClusterPoller;
  /** Runs while the subscription is not connected; when it fires, polling starts. */
  #downTimer: Timer | undefined;
  #lastEventAt: number | undefined;
  #resyncs = 0;
  /** Store time minus pod-monotonic time, read when subscribing, for the `at` of a `resync`. */
  #storeOffset: number | undefined;

  constructor(client: StoreClient, scope: Scope) {
    this.#client = client;
    this.#scope = scope;
    this.#poller = new ClusterPoller({
      client, scope,
      intervalMs: () => this.#interval(),
      accept: (e) => this.accept(e),
      expired: () => this.#enqueue(this.#resync()),
      report: (e) => this.#report(e, 'changedSince'),
    });
  }

  /**
   * Set the poll interval; the first caller wins, so later queues on the same scope do not change it, until every queue
   * on the store has closed (as the store client does with its reconnect policy).
   */
  configure(pollIntervalMs: number): void {
    const generation = this.#client.generation;
    if (this.#pollIntervalGen !== generation) {
      this.#pollIntervalGen = generation;
      this.#pollIntervalMs = undefined;
    }
    this.#pollIntervalMs ??= pollIntervalMs;
  }

  /** The poll interval of the current client generation, else the default. */
  #interval(): number {
    return (this.#pollIntervalGen === this.#client.generation ? this.#pollIntervalMs : undefined) ?? POLL_INTERVAL_MS;
  }

  /** One more reason to listen (a cluster listener, a pending `finished()`); the first opens the subscription. */
  retain(): void {
    if (++this.#retains === 1) this.#sync();
  }

  /** One reason fewer; the last one closes the subscription. */
  release(): void {
    if (this.#retains === 0) return;
    if (--this.#retains > 0) return;
    // The hub lives as long as its store client: without a listener it must not keep up to DEDUPE_CAP ids.
    this.#seen.clear();
    this.#sync();
  }

  /** How many event ids dedupe remembers now. */
  get dedupeSize(): number {
    return this.#seen.size;
  }

  /** Receive every event this hub delivers. The sink must not throw. */
  onEvent(fn: (e: ClusterEvent) => void): Unsubscribe {
    this.#sinks.add(fn);
    return () => void this.#sinks.delete(fn);
  }

  /** Called each time the subscription comes up, so a reader can check what happened before it listened. Must not throw. */
  onConnect(fn: () => void): Unsubscribe {
    this.#connects.add(fn);
    return () => void this.#connects.delete(fn);
  }

  /** Receive the store failures of the subscription and of polling (one per failure streak), with the failed operation. */
  onError(fn: (e: SureQError, operation: string) => void): Unsubscribe {
    this.#reporters.add(fn);
    return () => void this.#reporters.delete(fn);
  }

  status(): ClusterStatus {
    const { events, changeFeed } = this.#client.capabilities;
    const last = this.#lastEventAt === undefined ? {} : { lastEventAt: this.#lastEventAt };
    if (!events && !changeFeed) return { mode: 'off', connected: false, ...last };
    // A store without live events only ever polls.
    if (this.#poller.running || !events) return { mode: 'polling', connected: this.#poller.connected, ...last };
    return { mode: 'notify', connected: this.#connected, ...last };
  }

  /**
   * Resolve once the subscriptions dropped so far are released (records arriving until then are taken in), then
   * deliver the whole backlog at once. A subscribe still in flight is not waited for: it releases itself when it lands.
   * A closing queue waits for this, bounded by its deadline, before it detaches.
   */
  async settle(): Promise<void> {
    // No timer when nothing was subscribed: a queue without cluster listeners closes as before.
    await Promise.all([...this.#drops]);
    while (this.#size() > 0 || this.#overflowed) this.#flush(Number.POSITIVE_INFINITY);
  }

  /**
   * Take one observed event: dropped when its id was seen in the last DEDUPE_WINDOW_MS (among the last DEDUPE_CAP
   * ids), else queued for delivery. The push path and the polling fallback call it.
   */
  accept(e: ClusterEvent): void {
    const now = platform.monotonicMs();
    for (const [id, at] of this.#seen) {
      if (now - at < DEDUPE_WINDOW_MS) break;
      this.#seen.delete(id);
    }
    if (this.#seen.has(e.eventId)) return;
    if (this.#seen.size >= DEDUPE_CAP) this.#seen.delete(this.#seen.keys().next().value!);
    this.#seen.set(e.eventId, now);
    if (this.#lastEventAt === undefined || e.at > this.#lastEventAt) this.#lastEventAt = e.at;
    this.#enqueue(e);
  }

  /** While retained: hold the subscription when the store pushes events, else poll its change feed. */
  #sync(): void {
    const { events, changeFeed } = this.#client.capabilities;
    const retained = this.#retains > 0;
    if (retained && !events && changeFeed) this.#poller.start();
    if (!retained) this.#stopFallback();
    const want = retained && events;
    if (want && !this.#sub) this.#subscribe();
    else if (!want && this.#sub) {
      const sub = this.#sub;
      this.#sub = undefined;
      sub.stopped = true;
      sub.retry?.cancel();
      this.#connected = false;
      this.#stopFallback();
      // A subscribe in flight releases itself when it lands; a failed one holds nothing.
      if (!sub.unsubscribe) {
        sub.live = false;
        return;
      }
      // One turn later, so records of writes just committed still come in.
      const drop = new Promise<void>((r) => platform.defer(r)).then(() => this.#drop(sub));
      this.#drops.add(drop);
      void drop.finally(() => this.#drops.delete(drop));
    }
  }

  #subscribe(): void {
    const sub: Subscription = { stopped: false, live: true, failures: 0, reported: false, owesResync: false };
    this.#sub = sub;
    // Not connected until the store says so: a subscribe that hangs counts as down too.
    this.#armFallback();
    const attempt = async (): Promise<void> => {
      sub.retry = undefined;
      // Handlers of an attempt that timed out stay deaf, even if the store answers late.
      const own = { live: true };
      try {
        const now = await this.#client.call('now');
        this.#storeOffset = now - platform.monotonicMs();
        if (sub.stopped) return;
        // Before the call: a store may report its start status before its answer reaches here.
        sub.owesResync = sub.failures > 0;
        sub.unsubscribe = await this.#client.subscribeEvents(this.#scope, {
          onEvent: (r) => {
            if (own.live && sub.live) this.#receive(r);
          },
          onStatus: (s) => {
            if (own.live && sub.live && !sub.stopped) this.#onStatus(sub, s);
          },
        });
        sub.failures = 0;
        sub.reported = false;
        // Dropped while subscribing: release it now.
        if (sub.stopped) await this.#drop(sub);
      } catch (e) {
        own.live = false;
        sub.owesResync = false;
        if (sub.stopped) return;
        if (!sub.reported) this.#report(wrapStoreError('subscribeEvents', e), 'subscribeEvents');
        sub.reported = true;
        this.#onDisconnected();
        sub.retry = platform.setTimer(() => void attempt(), this.#retryDelay(sub.failures++));
      }
    };
    void attempt();
  }

  /** The client's reconnect schedule: `min(maxDelayMs, initialDelayMs * factor^n)`, then ± `jitter`. */
  #retryDelay(n: number): number {
    const { initialDelayMs, maxDelayMs, factor, jitter, random } = this.#client.reconnectPolicy;
    const base = Math.min(maxDelayMs, initialDelayMs * factor ** n);
    return Math.min(MAX_TIMER_MS, base * (1 + jitter * (2 * random() - 1)));
  }

  async #drop(sub: Subscription): Promise<void> {
    const unsubscribe = sub.unsubscribe;
    sub.unsubscribe = undefined;
    try {
      await unsubscribe?.();
    } catch (e) {
      this.#report(wrapStoreError('subscribeEvents', e), 'subscribeEvents');
    } finally {
      sub.live = false;
    }
  }

  #onStatus(sub: Subscription, s: { connected: boolean; gap: boolean }): void {
    if (!s.connected) {
      this.#onDisconnected();
      return;
    }
    this.#onConnected();
    // Listeners waited through the failed attempts, so they may have missed events, though the store reports no gap.
    const gap = s.gap || sub.owesResync;
    sub.owesResync = false;
    if (gap) this.#enqueue(this.#resync());
  }

  /** The subscription is up: the polling fallback stops. */
  #onConnected(): void {
    const was = this.#connected;
    this.#connected = true;
    this.#stopFallback();
    if (!was) for (const fn of [...this.#connects]) fn();
  }

  /** The subscription failed or dropped: polling starts once it has been down for the poll interval. */
  #onDisconnected(): void {
    this.#connected = false;
    this.#armFallback();
  }

  #armFallback(): void {
    if (!this.#client.capabilities.changeFeed || !this.#sub || this.#downTimer || this.#poller.running) return;
    this.#downTimer = platform.setTimer(() => {
      this.#downTimer = undefined;
      this.#poller.start();
    }, this.#interval());
  }

  #stopFallback(): void {
    this.#downTimer?.cancel();
    this.#downTimer = undefined;
    this.#poller.stop();
  }

  #receive(r: StoreEvent): void {
    if (r.queue !== this.#scope.queue) return;
    let events: ClusterEvent[];
    try {
      events = clusterEventsOf(this.#scope.namespace, r);
    } catch {
      // A malformed record is a hint lost, never a failure.
      return;
    }
    for (const e of events) this.accept(e);
  }

  #resync(): ClusterEvent {
    const at = this.#storeOffset === undefined ? (this.#lastEventAt ?? 0) : Math.round(platform.monotonicMs() + this.#storeOffset);
    return { event: 'resync', eventId: `resync:${++this.#resyncs}`, queue: this.#scope.queue, at, origin: { podId: this.#client.podId } };
  }

  #size(): number {
    return this.#backlog.length - this.#head;
  }

  #enqueue(e: ClusterEvent): void {
    this.#backlog.push(e);
    if (this.#size() > BACKLOG_CAP) {
      this.#head++;
      this.#overflowed = true;
    }
    this.#scheduleFlush();
  }

  #scheduleFlush(): void {
    if (this.#flushScheduled) return;
    this.#flushScheduled = true;
    platform.defer(() => {
      this.#flushScheduled = false;
      this.#flush(BATCH);
    });
  }

  /** Deliver up to `max` events, after the `resync` an overflow owes; the rest go on a later turn. */
  #flush(max: number): void {
    if (this.#overflowed) {
      this.#overflowed = false;
      this.#deliver(this.#resync());
    }
    const end = Math.min(this.#backlog.length, this.#head + max);
    const batch = this.#backlog.slice(this.#head, end);
    this.#head = end;
    if (this.#head === this.#backlog.length) {
      this.#backlog = [];
      this.#head = 0;
    } else if (this.#head > BATCH && this.#head * 2 > this.#backlog.length) {
      this.#backlog = this.#backlog.slice(this.#head);
      this.#head = 0;
    }
    for (const e of batch) this.#deliver(e);
    if (this.#size() > 0) this.#scheduleFlush();
  }

  #deliver(e: ClusterEvent): void {
    for (const sink of [...this.#sinks]) {
      try {
        sink(e);
      } catch {
        // Sinks report their listeners' failures themselves.
      }
    }
  }

  #report(e: SureQError, operation: string): void {
    for (const fn of [...this.#reporters]) {
      try {
        fn(e, operation);
      } catch {
        // A reporter never throws; nothing else to tell.
      }
    }
  }
}

const hubs = new WeakMap<StoreClient, Map<string, ClusterHub>>();

/** The one hub of a store client and scope. */
export function hubFor(client: StoreClient, scope: Scope): ClusterHub {
  let byScope = hubs.get(client);
  if (!byScope) hubs.set(client, (byScope = new Map()));
  const key = `${scope.namespace}\u0000${scope.queue}`;
  let hub = byScope.get(key);
  if (!hub) byScope.set(key, (hub = new ClusterHub(client, scope)));
  return hub;
}
