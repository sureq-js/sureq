import type { SureQError } from '../errors/base.js';
import { wrapStoreError } from '../errors/store.js';
import { platform, type Timer } from '../platform/index.js';
import type { StoreClient } from '../store/client.js';
import type { Scope } from '../store/contract.js';
import { polledEventOf } from './cluster-map.js';
import type { ClusterEvent } from './cluster-types.js';

/** How far back each polling round looks from its cursor, so a write that committed late is still seen. */
export const POLL_LOOKBACK_MS = 5000;
/** Most changes asked for per page. */
export const POLL_LIMIT = 500;
/** Most pages read in one round; the rest is read by the next round, so a feed that never ends holds nothing. */
export const POLL_PAGES = 20;

/** What the poller needs from its hub. */
export interface PollerDeps {
  client: StoreClient;
  scope: Scope;
  /** The wait between rounds. */
  intervalMs(): number;
  /** Take one observed event (the hub drops repeats by `eventId`). */
  accept(e: ClusterEvent): void;
  /** The store can no longer resume from the cursor: events may have been missed. */
  expired(): void;
  /** A failed round, once per failure streak. */
  report(e: SureQError): void;
}

/**
 * Polls the store's change feed and hands each change on as a state observation. Each round asks once with the saved
 * cursor and a 5 s lookback, then without lookback while the store says there is more, for at most POLL_PAGES pages
 * and only while a page without lookback moves the cursor. A round cut short by the page cap is continued by the next one without lookback.
 * The next round starts one interval after a round ends, so rounds never overlap.
 */
export class ClusterPoller {
  readonly #deps: PollerDeps;
  #cursor: string | null = null;
  #timer: Timer | undefined;
  /** Bumped on every start and stop, so a round still in flight from an earlier run changes nothing when it lands. */
  #run = 0;
  #running = false;
  #ok = false;
  #failing = false;
  /** The last round stopped at the page cap: the next one goes on from the cursor without looking back. */
  #cut = false;

  constructor(deps: PollerDeps) {
    this.#deps = deps;
  }

  get running(): boolean {
    return this.#running;
  }

  /** The last round succeeded. */
  get connected(): boolean {
    return this.#ok;
  }

  /** Start polling from store now minus the lookback; the first round runs at once. */
  start(): void {
    if (this.#running) return;
    this.#running = true;
    this.#cursor = null;
    this.#ok = this.#failing = this.#cut = false;
    void this.#round(++this.#run);
  }

  /** Stop polling; a later start does not resume from this run's cursor. */
  stop(): void {
    if (!this.#running) return;
    this.#running = false;
    this.#run++;
    this.#timer?.cancel();
    this.#timer = undefined;
    this.#cursor = null;
    this.#ok = this.#failing = this.#cut = false;
  }

  async #round(run: number): Promise<void> {
    this.#timer = undefined;
    const { client, scope } = this.#deps;
    try {
      let lookbackMs = this.#cut ? 0 : POLL_LOOKBACK_MS;
      this.#cut = false;
      for (let pages = 1; ; pages++) {
        const asked = this.#cursor;
        const r = await client.changedSince(scope, { cursor: asked, limit: POLL_LIMIT, lookbackMs });
        if (run !== this.#run) return;
        if (r.expired) {
          this.#cursor = null;
          this.#deps.expired();
          break;
        }
        for (const c of r.changes) {
          const e = polledEventOf(scope.namespace, scope.queue, c);
          if (e) this.#deps.accept(e);
        }
        this.#cursor = r.cursor;
        // A cursor that does not move would read the same page again. A lookback page may end on the cursor it was asked
        // with (a full page of changes from the last few seconds), so only a page asked without lookback proves it stuck.
        if (!r.more || (lookbackMs === 0 && r.cursor === asked)) break;
        if (pages >= POLL_PAGES) {
          this.#cut = true;
          break;
        }
        lookbackMs = 0;
      }
      this.#ok = true;
      this.#failing = false;
    } catch (e) {
      if (run !== this.#run) return;
      this.#ok = false;
      if (!this.#failing) this.#deps.report(wrapStoreError('changedSince', e));
      this.#failing = true;
    }
    this.#timer = platform.setTimer(() => void this.#round(run), this.#deps.intervalMs());
  }
}
