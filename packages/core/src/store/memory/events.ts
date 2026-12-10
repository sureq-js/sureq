import type { ChangedSinceRequest, ChangedSinceResult, JobChange, Scope, StoreEvent, StoreEventHandlers } from '../contract.js';
import { bad } from './validate.js';

interface Listener {
  handlers: StoreEventHandlers;
  live: boolean;
}

const scopeKey = (scope: Scope): string => `${scope.namespace}\u0000${scope.queue}`;

/**
 * The memory store's event channel: records go to the subscribers of their scope in one microtask after the write.
 * A throwing handler is ignored, so one broken subscriber never affects the store or the others.
 */
export class MemoryEventBus {
  readonly #listeners = new Map<string, Set<Listener>>();
  #enabled = false;
  #podId = 'memory';

  /** Whether `publish` delivers anything, and the `podId` the records carry. */
  configure(opts: { publish: boolean; podId: string }): void {
    this.#enabled = opts.publish;
    this.#podId = opts.podId;
  }

  get enabled(): boolean {
    return this.#enabled;
  }

  get podId(): string {
    return this.#podId;
  }

  /** Register `handlers` for `scope`; the status `{ connected: true, gap: false }` follows in a microtask. Returns the unsubscribe function. */
  subscribe(scope: Scope, handlers: StoreEventHandlers): () => void {
    const key = scopeKey(scope);
    const listener: Listener = { handlers, live: true };
    let set = this.#listeners.get(key);
    if (!set) this.#listeners.set(key, (set = new Set()));
    set.add(listener);
    queueMicrotask(() => {
      if (!listener.live) return;
      try {
        handlers.onStatus({ connected: true, gap: false });
      } catch {
        // a broken subscriber must not affect the store
      }
    });
    return () => {
      listener.live = false;
      this.#listeners.get(key)?.delete(listener);
    };
  }

  /** Deliver `records` in order to every subscriber of `scope` that is still subscribed when the microtask runs. */
  publish(scope: Scope, records: StoreEvent[]): void {
    if (!this.#enabled || records.length === 0) return;
    const listeners = this.#listeners.get(scopeKey(scope));
    if (!listeners || listeners.size === 0) return;
    const targets = [...listeners];
    queueMicrotask(() => {
      for (const record of records) {
        for (const listener of targets) {
          if (!listener.live) continue;
          try {
            listener.handlers.onEvent({ ...record });
          } catch {
            // a broken subscriber must not affect the store or the others
          }
        }
      }
    });
  }

  /** Drop every subscription. */
  clear(): void {
    for (const set of this.#listeners.values()) for (const l of set) l.live = false;
    this.#listeners.clear();
  }
}

/** The text of a progress payload, as it rides on an event. */
export function progressText(progress: string | Uint8Array): string {
  return typeof progress === 'string' ? progress : new TextDecoder().decode(progress);
}

/** Most changes the memory store keeps per scope; the oldest are dropped first. */
export const CHANGE_LOG_CAP = 10_000;

interface LogEntry {
  seq: number;
  change: JobChange;
}

interface ScopeLog {
  entries: LogEntry[];
  next: number;
}

/**
 * The memory store's change feed: a capped log of job changes per scope. A cursor is `m:<seq>` of the last change it
 * covered; a lookback starts at the first entry written no earlier than that entry's time minus `lookbackMs`.
 */
export class MemoryChangeLog {
  readonly #logs = new Map<string, ScopeLog>();

  /** Record one job write. */
  append(scope: Scope, change: JobChange): void {
    const key = scopeKey(scope);
    let log = this.#logs.get(key);
    if (!log) this.#logs.set(key, (log = { entries: [], next: 1 }));
    log.entries.push({ seq: log.next++, change });
    if (log.entries.length > CHANGE_LOG_CAP) log.entries.splice(0, log.entries.length - CHANGE_LOG_CAP);
  }

  /** One page of changes (`now` is store time, used by a null cursor). */
  query(scope: Scope, req: ChangedSinceRequest, now: number): ChangedSinceResult {
    const entries = this.#logs.get(scopeKey(scope))?.entries ?? [];
    const head = entries.length === 0 ? 0 : entries[entries.length - 1]!.seq;
    let from: number;
    let after = 0;
    if (req.cursor === null) {
      from = now - req.lookbackMs;
    } else {
      const m = /^m:(0|[1-9]\d{0,15})$/.exec(req.cursor);
      const seq = m ? Number(m[1]) : NaN;
      if (!Number.isSafeInteger(seq)) bad('changedSince', 'cursor is malformed');
      const first = entries[0];
      if (seq > head || (first !== undefined && seq < first.seq - 1) || (first === undefined && seq > 0)) return { expired: true };
      if (seq === 0) from = Number.NEGATIVE_INFINITY;
      else if (first !== undefined && seq === first.seq - 1) {
        // the cursor's own change was dropped: every later one is kept, but a lookback needs the dropped one's time
        if (req.lookbackMs > 0) return { expired: true };
        from = Number.NEGATIVE_INFINITY;
        after = seq;
      } else {
        from = entries[seq - first!.seq]!.change.updatedAt - req.lookbackMs;
        // no lookback: resume strictly after the cursor, so same-millisecond writes never repeat or stall paging
        if (req.lookbackMs === 0) after = seq;
      }
    }
    const start = entries.findIndex((e) => e.seq > after && e.change.updatedAt >= from);
    const page = start < 0 ? [] : entries.slice(start, start + req.limit);
    const last = page[page.length - 1];
    return {
      expired: false,
      changes: page.map((e) => ({ ...e.change })),
      cursor: `m:${last ? last.seq : head}`,
      more: page.length === req.limit,
    };
  }

  /** Forget the log of every scope. */
  clear(): void {
    this.#logs.clear();
  }
}
