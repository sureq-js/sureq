import type { Scope, StoreEvent, StoreEventHandlers } from '../contract.js';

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
