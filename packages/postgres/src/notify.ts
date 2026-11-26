import pg from 'pg';
import { StoreRequestError, StoreUnavailableError } from '@sureq/core';
import type { SqlExecutor, StoreEvent, StoreEventHandlers } from '@sureq/core';
import { END_GRACE_MS } from './connection.js';
import { mapPgError } from './errors.js';
import { decodeEvent } from './events.js';
import { quoteIdent } from './sql/ident.js';
import { query } from './sql/query.js';

// Wake-ups over LISTEN/NOTIFY. A write that makes a job claimable sends `pg_notify(channel, '{"t":"wake"}')` in its
// own statement or transaction, so a listener hears it only once the change is committed. A wake is a hint: it may be
// spurious, coalesced or lost, and workers poll anyway.

/** The payload of every wake-up. */
export const WAKE = '{"t":"wake"}';

/**
 * A CTE `wake` that sends one wake-up on `channel` (SQL of a text value) when `rows` (a query) returns a row. A CTE
 * runs only when read, so the statement's final select must include `WOKE`.
 */
export function wakeCte(channel: string, rows: string): string {
  return `wake AS (SELECT pg_notify(${channel}, '${WAKE}') WHERE EXISTS (${rows}))`;
}

/** The final-select column that makes the `wake` CTE run. */
export const WOKE = '(SELECT count(*) FROM wake) AS sent_wake';

/** Sends a wake-up inside the caller's transaction on `client`; it is delivered at commit, and dropped by a rollback. */
export async function wakeIn(client: Pick<SqlExecutor, 'query'>, channel: string): Promise<void> {
  await client.query('SELECT pg_notify($1, $2)', [channel, WAKE]);
}

const CHANNEL = /^sureq_[0-9a-f]{24}$/;

/**
 * Commits the caller's transaction on `client`, sending a wake-up on `channel` first when given. Both go in one round
 * trip, so the transaction holds its locks no longer than a plain commit. The channel is spelled out in the text
 * (a multi-statement query takes no parameters); only a name `channelName` made is accepted.
 */
export async function commitWaking(client: pg.ClientBase, channel: string | undefined): Promise<void> {
  if (channel === undefined) {
    await client.query('COMMIT');
    return;
  }
  if (!CHANNEL.test(channel)) throw new StoreRequestError('not a wake-up channel', { operation: 'add' });
  await client.query(`SELECT pg_notify('${channel}', '${WAKE}'); COMMIT`);
}

/** One add's part in the coalescing: whether it sends its wake in its own statement, and `done` once it has resolved. */
export interface WakeTicket {
  inline: boolean;
  done: () => void;
}

const NO_TICKET: WakeTicket = { inline: true, done: () => {} };

/**
 * Leading and trailing coalescing of the wake-ups `add` sends, per channel, in this process. Every transaction that
 * notifies takes a database-wide lock at commit, so a notify per add would serialise commits under load. The first
 * add of a window notifies in its own statement; the adds after it in the window do not, and once the window has
 * passed and each of them has resolved (so their commits are done) one trailing notify is sent for them all.
 */
export class WakeCoalescer {
  readonly #windowMs: number;
  readonly #pool: Pick<pg.Pool, 'query'>;
  readonly #windows = new Map<string, { timer: ReturnType<typeof setTimeout>; skipped: Promise<void>[] }>();
  #closed = false;

  constructor(pool: Pick<pg.Pool, 'query'>, windowMs: number) {
    this.#pool = pool;
    this.#windowMs = windowMs;
  }

  /** Call before an add; call the ticket's `done` once the add has resolved, whatever its outcome. */
  begin(channel: string): WakeTicket {
    if (this.#windowMs === 0 || this.#closed) return NO_TICKET;
    const open = this.#windows.get(channel);
    if (!open) {
      const timer = setTimeout(() => this.#flush(channel), this.#windowMs);
      timer.unref?.();
      this.#windows.set(channel, { timer, skipped: [] });
      return NO_TICKET;
    }
    let done!: () => void;
    open.skipped.push(new Promise<void>((resolve) => (done = resolve)));
    return { inline: false, done };
  }

  #flush(channel: string): void {
    const window = this.#windows.get(channel);
    this.#windows.delete(channel);
    if (!window || window.skipped.length === 0) return;
    void Promise.all(window.skipped)
      .then(() => (this.#closed ? undefined : query(this.#pool, 'SELECT pg_notify($1, $2)', [channel, WAKE])))
      // a lost wake is never an error: workers poll anyway
      .catch(() => {});
  }

  /** Drops the open windows; a trailing wake not sent yet is not sent. */
  close(): void {
    this.#closed = true;
    for (const { timer } of this.#windows.values()) clearTimeout(timer);
    this.#windows.clear();
  }
}

const FIRST_DELAY_MS = 100;
const MAX_DELAY_MS = 30_000;
const JITTER = 0.2;

/** A registration: its own object, so one function subscribed twice is two subscriptions. */
type Entry =
  | { kind: 'wake'; onWake: () => void }
  /** `started` once its subscribe has resolved: records and statuses go to it from then on. */
  | { kind: 'events'; handlers: StoreEventHandlers; started: boolean };

/** Calls `fn`; a subscriber's error, thrown or as a rejected promise, must not stop the others or the listener. */
function call(fn: () => unknown): void {
  try {
    const returned: unknown = fn();
    if (typeof (returned as { then?: unknown } | null)?.then === 'function') Promise.resolve(returned).catch(() => {});
  } catch {
    // dropped, as above
  }
}

/** Reports `status` to every started event subscriber of `entries`. */
function report(entries: Iterable<Entry>, status: { connected: boolean; gap: boolean }): void {
  for (const entry of [...entries]) if (entry.kind === 'events' && entry.started) call(() => entry.handlers.onStatus({ ...status }));
}

/** What a notification payload is: a wake-up, a record, or neither (ignored). */
function classify(payload: string | undefined): { wake: true } | { event: StoreEvent } | undefined {
  if (payload === WAKE) return { wake: true };
  if (payload === undefined) return undefined;
  const event = decodeEvent(payload);
  if (event) return { event };
  try {
    const raw: unknown = JSON.parse(payload);
    if ((raw as { t?: unknown } | null)?.t === 'wake') return { wake: true };
  } catch {
    // not JSON: neither
  }
  return undefined;
}

const positive = (value: number | undefined): number | undefined => (typeof value === 'number' && value > 0 ? value : undefined);

/**
 * The listener's connection settings: `config` with keep-alive on and a bounded connect. The listener idles for long
 * stretches, so keep-alive is what notices a dead peer, and a bounded connect never hangs a close. These are set last,
 * so settings copied from a given pool cannot turn them off; a positive timeout or keep-alive delay given is kept.
 */
export function listenerConfig(config: pg.ClientConfig): pg.ClientConfig {
  return {
    ...config,
    keepAlive: true,
    keepAliveInitialDelayMillis: positive(config.keepAliveInitialDelayMillis) ?? 10_000,
    connectionTimeoutMillis: positive(config.connectionTimeoutMillis) ?? 10_000,
  };
}

/** The socket of a `pg.Client`, which `pg` keeps on a field its types leave out. */
interface ClientInternals {
  connection?: { stream?: { destroy?: () => void } };
}

/**
 * Ends `client`, waiting at most `graceMs` for the server to see it off. A peer that has gone silent (a dropped
 * network, a black-holed host) never answers, and `end` would wait for the operating system to give up on the
 * socket, many minutes later; past the grace period the socket is destroyed instead.
 */
export async function endClient(client: pg.Client, graceMs = END_GRACE_MS): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const ended = await Promise.race([
    client.end().then(
      () => true,
      () => true,
    ),
    new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), graceMs);
    }),
  ]);
  clearTimeout(timer);
  if (ended) return;
  try {
    (client as unknown as ClientInternals).connection?.stream?.destroy?.();
  } catch {
    // nothing more can be done for a socket that cannot be destroyed
  }
}

/**
 * The one listening connection of a store: a dedicated `pg.Client`, never a pool connection. It `LISTEN`s on a
 * channel for its first subscriber, wake or event, and `UNLISTEN`s after its last. Wake-ups go to wake subscribers and
 * records to event subscribers. A lost connection is opened again with backoff (100 ms doubling to 30 s, ±20 %); event
 * subscribers hear `{ connected: false, gap: true }` when it is lost and `{ connected: true, gap: true }` once it is
 * back, and every wake subscriber is woken once then, since what was sent meanwhile was missed.
 */
export class Listener {
  readonly #config: pg.ClientConfig;
  readonly #subs = new Map<string, Set<Entry>>();
  #client: pg.Client | undefined;
  #connecting: Promise<void> | undefined;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #failures = 0;
  /** A connection was lost or could not be opened: the next one that opens wakes every subscriber. */
  #missed = false;
  #closed = false;

  constructor(config: pg.ClientConfig) {
    this.#config = config;
  }

  /** Calls `onWake` for each wake on `channel`; resolves once it listens (or, while reconnecting, at once). */
  async subscribe(channel: string, onWake: () => void): Promise<() => Promise<void>> {
    return this.#add(channel, { kind: 'wake', onWake }, 'subscribe');
  }

  /**
   * Calls `handlers.onEvent` for each record on `channel`. Resolves once it listens, after reporting
   * `{ connected: true, gap: false }`; while the connection is down it fails with a retryable error instead, since
   * records sent meanwhile would be lost unseen.
   */
  async subscribeEvents(channel: string, handlers: StoreEventHandlers): Promise<() => Promise<void>> {
    const entry: Entry = { kind: 'events', handlers, started: false };
    const off = await this.#add(channel, entry, 'subscribeEvents');
    entry.started = true;
    call(() => handlers.onStatus({ connected: true, gap: false }));
    return off;
  }

  async #add(channel: string, entry: Entry, operation: string): Promise<() => Promise<void>> {
    if (this.#closed) throw new StoreRequestError(`${operation} needs an open store`, { operation });
    let set = this.#subs.get(channel);
    const first = set === undefined;
    if (!set) {
      set = new Set();
      this.#subs.set(channel, set);
    }
    set.add(entry);
    try {
      // while waiting to reconnect, the reconnect listens on every channel and wakes every subscriber
      if (this.#timer !== undefined) {
        if (entry.kind === 'events') throw this.#down(operation);
      } else {
        if (!this.#client) await this.#connect();
        else await this.#connecting;
        // a repeated LISTEN is harmless: it covers a channel added while the connection was opening; an event subscriber
        // always sends one, so it starts only once the channel is listened even when another subscriber's LISTEN is
        // still on its way
        const client = this.#client;
        if (client && (first || entry.kind === 'events')) await client.query(`LISTEN ${quoteIdent(channel)}`);
        // lost meanwhile: the drop was reported before this subscriber started, so it must not start
        if (entry.kind === 'events' && (!client || this.#client !== client)) throw this.#down(operation);
      }
    } catch (error) {
      if (this.#remove(channel, entry)) await this.#client?.query(`UNLISTEN ${quoteIdent(channel)}`).catch(() => {});
      throw mapPgError(error, operation, false);
    }
    let gone = false;
    return async () => {
      if (gone) return;
      gone = true;
      if (!this.#remove(channel, entry)) return;
      await this.#client?.query(`UNLISTEN ${quoteIdent(channel)}`).catch(() => {});
    };
  }

  #down(operation: string): StoreUnavailableError {
    return new StoreUnavailableError(`The listening connection is down during ${operation}; it is reconnecting`, {
      operation,
      retryable: true,
      outcomeUnknown: false,
    });
  }

  /** Removes one registration; true when it was the channel's last. */
  #remove(channel: string, entry: Entry): boolean {
    const set = this.#subs.get(channel);
    if (!set?.delete(entry) || set.size > 0) return false;
    this.#subs.delete(channel);
    if (this.#subs.size === 0 && this.#timer !== undefined) {
      clearTimeout(this.#timer);
      this.#timer = undefined;
    }
    return true;
  }

  #connect(): Promise<void> {
    this.#connecting ??= this.#open().finally(() => {
      this.#connecting = undefined;
    });
    return this.#connecting;
  }

  async #open(): Promise<void> {
    const client = new pg.Client(this.#config);
    this.#client = client;
    client.on('error', () => this.#lost(client));
    client.on('end', () => this.#lost(client));
    client.on('notification', (msg) => this.#deliver(msg.channel, msg.payload));
    try {
      await client.connect();
      for (const channel of [...this.#subs.keys()]) await client.query(`LISTEN ${quoteIdent(channel)}`);
    } catch (error) {
      this.#lost(client);
      throw error;
    }
    if (this.#client !== client) return;
    this.#failures = 0;
    if (this.#missed) {
      this.#missed = false;
      const entries = [...this.#subs.values()].flatMap((set) => [...set]);
      report(entries, { connected: true, gap: true });
      for (const entry of entries) if (entry.kind === 'wake') call(entry.onWake);
    }
  }

  /** A notification on `channel`: a wake-up to the wake subscribers, a record to the started event subscribers. */
  #deliver(channel: string, payload: string | undefined): void {
    const set = this.#subs.get(channel);
    if (!set) return;
    const what = classify(payload);
    if (!what) return;
    for (const entry of [...set]) {
      if ('wake' in what) {
        if (entry.kind === 'wake') call(entry.onWake);
      } else if (entry.kind === 'events' && entry.started) {
        call(() => entry.handlers.onEvent({ ...what.event }));
      }
    }
  }

  /** The connection `client` failed or ended: drop it and, while anyone listens, open another after a backoff. */
  #lost(client: pg.Client): void {
    if (this.#client !== client) return;
    this.#client = undefined;
    void endClient(client);
    // the first loss of a connection that was up; a reconnect that fails changes nothing for the subscribers
    if (!this.#missed && !this.#closed) report([...this.#subs.values()].flatMap((set) => [...set]), { connected: false, gap: true });
    this.#missed = true;
    if (this.#closed || this.#subs.size === 0 || this.#timer !== undefined) return;
    const base = Math.min(MAX_DELAY_MS, FIRST_DELAY_MS * 2 ** this.#failures);
    this.#failures++;
    const delay = Math.round(base * (1 + (Math.random() * 2 - 1) * JITTER));
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      if (!this.#closed) this.#connect().catch(() => {});
    }, delay);
    this.#timer.unref?.();
  }

  /** Stops listening for good: clears the reconnect timer and ends the connection, within `END_GRACE_MS`. */
  async close(): Promise<void> {
    this.#closed = true;
    if (this.#timer !== undefined) clearTimeout(this.#timer);
    this.#timer = undefined;
    this.#subs.clear();
    await this.#connecting?.catch(() => {});
    const client = this.#client;
    this.#client = undefined;
    if (client) await endClient(client);
  }
}
