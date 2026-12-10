import type pg from 'pg';
import type { Pool } from 'pg';
import { InvalidOptionError, StoreRequestError, defineCapabilities } from '@sureq/core';
import type {
  AddOutcome, CancelRequest, CancelResult, ChangedSinceRequest, ChangedSinceResult, ClaimRequest, ClaimResult, CleanRequest, CleanResult, CompleteRequest, CompleteResult,
  DeleteScheduleRequest, DeleteScheduleResult, EnsureNamespaceMetaRequest, EnsureNamespaceMetaResult, FailRequest, FailResult,
  FireScheduleBatchRequest, FireScheduleRequest, FireScheduleResult, GetAttemptsRequest, GetAttemptsResult, HeartbeatWorkerRequest,
  JobCounts, JobRecord, ListDueSchedulesResult, ListByIdsRequest, ListRequest, ListSchedulesRequest, ListSchedulesResult, ListWorkersResult,
  NamespaceScope, NewJob, ObliterateRequest, ObliterateResult, PutScheduleRequest, PutScheduleResult, RedriveOutcome, RedriveRequest,
  RegisterWorkerRequest, RegisterWorkerResult, ReleaseRequest, ReleaseResult, RemoveResult, RenewRequest, RenewResult,
  ScheduleRecord, Scope, SetProgressRequest, SqlExecutor, StoreEventHandlers, SetProgressResult, StatsResult, Store, StoreCapabilities, StoreMeta, StoreOpenOptions, StoreTime,
  SweepRequest, SweepResult, UpdateRequest, UpdateResult,
} from '@sureq/core';
import { schemaCompat, type SchemaCompat } from './compat.js';
import { checkServerVersion, closeDeadlineMs, createPool, endPool } from './connection.js';
import { mapPgError } from './errors.js';
import type { EventConfig } from './events.js';
import { verify } from './migrations/runner.js';
import { Listener, WakeCoalescer, listenerConfig } from './notify.js';
import { add } from './ops/add.js';
import { cancel, remove, update, type AdminContext } from './ops/admin.js';
import { changedSince } from './ops/changes.js';
import { claim, isPaused, setPaused } from './ops/claim.js';
import { clean } from './ops/clean.js';
import { renew, setProgress } from './ops/fenced.js';
import { complete, fail, release } from './ops/finish.js';
import { getAttempts, obliterate, redrive } from './ops/queue.js';
import {
  ensureNamespaceMeta, getNamespaceMeta, heartbeatWorker, listWorkers, purgeWorkers, registerWorker, unregisterWorker,
} from './ops/registry.js';
import { fireSchedule } from './ops/schedule-fire.js';
import {
  deleteSchedule, getSchedule, listDueSchedules, listSchedules, putSchedule, type ScheduleContext,
} from './ops/schedules.js';
import { counts, get, list, stats } from './ops/read.js';
import { sweep } from './ops/sweep.js';
import { checkScope } from './ops/validate.js';
import { resolveOptions, type PostgresStoreOptions, type PostgresStoreWarning, type ResolvedOptions } from './options.js';
import { clockCte, epochMs } from './sql/clock.js';
import { channelName } from './sql/ident.js';
import { query } from './sql/query.js';

/** Longest `podId` `open` takes, in UTF-8 bytes: with the ids, a record without progress stays far below the payload limit. */
const MAX_POD_ID_BYTES = 200;

const pools = new WeakMap<PostgresStore, Pool>();

/** @internal Tests only: the pool an open store uses, or undefined when it is not open. */
export function poolOf(store: PostgresStore): Pool | undefined {
  return pools.get(store);
}

const closeDeadlines = new WeakMap<PostgresStore, number>();

/** @internal Tests only: how long `close` waits for the owned pool's calls before it cuts them off. */
export function setCloseDeadline(store: PostgresStore, ms: number): void {
  closeDeadlines.set(store, ms);
}

/** A SureQ store on Postgres 15 to 18. Run `migrate()` first; `open()` checks the schema and never changes it. */
export class PostgresStore implements Store {
  /** The store contract version this store implements. */
  readonly contractVersion = 1;
  /** What this store can do. */
  readonly capabilities: StoreCapabilities;
  /** The schema versions this build works with. */
  readonly schemaCompat: SchemaCompat = schemaCompat;
  readonly #opts: ResolvedOptions;
  #pool: Pool | undefined;
  /** Queues whose `queues` row this object has made sure of; `add` inserts it once per queue. */
  readonly #ensured = new Set<string>();
  #opening: Promise<void> | undefined;
  #closing: Promise<void> | undefined;
  /** Coalesces the wake-ups of this store's adds; one per open. */
  #wake: WakeCoalescer | undefined;
  /** The listening connection, opened by the first `subscribe` or `subscribeEvents`. */
  #listener: Listener | undefined;
  /** Set while the store publishes event records: from the latest `open`, off by default. */
  #events: EventConfig | undefined;
  /** The database the store works on, read by `open`: a caller's transaction handle must be on it. */
  #database = '';
  /** Caller transaction handles found to be on this store's database and schema. */
  readonly #checked = new WeakSet<object>();

  constructor(options: PostgresStoreOptions) {
    this.#opts = resolveOptions(options);
    this.capabilities = defineCapabilities({
      transactions: true,
      skipLocked: true,
      notify: this.#opts.listen !== false,
      events: this.#opts.listen !== false,
      ttl: false,
      durable: true,
      shared: true,
      changeFeed: true,
      externalTransaction: true,
      migrations: false,
      singleNode: false,
      listIds: true,
      limits: { maxIdBytes: 255, maxClaimLimit: 1000 },
    });
  }

  /**
   * Connects, checks the server version and the schema. Calling it again while open connects nothing more, but its
   * options apply from then on: `publish` (default `false`) sends an event record for each job transition, carrying
   * `podId` (default the `applicationName`; at most 200 UTF-8 bytes).
   */
  async open(opts?: StoreOpenOptions): Promise<void> {
    const podId: unknown = opts?.podId;
    if (podId !== undefined && (typeof podId !== 'string' || Buffer.byteLength(podId, 'utf8') > MAX_POD_ID_BYTES)) {
      throw new StoreRequestError(`podId must be a string of at most ${MAX_POD_ID_BYTES} UTF-8 bytes`, { operation: 'open' });
    }
    const publish: unknown = opts?.publish;
    if (publish !== undefined && typeof publish !== 'boolean') throw new StoreRequestError('publish must be a boolean', { operation: 'open' });
    this.#events = opts?.publish === true ? { podId: opts.podId ?? this.#opts.applicationName } : undefined;
    if (this.#closing) await this.#closing;
    if (this.#pool) return;
    this.#opening ??= this.#connect().finally(() => {
      this.#opening = undefined;
    });
    return this.#opening;
  }

  async #connect(): Promise<void> {
    const opts = this.#opts;
    const owned = opts.pool === undefined;
    const pool = opts.pool ?? createPool(opts as ResolvedOptions & { connectionString: string });
    let database: string;
    try {
      let row: { version: number; sync: string; db: string; iso: string } | undefined;
      try {
        const result = await query(
          pool,
          `SELECT current_setting('server_version_num')::int AS version, current_setting('synchronous_commit') AS sync,
             current_database() AS db, current_setting('transaction_isolation') AS iso`,
        );
        row = result.rows[0] as { version: number; sync: string; db: string; iso: string } | undefined;
      } catch (error) {
        throw mapPgError(error, 'open', false);
      }
      // Stricter levels make concurrent claims fail with serialization errors; the store's own pool sets this already.
      if (row?.iso !== 'read committed') {
        throw new InvalidOptionError('@sureq/postgres', [{
          path: 'pool', code: 'invalid_value',
          message: `the pool's transactions run at ${String(row?.iso)}; set default_transaction_isolation to read committed on it`,
        }]);
      }
      const untested = checkServerVersion(Number(row?.version));
      if (untested) this.#warn(untested);
      if (row?.sync === 'off') {
        this.#warn({
          code: 'PG_SYNCHRONOUS_COMMIT_OFF',
          message: 'synchronous_commit is off: a write the store acknowledged can be lost if the server crashes',
        });
      }
      database = String(row?.db);
      await verify({ pool, schema: opts.schema });
    } catch (error) {
      if (owned) await pool.end().catch(() => {});
      throw error;
    }
    this.#database = database;
    this.#pool = pool;
    this.#wake = new WakeCoalescer(pool, opts.wakeCoalesceMs);
    pools.set(this, pool);
  }

  #warn(warning: PostgresStoreWarning): void {
    try {
      this.#opts.onWarning(warning);
    } catch {
      // a warning listener must not break the store
    }
  }

  /**
   * Stops serving calls, ends the listening connection and the pool the store created; a pool passed in is left open.
   * Closing twice is harmless.
   */
  async close(): Promise<void> {
    if (this.#opening) await this.#opening.catch(() => {});
    if (this.#closing) return this.#closing;
    const pool = this.#pool;
    if (!pool) return;
    this.#pool = undefined;
    pools.delete(this);
    this.#wake?.close();
    this.#wake = undefined;
    const listener = this.#listener;
    this.#listener = undefined;
    const owned = this.#opts.pool === undefined;
    this.#closing = (async () => {
      await listener?.close();
      if (owned) await endPool(pool, closeDeadlines.get(this) ?? closeDeadlineMs(this.#opts.statementTimeoutMs));
    })().finally(() => {
      this.#closing = undefined;
    });
    return this.#closing;
  }

  /** What the reads and the job writes need, once the store is open. */
  #admin(operation: string): AdminContext {
    const { schema, clock, finalsTtlMs } = this.#opts;
    return { pool: this.#ready(operation), schema, clock, finalsTtlMs, events: this.#events };
  }

  #ready(operation: string): Pool {
    if (!this.#pool) throw new StoreRequestError(`${operation} needs an open store`, { operation });
    return this.#pool;
  }

  /** Store time: the database clock, read once by the statement. */
  async now(): Promise<StoreTime> {
    const pool = this.#ready('now');
    const params: unknown[] = [];
    const sql = `WITH ${clockCte(params, this.#opts.clock)} SELECT ${epochMs('t')} AS now FROM c`;
    try {
      const result = await query(pool, sql, params);
      return Number(result.rows[0]?.['now']);
    } catch (error) {
      throw mapPgError(error, 'now', false);
    }
  }

  /**
   * Inserts jobs in input order under the duplicate rules (`onDuplicate`, `uniqueWhile`, `singletonKey`). A finished
   * record whose id is reused moves to `id#<seq>`. `atomic`: a rejected input writes nothing. `transaction`: the
   * add runs on the caller's transaction under a savepoint, and commits or rolls back with it.
   */
  async add(scope: Scope, jobs: NewJob[], opts?: { atomic?: boolean; transaction?: SqlExecutor }): Promise<AddOutcome[]> {
    const pool = this.#ready('add');
    const { schema, clock, finalsTtlMs } = this.#opts;
    const maxIdBytes = this.capabilities.limits.maxIdBytes;
    const ctx = {
      pool, schema, clock, finalsTtlMs, maxIdBytes, ensured: this.#ensured, wake: this.#wake!, events: this.#events,
      database: this.#database, checked: this.#checked,
    };
    return add(ctx, scope, jobs, opts);
  }
  /**
   * Claims up to `limit` effective waiting jobs (due delayed ones included) by priority then `seq`, in one statement
   * with `FOR UPDATE SKIP LOCKED`. A repeat with the same `workerId` and `claimId` returns that claim's live jobs with
   * `recovered: true`; a paused queue claims nothing.
   */
  async claim(scope: Scope, req: ClaimRequest): Promise<ClaimResult> {
    return claim({ ...this.#admin('claim'), maxClaimLimit: this.capabilities.limits.maxClaimLimit }, scope, req);
  }
  /** Extends a live lease to `leaseMs` from store time; `started` clears a hold. Fenced by `token`. */
  async renew(scope: Scope, req: RenewRequest): Promise<RenewResult> {
    return renew(this.#admin('renew'), scope, req);
  }
  /** Finishes an active job as completed; a repeat with the same token answers the first outcome. Fenced by `token`. */
  async complete(scope: Scope, req: CompleteRequest): Promise<CompleteResult> {
    return complete(this.#admin('complete'), scope, req);
  }
  /** Records a failed attempt: a retry, or a final failure (a dead letter unless told otherwise). Fenced by `token`. */
  async fail(scope: Scope, req: FailRequest): Promise<FailResult> {
    return fail(this.#admin('fail'), scope, req);
  }
  /** Gives an active job back to waiting or delayed without finishing it. Fenced by `token`. */
  async release(scope: Scope, req: ReleaseRequest): Promise<ReleaseResult> {
    return release(this.#admin('release'), scope, req);
  }
  /**
   * Expires leases that ran out (oldest first, `SKIP LOCKED`): a held lease is given back, any other counts a crash and
   * is requeued or failed. Also deletes the namespace's expired finals tombstones.
   */
  async sweep(scope: Scope, req: SweepRequest): Promise<SweepResult> {
    return sweep({ ...this.#admin('sweep'), maxClaimLimit: this.capabilities.limits.maxClaimLimit }, scope, req);
  }
  /** Moves a waiting, delayed or active job to cancelled and clears its lease; an active job's attempt row is closed. */
  async cancel(scope: Scope, req: CancelRequest): Promise<CancelResult> {
    return cancel(this.#admin('cancel'), scope, req);
  }
  /** Deletes a job that is not active, or a superseded dead letter by its `id#<seq>`; a finalised job leaves a tombstone. */
  async remove(scope: Scope, req: { id: string }): Promise<RemoveResult> {
    return remove(this.#admin('remove'), scope, req);
  }
  /** Edits a waiting or delayed job whose `rev` matches; `seq` is kept. */
  async update(scope: Scope, req: UpdateRequest): Promise<UpdateResult> {
    return update(this.#admin('update'), scope, req);
  }
  /** One job by id, or null; a due delayed job reads as waiting. */
  async get(scope: Scope, id: string): Promise<JobRecord | null> {
    return get(this.#admin('get'), scope, id);
  }
  /** One state's records, paged, by `orderBy` (default `seq`); ties by `seq` in the same direction. With `{ ids }`, the records of those ids that exist, in no promised order. */
  async list(scope: Scope, req: ListRequest | ListByIdsRequest): Promise<JobRecord[]> {
    return list(this.#admin('list'), scope, req);
  }
  /** Jobs per state (due delayed jobs count as waiting); `blocked` is every waiting job while paused. */
  async counts(scope: Scope): Promise<JobCounts> {
    return counts(this.#admin('counts'), scope);
  }
  /** Sets the queue's pause flag; `changed` is false when it already had that value. */
  async setPaused(scope: Scope, paused: boolean): Promise<{ changed: boolean }> {
    return setPaused(this.#admin('setPaused'), scope, paused);
  }
  /** The queue's pause flag. */
  async isPaused(scope: Scope): Promise<boolean> {
    return isPaused(this.#admin('isPaused'), scope);
  }
  /** One page of the jobs changed since `cursor`, each at its latest state, from `updated_at`. Never expires. */
  async changedSince(scope: Scope, req: ChangedSinceRequest): Promise<ChangedSinceResult> {
    return changedSince(this.#admin('changedSince'), scope, req);
  }
  /** Counts, the oldest claimable waiting `runAt` (null while paused), the dead letters and store time, from one statement. */
  async stats(scope: Scope, req: Record<string, never>): Promise<StatsResult> {
    return stats(this.#admin('stats'), scope, req);
  }
  /** One page of a job's attempt records by token (a live id, or a superseded record's `id#<seq>`). */
  async getAttempts(scope: Scope, req: GetAttemptsRequest): Promise<GetAttemptsResult> {
    return getAttempts(this.#admin('getAttempts'), scope, req);
  }
  /** Deletes one page of jobs of one state by age, `retainExpired` or `keepLast`; attempt rows go with them. */
  async clean(scope: Scope, req: CleanRequest): Promise<CleanResult> {
    return clean(this.#admin('clean'), scope, req);
  }
  /** Deletes the queue a page per call; refused while jobs are active unless `force`. Never resets the sequences. */
  async obliterate(scope: Scope, req: ObliterateRequest): Promise<ObliterateResult> {
    return obliterate(this.#admin('obliterate'), scope, req);
  }
  /** Moves failed jobs back to waiting or delayed, by ids or a dead-letter filter; one outcome per job. */
  async redrive(scope: Scope, req: RedriveRequest): Promise<RedriveOutcome[]> {
    return redrive(this.#admin('redrive'), scope, req);
  }
  /** Writes an active job's progress (or batch progress) with store time. Fenced by `token`. */
  async setProgress(scope: Scope, req: SetProgressRequest): Promise<SetProgressResult> {
    return setProgress(this.#admin('setProgress'), scope, req);
  }
  /** Creates or replaces a worker's registry record at store time; a re-register keeps the first `startedAt`. */
  async registerWorker(ns: NamespaceScope, req: RegisterWorkerRequest): Promise<RegisterWorkerResult> {
    return registerWorker(this.#admin('registerWorker'), ns, req);
  }
  /** Refreshes a worker's record at store time; `ok: false` when it is gone. */
  async heartbeatWorker(ns: NamespaceScope, req: HeartbeatWorkerRequest): Promise<{ ok: boolean }> {
    return heartbeatWorker(this.#admin('heartbeatWorker'), ns, req);
  }
  /** Deletes a worker's registry record. */
  async unregisterWorker(ns: NamespaceScope, req: { workerId: string }): Promise<void> {
    return unregisterWorker(this.#admin('unregisterWorker'), ns, req);
  }
  /** The namespace's worker records (only those serving `queue` when given) and store time. */
  async listWorkers(ns: NamespaceScope, req: { queue?: string }): Promise<ListWorkersResult> {
    return listWorkers(this.#admin('listWorkers'), ns, req);
  }
  /** Deletes up to `limit` records not heard from for `staleIntervals` of their own heartbeat interval. */
  async purgeWorkers(ns: NamespaceScope, req: { staleIntervals: number; limit: number }): Promise<{ removed: number }> {
    return purgeWorkers(this.#admin('purgeWorkers'), ns, req);
  }
  /** Creates the namespace's format record, or raises a readable older one to `current`; never lowers it. */
  async ensureNamespaceMeta(ns: NamespaceScope, req: EnsureNamespaceMetaRequest): Promise<EnsureNamespaceMetaResult> {
    return ensureNamespaceMeta(this.#admin('ensureNamespaceMeta'), ns, req);
  }
  /** The namespace's format record, or null when none exists. */
  async getNamespaceMeta(ns: NamespaceScope): Promise<StoreMeta | null> {
    return getNamespaceMeta(this.#admin('getNamespaceMeta'), ns);
  }
  /** Creates (`expectedRev: null`) or replaces (matching `rev`) a schedule; `firstJob` is inserted with it. */
  async putSchedule(scope: Scope, req: PutScheduleRequest): Promise<PutScheduleResult> {
    return putSchedule(this.#schedules('putSchedule'), scope, req);
  }
  /** One schedule by key, or null. */
  async getSchedule(scope: Scope, req: { key: string }): Promise<ScheduleRecord | null> {
    return getSchedule(this.#schedules('getSchedule'), scope, req);
  }
  /** One page of the queue's schedules in key order. */
  async listSchedules(scope: Scope, req: ListSchedulesRequest): Promise<ListSchedulesResult> {
    return listSchedules(this.#schedules('listSchedules'), scope, req);
  }
  /** Deletes a schedule, only at `expectedRev` when given. */
  async deleteSchedule(scope: Scope, req: DeleteScheduleRequest): Promise<DeleteScheduleResult> {
    return deleteSchedule(this.#schedules('deleteSchedule'), scope, req);
  }
  /** Schedules due at store time (not paused or ended), earliest first, and the next due time. */
  async listDueSchedules(scope: Scope, req: { limit: number }): Promise<ListDueSchedulesResult> {
    return listDueSchedules(this.#schedules('listDueSchedules'), scope, req);
  }
  /** Fires one tick: the overlap rules, the job inserts and the schedule write in one transaction. */
  async fireSchedule(scope: Scope, req: FireScheduleRequest | FireScheduleBatchRequest): Promise<FireScheduleResult> {
    return fireSchedule(this.#schedules('fireSchedule'), scope, req);
  }
  #schedules(operation: string): ScheduleContext {
    return { ...this.#admin(operation), maxIdBytes: this.capabilities.limits.maxIdBytes };
  }
  /**
   * Calls `onWake` when a job of the scope may have become claimable (an add, an immediate retry, a release or sweep
   * back to waiting, a redrive, a resume), and once after the listening connection was lost and is back. A hint only:
   * wakes may be spurious, coalesced or lost. Resolves to the unsubscribe.
   */
  async subscribe(scope: Scope, onWake: () => void): Promise<() => Promise<void>> {
    checkScope('subscribe', scope);
    if (typeof onWake !== 'function') throw new StoreRequestError('onWake must be a function', { operation: 'subscribe' });
    this.#ready('subscribe');
    if (this.#opts.listen === false) {
      throw new StoreRequestError('subscribe needs wake-ups, which listen: false turns off', { operation: 'subscribe' });
    }
    this.#listener ??= new Listener(this.#listenConfig(this.#opts.listen));
    return this.#listener.subscribe(channelName(this.#opts.schema, scope.namespace, scope.queue), onWake);
  }

  /**
   * Delivers every record published for the scope, by any store object on the same schema, in commit order per job,
   * over the listening connection `subscribe` uses. `onStatus` hears `{ connected: true, gap: false }` before this
   * resolves, `{ connected: false, gap: true }` when the connection is lost and `{ connected: true, gap: true }` once it
   * is back. Fails with a retryable error while the connection is reconnecting. Resolves to the unsubscribe.
   */
  async subscribeEvents(scope: Scope, handlers: StoreEventHandlers): Promise<() => Promise<void>> {
    checkScope('subscribeEvents', scope);
    if (typeof handlers?.onEvent !== 'function' || typeof handlers.onStatus !== 'function') {
      throw new StoreRequestError('onEvent and onStatus must be functions', { operation: 'subscribeEvents' });
    }
    this.#ready('subscribeEvents');
    if (this.#opts.listen === false) {
      throw new StoreRequestError('subscribeEvents needs the listening connection, which listen: false turns off', { operation: 'subscribeEvents' });
    }
    this.#listener ??= new Listener(this.#listenConfig(this.#opts.listen));
    return this.#listener.subscribeEvents(channelName(this.#opts.schema, scope.namespace, scope.queue), handlers);
  }

  /** Where the listener connects: `listen.connectionString`, else the store's own, else a copy of the given pool's settings. */
  #listenConfig(listen: { connectionString?: string }): pg.ClientConfig {
    const opts = this.#opts;
    const connectionString = listen.connectionString ?? opts.connectionString;
    if (connectionString !== undefined) return listenerConfig({ application_name: opts.applicationName, connectionString });
    const given = (opts.pool as unknown as { options?: pg.ClientConfig }).options ?? {};
    return listenerConfig({ application_name: opts.applicationName, ...given });
  }
}
