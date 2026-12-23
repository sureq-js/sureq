// store contract
import type { JsonValue } from '../serialize/error.js';
import type { StoreCapabilities } from './capabilities.js';
import type { SqlExecutor } from './sql-executor.js';

/**
 * The contract version this core speaks. Typed `number` so a later version is not a type change.
 * @public
 */
export const STORE_CONTRACT_VERSION: number = 1;
/**
 * The inclusive range `[lowest, highest]` of store contract versions this core accepts.
 * @public
 */
export const SUPPORTED_CONTRACT_VERSIONS: readonly [number, number] = Object.freeze([1, 1] as const);

/**
 * The six job states.
 * @public
 */
export type JobState = 'waiting' | 'delayed' | 'active' | 'completed' | 'failed' | 'cancelled';
/**
 * An instant as integer epoch milliseconds, read from the store's clock.
 * @public
 */
export type StoreTime = number;
/**
 * The most UTF-8 bytes of JSON a job's `ext` may take; a store rejects more with `StoreRequestError`.
 * @public
 */
export const EXT_MAX_BYTES = 16_384;
/**
 * Opaque job data, result or error bytes.
 * @public
 */
export type Payload = string | Uint8Array;
/**
 * Where a job lives: one namespace and one queue.
 * @public
 */
export interface Scope {
  /**
  * Isolates apps or environments sharing one backend; set by the queue's `namespace` option.
  * @public
  */
  namespace: string;
  /**
  * The queue name.
  * @public
  */
  queue: string;
}
/**
 * A namespace without a queue, for namespace-wide records.
 * @public
 */
export type NamespaceScope = Pick<Scope, 'namespace'>;

/**
 * The operations core needs from a store.
 *
 * Text: every string a store keeps as text (ids, names, keys, `tags`, `codec` entries, and the keys and strings in
 * `ext`) is refused with `StoreRequestError` when it contains U+0000 or an unpaired surrogate. Payloads are not text
 * and may hold anything.
 *
 * Superseded records: when an add reuses the id of a finished job that no longer holds it, the finished record moves
 * to the history key `id#seq`, and reads (`get`, `list`, `counts`, `claim`) no longer see it; only `getAttempts` reads
 * it by that key. A new job's id never ends in `#` and digits, nor in `#-` and digits. The one exception is a superseded dead letter (a failed
 * record with a `deadLetter` marker): it is a dead letter still. `stats.deadLetters` counts it and `list` with the
 * `deadLetter` filter returns it under its history key; `redrive` by that key answers `duplicate-id` and never moves
 * it over the live job, and the filter form of `redrive` passes it by. Deleting the live job, `keepLast` and `retainExpired`
 * never delete it: only `obliterate`, `remove` by its history key or an age-mode `clean` of `failed` does.
  * @public
 */
export interface Store {
  /**
  * The contract version this store implements; set it to `STORE_CONTRACT_VERSION`.
  * @public
  */
  readonly contractVersion: number;
  /**
  * What the store can do, built with `defineCapabilities` and deeply frozen.
  * @public
  */
  readonly capabilities: StoreCapabilities;
  /**
  * Connect and check the schema. Calls before `open` throw `StoreRequestError`. Only `opts.publish: true` makes this
  * store object publish event records (default `false`; core always passes it); `opts.podId` names the process in the
  * records it does publish. `open` may be called
  * again: the options of the later call apply, and subscriptions made earlier stay live.
  * @public
  */
  open(opts?: StoreOpenOptions): Promise<void>;
  /**
  * Stop serving calls. Calls after `close` throw `StoreRequestError`; closing twice is harmless.
  * @public
  */
  close(): Promise<void>;
  /**
  * The store's current time.
  * @public
  */
  now(): Promise<StoreTime>;
  /**
  * Insert jobs in input order under the duplicate rules. With `atomic: true`, one refused input writes nothing (needs `transactions`).
  * With `transaction` (only sent to a store that declares `externalTransaction`): run every write on that handle inside a
  * savepoint, never commit or roll back the caller's transaction, publish event records and wake-ups inside it, and report
  * every failure with `outcomeUnknown: false`.
  * @public
  */
  add(scope: Scope, jobs: NewJob[], opts?: { atomic?: boolean; transaction?: SqlExecutor }): Promise<AddOutcome[]>;
  /**
  * Atomically lease up to `limit` due jobs to one worker, best first.
  * @public
  */
  claim(scope: Scope, req: ClaimRequest): Promise<ClaimResult>;
  /**
  * Extend a lease if the caller's token still holds it.
  * @public
  */
  renew(scope: Scope, req: RenewRequest): Promise<RenewResult>;
  /**
  * Finish an active job with its result, fenced by its token.
  * @public
  */
  complete(scope: Scope, req: CompleteRequest): Promise<CompleteResult>;
  /**
  * Record a failed attempt: retry later or fail for good, fenced by its token.
  * @public
  */
  fail(scope: Scope, req: FailRequest): Promise<FailResult>;
  /**
  * Give a claimed job back without finishing it, fenced by its token.
  * @public
  */
  release(scope: Scope, req: ReleaseRequest): Promise<ReleaseResult>;
  /**
  * Find expired leases, count a crash, and requeue or fail each job.
  * @public
  */
  sweep(scope: Scope, req: SweepRequest): Promise<SweepResult>;
  /**
  * Cancel a job that has not finished.
  * @public
  */
  cancel(scope: Scope, req: CancelRequest): Promise<CancelResult>;
  /**
  * Delete a job that is not active.
  * @public
  */
  remove(scope: Scope, req: { id: string }): Promise<RemoveResult>;
  /**
  * Edit a waiting or delayed job, guarded by its revision.
  * @public
  */
  update(scope: Scope, req: UpdateRequest): Promise<UpdateResult>;
  /**
  * One job by id, or null.
  * @public
  */
  get(scope: Scope, id: string): Promise<JobRecord | null>;
  /**
  * One page of jobs in one state, or, with `ids` (only for a store that declares `listIds`), the current records of
  * those ids that exist, in any state and in no promised order.
  * @public
  */
  list(scope: Scope, req: ListRequest | ListByIdsRequest): Promise<JobRecord[]>;
  /**
  * Jobs per state, plus `blocked`.
  * @public
  */
  counts(scope: Scope): Promise<JobCounts>;
  /**
  * Set or clear the queue's pause flag; `changed` is false when it already had that value.
  * @public
  */
  setPaused(scope: Scope, paused: boolean): Promise<{ changed: boolean }>;
  /**
  * Read the pause flag. `claim` must honour the same flag.
  * @public
  */
  isPaused(scope: Scope): Promise<boolean>;
  /**
  * Job counts, the oldest waiting job's due time and the dead-letter count in one read; the request is `{}`.
  * @public
  */
  stats(scope: Scope, req: Record<string, never>): Promise<StatsResult>;
  /**
  * One page of a job's attempt records, oldest first.
  * @public
  */
  getAttempts(scope: Scope, req: GetAttemptsRequest): Promise<GetAttemptsResult>;
  /**
   * Delete up to `limit` jobs in one state that match the request, each with its attempt records. A deleted job also takes
   * the superseded records of its id (`id#seq`, left by id reuse) that are not dead letters. `retainExpired` also matches
   * those superseded records by their own `retainUntil` (or, with `olderThanMs`, `finishedAt`), as it does live ones, and
   * counts them in `removed`; the age mode of `failed` matches superseded dead letters the same way. With `keepLast`, the
   * SureQ stores also keep only the newest N of those superseded records, ranked apart from the live jobs; a store may leave
   * that out, and then they go by age or with the live job.
   * @public
   */
  clean(scope: Scope, req: CleanRequest): Promise<CleanResult>;
  /**
  * Delete a queue's jobs, schedules and pause flag in batches of `limit`.
  * @public
  */
  obliterate(scope: Scope, req: ObliterateRequest): Promise<ObliterateResult>;
  /**
  * Move failed jobs back to waiting or delayed.
  * @public
  */
  redrive(scope: Scope, req: RedriveRequest): Promise<RedriveOutcome[]>;
  /**
  * Write an active job's progress, fenced by its token.
  * @public
  */
  setProgress(scope: Scope, req: SetProgressRequest): Promise<SetProgressResult>;
  /**
  * Create or replace a worker's registry record.
  * @public
  */
  registerWorker(ns: NamespaceScope, req: RegisterWorkerRequest): Promise<RegisterWorkerResult>;
  /**
  * Refresh a worker's registry record; `ok: false` when it is gone.
  * @public
  */
  heartbeatWorker(ns: NamespaceScope, req: HeartbeatWorkerRequest): Promise<{ ok: boolean }>;
  /**
  * Delete a worker's registry record.
  * @public
  */
  unregisterWorker(ns: NamespaceScope, req: { workerId: string }): Promise<void>;
  /**
  * Worker registry records, optionally only those serving one queue.
  * @public
  */
  listWorkers(ns: NamespaceScope, req: { queue?: string }): Promise<ListWorkersResult>;
  /**
   * Delete up to `limit` worker records not heard from for `staleIntervals` of their own heartbeat interval: each record
   * by its own `heartbeatIntervalMs`, so a worker that beats slowly is never purged by the pace of a faster one.
   * @public
   */
  purgeWorkers(ns: NamespaceScope, req: { staleIntervals: number; limit: number }): Promise<{ removed: number }>;
  /**
  * Create the namespace's format record or raise its version, refusing a version this pod cannot read.
  * @public
  */
  ensureNamespaceMeta(ns: NamespaceScope, req: EnsureNamespaceMetaRequest): Promise<EnsureNamespaceMetaResult>;
  /**
  * The namespace's format record, or null when none exists.
  * @public
  */
  getNamespaceMeta(ns: NamespaceScope): Promise<StoreMeta | null>;
  /**
  * Create or replace a schedule, guarded by its revision.
  * @public
  */
  putSchedule(scope: Scope, req: PutScheduleRequest): Promise<PutScheduleResult>;
  /**
  * One schedule by key, or null.
  * @public
  */
  getSchedule(scope: Scope, req: { key: string }): Promise<ScheduleRecord | null>;
  /**
  * One page of a queue's schedules in key order.
  * @public
  */
  listSchedules(scope: Scope, req: ListSchedulesRequest): Promise<ListSchedulesResult>;
  /**
  * Delete a schedule, optionally guarded by its revision.
  * @public
  */
  deleteSchedule(scope: Scope, req: DeleteScheduleRequest): Promise<DeleteScheduleResult>;
  /**
  * Unpaused schedules due at the store's time, earliest first: a running one whose `nextRunAt` has passed or that holds
  * queued ticks, and an ended one that still holds queued ticks. `nextDueAt` comes from running schedules only.
  * @public
  */
  listDueSchedules(scope: Scope, req: { limit: number }): Promise<ListDueSchedulesResult>;
  /**
  * Insert a schedule's job for its due tick and advance the schedule in one atomic step.
  * @public
  */
  fireSchedule(scope: Scope, req: FireScheduleRequest | FireScheduleBatchRequest): Promise<FireScheduleResult>;
  /**
  * Optional wake-up channel; resolves to an unsubscribe function.
  * @public
  */
  subscribe?(scope: Scope, onWake: () => void): Promise<() => Promise<void>>;
  /**
  * Optional event channel, declared with the `events` capability; resolves to an unsubscribe function.
  *
  * Delivers every record the store publishes for the scope, from any store object, including its own, after the write
  * commits. A write that does not commit publishes nothing. The records of one job arrive in the order its writes
  * committed; there is no order across jobs. `onStatus({ connected: true, gap: false })` is called once at
  * the start; `{ connected: false, gap: true }` when the channel drops; `{ connected: true, gap: true }` when it is back.
  * Records carry no job data, result, error or snapshot, and correctness never depends on them.
  * @public
  */
  subscribeEvents?(scope: Scope, handlers: StoreEventHandlers): Promise<() => Promise<void>>;
  /**
  * Optional change feed, declared with the `changeFeed` capability.
  *
  * Returns changes of the scope's jobs in change order, at most `req.limit` (1 to 1000). `cursor: null` starts at store now
  * minus `lookbackMs`. A non-null cursor resumes after the last change it covered, moved back by `lookbackMs`. `more` is
  * true when the page was full. A cursor the store can no longer resume from answers `{ expired: true }`. A malformed cursor
  * is a `StoreRequestError`.
  * @public
  */
  changedSince?(scope: Scope, req: ChangedSinceRequest): Promise<ChangedSinceResult>;
}

/**
 * Options of `Store.open`.
 * @public
 */
export interface StoreOpenOptions {
  /**
  * `true` makes the store object publish event records; absent or `false`, it publishes none (default `false`). Core
  * always passes it, from the queue's `events.publish`.
  * @public
  */
  publish?: boolean;
  /**
  * The process name carried in the records the store publishes.
  * @public
  */
  podId?: string;
}

/**
 * What a store reports about one write. `rev` is the record's revision after the write (the queue record's for `setPaused`;
 * for `remove`, the revision before the delete).
 * @public
 */
export type StoreEventOp =
  | 'add' | 'claim' | 'complete' | 'fail' | 'release' | 'sweep' | 'cancel' | 'remove' | 'update' | 'setProgress' | 'setPaused'
  | 'redrive' | 'fireSchedule';

/**
 * One record of the event channel. It names what changed and carries no job data.
 * @public
 */
export interface StoreEvent {
  /**
  * The queue.
  * @public
  */
  queue: string;
  /**
  * The job, when the write was about one job.
  * @public
  */
  jobId?: string;
  /**
  * The write; a later store may send an op this version does not know.
  * @public
  */
  op: StoreEventOp | (string & {});
  /**
  * The state before the write.
  * @public
  */
  from?: JobState;
  /**
  * The state after the write.
  * @public
  */
  to?: JobState;
  /**
  * Why, for ops that have a reason.
  * @public
  */
  reason?: string;
  /**
  * The record's revision after the write (the queue record's for `setPaused`); for `remove`, the revision before the delete.
  * @public
  */
  rev: number;
  /**
  * The attempt number after the write.
  * @public
  */
  attempt?: number;
  /**
  * Store time of the write.
  * @public
  */
  at: StoreTime;
  /**
  * The process that wrote.
  * @public
  */
  podId: string;
  /**
  * The worker that wrote, when it was one.
  * @public
  */
  workerId?: string;
  /**
  * The serialized progress of a `setProgress`, when it fits the channel.
  * @public
  */
  progress?: string;
}

/**
 * Callbacks of `Store.subscribeEvents`.
 * @public
 */
export interface StoreEventHandlers {
  /**
  * A record was published.
  * @public
  */
  onEvent(e: StoreEvent): void;
  /**
  * The channel's state: `{ connected: true, gap: false }` at the start, `{ connected: false, gap: true }` when it drops,
  * `{ connected: true, gap: true }` when it is back.
  * @public
  */
  onStatus(s: { connected: boolean; gap: boolean }): void;
}

/**
 * One job that changed, as `changedSince` reports it.
 * @public
 */
export interface JobChange {
  /**
  * The job.
  * @public
  */
  jobId: string;
  /**
  * Its state after the change.
  * @public
  */
  state: JobState;
  /**
  * Its attempt number.
  * @public
  */
  attempt: number;
  /**
  * Its revision.
  * @public
  */
  rev: number;
  /**
  * Store time of the change.
  * @public
  */
  updatedAt: StoreTime;
}

/**
 * Request of `Store.changedSince`.
 * @public
 */
export interface ChangedSinceRequest {
  /**
  * Where to resume; `null` starts at store now minus `lookbackMs`.
  * @public
  */
  cursor: string | null;
  /**
  * Most changes to return, 1 to 1000.
  * @public
  */
  limit: number;
  /**
  * How far back from the cursor (or from store now) to start, in milliseconds.
  * @public
  */
  lookbackMs: number;
}

/**
 * A page of changes with the cursor to resume from, or `expired` when the store can no longer resume from the cursor.
 * @public
 */
export type ChangedSinceResult =
  | { expired: false; changes: JobChange[]; cursor: string; more: boolean }
  | { expired: true };

/**
 * A stored job as the store returns it.
 * @public
 */
export interface JobRecord {
  /**
  * The record format it was written in.
  * @public
  */
  formatVersion: number;
  /**
  * The namespace it lives in.
  * @public
  */
  namespace: string;
  /**
  * The queue it lives in.
  * @public
  */
  queue: string;
  /**
  * The job id, unique in its scope.
  * @public
  */
  id: string;
  /**
  * The job name, or null for an unnamed job.
  * @public
  */
  name: string | null;
  /**
  * The serialized job data; opaque to the store.
  * @public
  */
  data: Payload;
  /**
  * The data schema version given at add, or null.
  * @public
  */
  dataVersion: number | null;
  /**
  * The job's current state.
  * @public
  */
  state: JobState;
  /**
  * Higher runs first.
  * @public
  */
  priority: number;
  /**
  * Insertion order in the scope: unique, never reused, and negative for a job added with `first: true`.
  * @public
  */
  seq: number;
  /**
  * When the job is due, in store time.
  * @public
  */
  runAt: StoreTime;
  /**
  * Attempts started so far; 0 before the first claim.
  * @public
  */
  attempt: number;
  /**
  * Attempts allowed in total, at least 1.
  * @public
  */
  maxAttempts: number;
  /**
  * How many times its lease expired while running.
  * @public
  */
  crashCount: number;
  /**
  * `held` marks a lease taken for a batch that has not started its handler.
  * @public
  */
  lease: { owner: string; token: number; expiresAt: StoreTime; claimId: string; held?: boolean } | null;
  /**
  * The last fencing token issued to this job; 0 if never claimed. Taken from a counter per scope.
  * @public
  */
  token: number;
  /**
  * The last finishing write (token, kind, resulting state), so a repeat of it answers the same; cleared by the next claim.
  * When the job is deleted, keep it as a tombstone under the id for at least the longest lease a claim gives: core
  * repeats a finishing write until that attempt's lease ends.
  * @public
  */
  lastFinal: { token: number; kind: 'complete' | 'fail' | 'release'; state: JobState; runAt?: StoreTime } | null;
  /**
  * The serialized handler result of a completed job, or null.
  * @public
  */
  result: Payload | null;
  /**
  * The serialized error of the latest failed attempt, or null.
  * @public
  */
  error: Payload | null;
  /**
  * The serialized backoff spec given at add, opaque to the store; null for the queue default.
  * @public
  */
  backoff: Payload | null;
  /**
  * Per-job timeout override given at add, opaque to the store like `backoff`; null when none.
  * @public
  */
  timeout: Payload | null;
  /**
  * The key to pass to outside APIs, stable across attempts.
  * @public
  */
  idempotencyKey: string | null;
  /**
  * The worker of the latest claim, kept after the lease ends.
  * @public
  */
  workerId: string | null;
  /**
  * How long the id stays taken: while `pending` (not finished), or while the record is `retained`.
  * @public
  */
  uniqueWhile: 'pending' | 'retained';
  /**
  * The singleton key given at add, or null.
  * @public
  */
  singletonKey: string | null;
  /**
  * True while this job holds its singleton key (only while waiting or delayed); at most one holder per key.
  * @public
  */
  singletonHeld: boolean;
  /**
  * Revision for optimistic concurrency: starts at 1 and grows by 1 on every change.
  * @public
  */
  rev: number;
  /**
  * When the job was added, in store time.
  * @public
  */
  createdAt: StoreTime;
  /**
  * When it was last claimed, or null.
  * @public
  */
  startedAt: StoreTime | null;
  /**
  * When it completed, failed for good or was cancelled, or null.
  * @public
  */
  finishedAt: StoreTime | null;
  /**
  * Set when the job failed for good and was kept as a dead letter.
  * @public
  */
  deadLetter: DeadLetterInfo | null;
  /**
  * When a finished job may be deleted; null when retention does not apply.
  * @public
  */
  retainUntil: StoreTime | null;
  /**
  * Opaque per-job retention override given at add.
  * @public
  */
  keep: Payload | null;
  /**
  * The job's latest progress, or null.
  * @public
  */
  progress: StoredProgress | null;
  /**
  * Progress of the batch this job ran in.
  * @public
  */
  batchProgress: StoredProgress | null;
  /**
  * How many times the job was redriven.
  * @public
  */
  redriveCount: number;
  /**
  * The error of the last failed attempt, kept across a redrive.
  * @public
  */
  lastError: Payload | null;
  /**
  * How many attempt records were dropped by the per-job cap.
  * @public
  */
  attemptsTruncated: number;
  /**
  * The schedule that inserted this job; null for a plain add.
  * @public
  */
  scheduleKey: string | null;
  /**
  * The schedule tick this job was inserted for.
  * @public
  */
  scheduledFor: StoreTime | null;
  /**
  * Who cancelled the job; null when it was not cancelled. A later release may add values; core sends a new one only to a store that declares a capability for it.
  * @public
  */
  cancelReason: 'user' | null;
  /**
  * Reserved: free-form labels given at add, kept as given; absent reads as null.
  * @public
  */
  tags?: string[] | null;
  /**
  * Reserved: opaque context given at add, kept as given; absent reads as null.
  * @public
  */
  context?: Payload | null;
  /**
  * Reserved: names of the codecs the job was written with, kept as given; absent reads as null.
  * @public
  */
  codec?: string[] | null;
  /**
  * Reserved: opaque metadata given at add, kept as given; absent reads as null.
  * @public
  */
  meta?: Payload | null;
  /**
  * Reserved: a JSON object given at add, kept as given (absent reads as null); at most `EXT_MAX_BYTES` of UTF-8 JSON.
  * @public
  */
  ext?: Record<string, JsonValue> | null;
  /**
  * Reserved: how many schedule ticks were missed before this job, kept as given; absent reads as null.
  * @public
  */
  missedTicks?: number | null;
  /**
  * Reserved: how many times the job was snoozed; 0 until a store counts them; absent reads as 0.
  * @public
  */
  snoozeCount?: number;
}

/**
 * A job to add.
 * @public
 */
export interface NewJob {
  /**
  * The job id; core always sets one (a UUIDv7 when the user gave none).
  * @public
  */
  id: string;
  /**
  * The job name; absent or null for an unnamed job.
  * @public
  */
  name?: string | null;
  /**
  * The serialized job data.
  * @public
  */
  data: Payload;
  /**
  * The data schema version, if the caller set one.
  * @public
  */
  dataVersion?: number | null;
  /**
  * The record format to write the job in.
  * @public
  */
  formatVersion: number;
  /**
  * Higher runs first; default 0.
  * @public
  */
  priority?: number;
  /**
  * Put the job ahead of every other job of the same priority.
  * @public
  */
  first?: boolean;
  /**
  * Delay from store time, in ms; never together with `runAt`.
  * @public
  */
  delayMs?: number;
  /**
  * An absolute due time, in store time; never together with `delayMs`.
  * @public
  */
  runAt?: StoreTime;
  /**
  * Attempts allowed in total, at least 1.
  * @public
  */
  maxAttempts: number;
  /**
  * The serialized backoff spec, opaque to the store.
  * @public
  */
  backoff?: Payload | null;
  /**
  * The serialized per-job timeout, opaque to the store.
  * @public
  */
  timeout?: Payload | null;
  /**
  * The key to pass to outside APIs; the store keeps it as given.
  * @public
  */
  idempotencyKey?: string | null;
  /**
  * How long the id stays taken; default `'pending'`.
  * @public
  */
  uniqueWhile?: 'pending' | 'retained';
  /**
  * What to do when the id or singleton key is taken; default `'ignore'`.
  * @public
  */
  onDuplicate?: 'ignore' | 'replace' | 'reject';
  /**
  * At most one waiting or delayed job per key in the scope.
  * @public
  */
  singletonKey?: string | null;
  /**
  * Fields whose value core took from queue defaults or library fallbacks; `replace` leaves them alone.
  * @public
  */
  defaulted?: ReadonlyArray<'priority' | 'maxAttempts' | 'backoff'>;
  /**
  * Opaque per-job retention override.
  * @public
  */
  keep?: Payload | null;
  /**
  * Reserved: free-form labels given at add, kept as given.
  * @public
  */
  tags?: string[] | null;
  /**
  * Reserved: opaque context given at add, kept as given.
  * @public
  */
  context?: Payload | null;
  /**
  * Reserved: names of the codecs the job was written with, kept as given.
  * @public
  */
  codec?: string[] | null;
  /**
  * Reserved: opaque metadata given at add, kept as given.
  * @public
  */
  meta?: Payload | null;
  /**
  * Reserved: a JSON object given at add, kept as given; at most `EXT_MAX_BYTES` of UTF-8 JSON.
  * @public
  */
  ext?: Record<string, JsonValue> | null;
  /**
  * Reserved: how many schedule ticks were missed before this job, kept as given.
  * @public
  */
  missedTicks?: number | null;
}

/**
 * What happened to one job of an add call.
 * @public
 */
export type AddOutcome =
  | { status: 'added'; job: JobRecord }
  | { status: 'duplicate'; action: 'ignored' | 'replaced' | 'rejected'; by: 'id' | 'singletonKey'; existingState: JobState; job: JobRecord }
  | { status: 'not-applied' };

/**
 * Ask the store for jobs to run.
 * @public
 */
export interface ClaimRequest {
  /**
  * The claiming worker; becomes the lease owner.
  * @public
  */
  workerId: string;
  /**
  * The most jobs to claim, from 1 to `capabilities.limits.maxClaimLimit`.
  * @public
  */
  limit: number;
  /**
  * Lease length, in ms.
  * @public
  */
  leaseMs: number;
  /**
  * Lease length per job name, overriding `leaseMs`.
  * @public
  */
  leaseMsByName?: Record<string, number>;
  /**
  * Only jobs of these names; null matches unnamed jobs. Absent means any.
  * @public
  */
  names?: (string | null)[];
  /**
  * Within one priority, oldest first (`'fifo'`, the default) or newest first.
  * @public
  */
  order?: 'fifo' | 'lifo';
  /**
  * Unique per logical claim. A retry after an unknown outcome reuses it, and the store returns that claim's live jobs.
  * @public
  */
  claimId: string;
  /**
  * Take the leases as held: the handler has not started yet.
  * @public
  */
  hold?: boolean;
  /**
  * The attempt record to open for each claimed job; false writes none.
  * @public
  */
  history?: ClaimHistoryOption;
  /**
  * Skip jobs written in a format newer than this.
  * @public
  */
  maxFormat?: number;
}
/**
 * Jobs claimed, plus the store's time and the next due instant.
 * @public
 */
export interface ClaimResult {
  /**
  * The claimed jobs, in claim order; may be fewer than `limit`.
  * @public
  */
  jobs: JobRecord[];
  /**
  * The store's time.
  * @public
  */
  now: StoreTime;
  /**
  * The earliest due time among delayed jobs, so an idle worker knows how long to sleep; null when none.
  * @public
  */
  nextRunAt: StoreTime | null;
  /**
  * True when nothing was claimed because the queue is paused although due jobs exist; same as
  * `blocked?.reason === 'paused'`. False for a paused queue with nothing due, and on a recovered claim.
  * @public
  */
  paused: boolean;
  /**
  * Present only when nothing was claimed although due jobs exist.
  * @public
  */
  blocked?: ClaimBlocked;
  /**
  * The jobs are an earlier claim with the same `claimId`; nothing new was claimed.
  * @public
  */
  recovered?: true;
}
/**
 * Why a claim returned nothing.
 * @public
 */
export interface ClaimBlocked {
  /**
  * What blocks the claim.
  * @public
  */
  reason: 'paused';
}

/**
 * A write refused because the caller no longer holds the lease.
 * @public
 */
export type FencedRejection = { ok: false; reason: 'superseded' | 'expired' | 'not-active' };

/**
 * Extend a lease.
 * @public
 */
export interface RenewRequest {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
  * The caller's fencing token.
  * @public
  */
  token: number;
  /**
  * New lease length from store time, in ms.
  * @public
  */
  leaseMs: number;
  /**
  * The handler of a held lease has started.
  * @public
  */
  started?: boolean;
  /**
  * The batch the job runs in; only together with `started: true`.
  * @public
  */
  batchId?: string;
}
/**
 * A renewed lease with its new expiry, or a fenced rejection.
 * @public
 */
export type RenewResult = { ok: true; expiresAt: StoreTime; now: StoreTime } | FencedRejection;

/**
 * Finish an active job with its result.
 * @public
 */
export interface CompleteRequest {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
  * The caller's fencing token.
  * @public
  */
  token: number;
  /**
  * The serialized result, or null.
  * @public
  */
  result: Payload | null;
  /**
  * How to close the attempt record; false writes none.
  * @public
  */
  history?: HistoryOption;
  /**
  * Delete the job or set how long it is kept.
  * @public
  */
  retention?: RetentionDirective;
}
/**
 * `ok` with store time (`repeated` for a repeat of the same write), or a fenced rejection.
 * @public
 */
export type CompleteResult = { ok: true; now: StoreTime; repeated?: true } | FencedRejection;

/**
 * Record a failed attempt.
 * @public
 */
export interface FailRequest {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
  * The caller's fencing token.
  * @public
  */
  token: number;
  /**
  * The serialized error of this attempt.
  * @public
  */
  error: Payload;
  /**
  * Retry after this delay; absent fails the job for good.
  * @public
  */
  retryInMs?: number;
  /**
  * How to close the attempt record; false writes none.
  * @public
  */
  history?: HistoryOption;
  /**
  * For a final failure: delete the job or set how long it is kept.
  * @public
  */
  retention?: RetentionDirective;
  /**
  * Keep a final failure as a dead letter; an absent `reason` means `exhausted`.
  * @public
  */
  deadLetter?: false | { reason?: Exclude<DeadLetterReason, 'crashLimit' | 'legacy'>; keepMs?: number };
}
/**
 * The state the job moved to (`delayed` for a retry, `failed` for good), or a fenced rejection.
 * @public
 */
export type FailResult =
  | { ok: true; state: 'delayed' | 'failed'; runAt?: StoreTime; now: StoreTime; repeated?: true }
  | FencedRejection;

/**
 * Give a claimed job back without finishing it.
 * @public
 */
export interface ReleaseRequest {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
  * The caller's fencing token.
  * @public
  */
  token: number;
  /**
  * Absent or 0: back to `waiting` now. Above 0: `delayed` for that long.
  * @public
  */
  delayMs?: number;
  /**
  * True when the attempt should not count, so `attempt` goes back by one.
  * @public
  */
  refundAttempt: boolean;
  /**
  * Whether this attempt's handler started.
  * @public
  */
  handlerStarted: boolean;
  /**
  * Why the job was given back, recorded on the attempt record; only `snooze` adds to the job's `snoozeCount`.
  * @public
  */
  reason?: ReleaseReason;
  /**
  * How to close the attempt record; false writes none.
  * @public
  */
  history?: HistoryOption;
}
/**
 * The state the job moved to and when it is due, or a fenced rejection.
 * @public
 */
export type ReleaseResult =
  | { ok: true; state: 'waiting' | 'delayed'; runAt: StoreTime; now: StoreTime; repeated?: true }
  | FencedRejection;

/**
 * Recover jobs whose lease expired.
 * @public
 */
export interface SweepRequest {
  /**
  * The most jobs to act on, from 1 to `capabilities.limits.maxClaimLimit`.
  * @public
  */
  limit: number;
  /**
  * Fail a job for good once its lease has expired this many times.
  * @public
  */
  maxCrashes: number;
  /**
  * The serialized `StalledJobError` to store when a job is failed because its attempts are used up.
  * @public
  */
  failError: Payload;
  /**
  * The serialized `PoisonPillError` to store when a job reaches `maxCrashes`; wins when both limits are hit.
  * @public
  */
  poisonError: Payload;
  /**
  * How to close the attempt records; false writes none.
  * @public
  */
  history?: HistoryOption;
  /**
  * For jobs the sweep fails: delete them or set how long they are kept.
  * @public
  */
  retention?: RetentionDirective;
  /**
  * Keep jobs failed by the sweep as dead letters; the store picks the reason.
  * @public
  */
  deadLetter?: false | { keepMs?: number };
  /**
  * Skip jobs written in a format newer than this.
  * @public
  */
  maxFormat?: number;
}
/**
 * One job a sweep acted on.
 * @public
 */
export interface SweptJob {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
  * The token of the expired lease.
  * @public
  */
  token: number;
  /**
  * The worker that held the expired lease.
  * @public
  */
  previousOwner: string;
  /**
  * Whether the job was requeued or failed for good.
  * @public
  */
  action: 'requeued' | 'failed';
  /**
  * The job's attempt count after the sweep.
  * @public
  */
  attempt: number;
  /**
  * The job's crash count after the sweep.
  * @public
  */
  crashCount: number;
}
/**
 * What a sweep did.
 * @public
 */
export interface SweepResult {
  /**
  * Every job the sweep acted on.
  * @public
  */
  swept: SweptJob[];
  /**
  * The store's time.
  * @public
  */
  now: StoreTime;
}

/**
 * Cancel a job that has not finished.
 * @public
 */
export interface CancelRequest {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
   * The attempt record of an active job, as on the other writes. Absent (a caller that keeps no history settings, such
   * as a producer): close the job's open attempt record if one exists, apply no cap and insert no record.
   * @public
   */
  history?: HistoryOption;
  /**
  * Delete the job or set how long it is kept.
  * @public
  */
  retention?: RetentionDirective;
}
/**
 * The state the job was cancelled from, or why it could not be.
 * @public
 */
export type CancelResult =
  | { ok: true; previousState: 'waiting' | 'delayed' | 'active' }
  | { ok: false; reason: 'not-found' | 'already-terminal'; state?: JobState };
/**
 * The state the job was removed from, or why it was not.
 * @public
 */
export type RemoveResult =
  | { removed: true; previousState: JobState }
  | { removed: false; reason: 'not-found' | 'active' };

/**
 * Edit a waiting or delayed job, guarded by its revision.
 * @public
 */
export interface UpdateRequest {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
  * The revision the caller read; a different one is a `conflict`.
  * @public
  */
  expectedRev: number;
  /**
  * The fields to change.
  * @public
  */
  patch: { data?: Payload; priority?: number; delayMs?: number; runAt?: StoreTime; dataVersion?: number | null };
}
/**
 * The updated job, or why it was not changed.
 * @public
 */
export type UpdateResult = { ok: true; job: JobRecord } | { ok: false; reason: 'conflict' | 'not-found' | 'not-editable' };

/**
 * The most ids one `list({ ids })` call takes.
 * @public
 */
export const MAX_LIST_IDS = 1000;

/**
 * Read jobs by id: 1 to `MAX_LIST_IDS` distinct ids, and no other field. A store that does not declare `listIds`
 * refuses it.
 * @public
 */
export interface ListByIdsRequest {
  /**
  * The ids to read; those without a job are left out of the answer.
  * @public
  */
  ids: string[];
}

/**
 * Page through jobs in one state.
 * @public
 */
export interface ListRequest {
  /**
  * The state to list.
  * @public
  */
  state: JobState;
  /**
  * Jobs to skip.
  * @public
  */
  offset: number;
  /**
  * The most jobs to return.
  * @public
  */
  limit: number;
  /**
  * `deadLetterAt` requires the `deadLetter` filter; `seq` breaks ties.
  * @public
  */
  orderBy?: 'seq' | 'runAt' | 'startedAt' | 'finishedAt' | 'deadLetterAt';
  /**
  * Sort direction; ties are broken by `seq` in the same direction, so pages are stable.
  * @public
  */
  order: 'asc' | 'desc';
  /**
  * Only dead letters, optionally of one reason and older than `olderThanMs`.
  * @public
  */
  deadLetter?: { reason?: DeadLetterReason; olderThanMs?: number };
  /**
  * Only jobs of this name; null means unnamed.
  * @public
  */
  name?: string | null;
}
/**
 * Jobs per state. A `delayed` job whose `runAt` has passed counts as `waiting`, here and in `stats` and `list`.
 * `blocked` is every waiting job while the queue is paused, and 0 otherwise.
 * @public
 */
export type JobCounts = Record<JobState, number> & { blocked: number };

/**
 * Why a job was given back by a release.
 * @public
 */
export type ReleaseReason = 'shutdown' | 'pause' | 'gate' | 'rate-limit' | 'snooze' | 'data-version';
/**
 * Attempt history on a write: false writes no record; `max` caps records per job; `pausedMs` is the time the attempt spent paused.
 * @public
 */
export type HistoryOption = false | { max?: number; pausedMs?: number };
/**
 * Attempt history on claim, which also names the host of the record it opens.
 * @public
 */
export type ClaimHistoryOption = false | { max?: number; host?: string | null };
/**
 * At finish, delete the job or set `retainUntil` to now plus `retainMs`.
 * @public
 */
export interface RetentionDirective {
  /**
  * Delete the job as it finishes.
  * @public
  */
  discard?: boolean;
  /**
  * Keep the job this long after it finishes, by setting `retainUntil`.
  * @public
  */
  retainMs?: number;
}
/**
 * Why a job became a dead letter. A later release may add values; core sends a new one only to a store that declares a capability for it.
 * @public
 */
export type DeadLetterReason = 'exhausted' | 'unrecoverable' | 'retryRejected' | 'crashLimit' | 'legacy';
/**
 * When and why a job became a dead letter.
 * @public
 */
export interface DeadLetterInfo {
  /**
  * When it became a dead letter, in store time.
  * @public
  */
  at: StoreTime;
  /**
  * Why it became a dead letter.
  * @public
  */
  reason: DeadLetterReason;
}
/**
 * States `clean` can delete from.
 * @public
 */
export type CleanableState = 'completed' | 'failed' | 'cancelled' | 'waiting' | 'delayed';
/**
 * A worker's run state in the registry.
 * @public
 */
export type WorkerStatus = 'running' | 'paused' | 'draining';
/**
 * What a schedule does when its previous job has not finished.
 * @public
 */
export type OverlapPolicy = 'skip' | 'queue' | 'allow';
/**
 * Opaque progress and when it was written.
 * @public
 */
export interface StoredProgress {
  /**
  * The serialized progress.
  * @public
  */
  value: Payload;
  /**
  * When it was written, in store time.
  * @public
  */
  updatedAt: StoreTime;
}

/**
 * Counts, the oldest waiting job's due time and the dead-letter count.
 * @public
 */
export interface StatsResult {
  /**
  * Jobs per state, plus `blocked`.
  * @public
  */
  counts: JobCounts;
  /**
  * The due time of the oldest waiting job, or null when none waits or the queue is paused.
  * @public
  */
  oldestWaitingRunAt: StoreTime | null;
  /**
  * How many dead letters the queue holds.
  * @public
  */
  deadLetters: number;
  /**
  * `deadLetters` split by reason; a reason with none may be left out. Optional: core counts one reason by reading its
  * dead letters from a store without it.
  * @public
  */
  deadLettersByReason?: Partial<Record<DeadLetterReason, number>>;
  /**
  * The store's time.
  * @public
  */
  now: StoreTime;
}

/**
 * How an attempt ended; `running` while it is open. A later release may add values; core sends a new one only to a store that declares a capability for it.
 * @public
 */
export type AttemptOutcome = 'running' | 'completed' | 'failed' | 'crashed' | 'cancelled' | 'released';
/**
 * One attempt record as the store keeps it.
 * @public
 */
export interface StoredAttempt {
  /**
  * The record format it was written in.
  * @public
  */
  formatVersion: number;
  /**
  * The job it belongs to.
  * @public
  */
  jobId: string;
  /**
  * The attempt number, from 1.
  * @public
  */
  attempt: number;
  /**
  * How many times the job had been redriven when this attempt ran.
  * @public
  */
  cycle: number;
  /**
  * The fencing token of this attempt's lease.
  * @public
  */
  token: number;
  /**
  * The worker that ran it.
  * @public
  */
  workerId: string;
  /**
  * The host the worker ran on, or null.
  * @public
  */
  host: string | null;
  /**
  * When it was claimed, in store time.
  * @public
  */
  startedAt: StoreTime;
  /**
  * When it ended, or null while it runs.
  * @public
  */
  finishedAt: StoreTime | null;
  /**
  * How long it ran, or null while it runs.
  * @public
  */
  durationMs: number | null;
  /**
  * How long the job waited after it was due before this claim.
  * @public
  */
  waitMs: number;
  /**
  * The batch it ran in, or null.
  * @public
  */
  batchId: string | null;
  /**
  * How long a batch held it before the handler started, or null.
  * @public
  */
  heldMs: number | null;
  /**
  * How it ended; `running` while it is open.
  * @public
  */
  outcome: AttemptOutcome;
  /**
  * The serialized error of a failed attempt, or null.
  * @public
  */
  error: Payload | null;
  /**
  * What ended it, or null while it runs. A later release may add values; core sends a new one only to a store that declares a capability for it.
  * @public
  */
  endedBy: 'worker' | 'sweeper' | 'cancel' | 'shutdown' | null;
  /**
  * The reason of the release that closed it; null or absent when none.
  * @public
  */
  reason?: ReleaseReason | null;
  /**
  * How long it spent paused; null or absent when the closer did not say.
  * @public
  */
  pausedMs?: number | null;
  /**
  * Claim time, then the time of every successful renew.
  * @public
  */
  lastRenewAt: StoreTime;
}
/**
 * Page through one job's attempt records.
 * @public
 */
export interface GetAttemptsRequest {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
  * The most records to return.
  * @public
  */
  limit?: number;
  /**
  * Where the previous page ended.
  * @public
  */
  cursor?: string;
}
/**
 * One page of attempt records.
 * @public
 */
export interface GetAttemptsResult {
  /**
  * The records, oldest first.
  * @public
  */
  attempts: StoredAttempt[];
  /**
  * How many records the per-job cap dropped.
  * @public
  */
  truncated: number;
  /**
  * Pass it to get the next page; null on the last page.
  * @public
  */
  nextCursor: string | null;
}

/**
 * Delete jobs in one state, oldest first.
 * @public
 */
export interface CleanRequest {
  /**
  * The state to delete from.
  * @public
  */
  state: CleanableState;
  /**
  * Only jobs at least this old (finished jobs by `finishedAt`); with `retainExpired`, the age of a job with no `retainUntil`.
  * @public
  */
  olderThanMs?: number;
  /**
  * Keep the newest N by `finishedAt` then `seq`, never counting a dead letter or a `retained` job; a finished state only.
  * @public
  */
  keepLast?: number;
  /**
   * Only jobs whose `retainUntil` has passed, whatever their name. With `olderThanMs`, also jobs with no `retainUntil`,
   * no `keep`, no dead letter and not `retained` (a previous release finished them), by `finishedAt`, filtered by name.
   * @public
   */
  retainExpired?: boolean;
  /**
  * Only jobs of this name; null means unnamed.
  * @public
  */
  name?: string | null;
  /**
  * Skip jobs of these names (an unnamed job is never skipped).
  * @public
  */
  excludeNames?: string[];
  /**
  * The most jobs to delete in this call.
  * @public
  */
  limit: number;
}
/**
 * What a clean call deleted.
 * @public
 */
export interface CleanResult {
  /**
  * How many jobs were deleted.
  * @public
  */
  removed: number;
  /**
  * More jobs match than this call removed.
  * @public
  */
  remaining: boolean;
}

/**
 * Delete a whole queue; without `force`, active jobs make it throw `QueueNotIdleError`.
 * @public
 */
export interface ObliterateRequest {
  /**
  * Delete even while jobs are active.
  * @public
  */
  force?: boolean;
  /**
  * Records to delete per batch.
  * @public
  */
  limit: number;
}
/**
 * What an obliterate call deleted.
 * @public
 */
export interface ObliterateResult {
  /**
  * How many job records were deleted: the live jobs and the superseded records of reused ids, which go once no live job is left. Every store counts both.
  * @public
  */
  removed: number;
  /**
  * True once nothing of the queue is left.
  * @public
  */
  done: boolean;
}

/**
 * Redrive failed jobs by id or by a dead-letter filter.
 * @public
 */
export type RedriveRequest = (
  /** `ids` must not repeat an id: a repeat is refused with `StoreRequestError`. */
  | { ids: string[]; filter?: never }
  | { filter: { reason?: DeadLetterReason; olderThanMs?: number }; ids?: never }
) & { resetAttempts?: boolean; delayMs?: number; priority?: number; limit: number };
/**
 * What happened to one job of a redrive.
 * @public
 */
export type RedriveOutcome =
  | { id: string; status: 'redriven'; state: 'waiting' | 'delayed'; viaDeadLetter: boolean }
  | { id: string; status: 'skipped'; reason: 'not-failed' | 'not-found' | 'duplicate-id' };

/**
 * Write an active job's progress.
 * @public
 */
export interface SetProgressRequest {
  /**
  * The job.
  * @public
  */
  id: string;
  /**
  * The caller's fencing token.
  * @public
  */
  token: number;
  /**
  * The serialized progress.
  * @public
  */
  progress: Payload;
  /**
  * Write the job's own `progress` (the default) or its `batchProgress`.
  * @public
  */
  field?: 'progress' | 'batchProgress';
  /**
  * `false` writes without publishing an event (default `true`).
  * @public
  */
  publish?: boolean;
}
/**
 * `ok` with store time, or a fenced rejection.
 * @public
 */
export type SetProgressResult = { ok: true; now: StoreTime } | FencedRejection;

/**
 * A worker's registry record as the worker writes it.
 * @public
 */
export interface RegisterWorkerRequest {
  /**
  * The worker's id.
  * @public
  */
  workerId: string;
  /**
  * The queues it serves.
  * @public
  */
  queues: string[];
  /**
  * The job names it handles; null matches unnamed jobs. Absent means any.
  * @public
  */
  names?: (string | null)[];
  /**
  * Its concurrency.
  * @public
  */
  concurrency: number;
  /**
  * The SureQ version it runs.
  * @public
  */
  sureqVersion: string;
  /**
  * The job format version the worker writes.
  * @public
  */
  formatVersion: number;
  /**
  * How often it heartbeats, in ms; staleness is judged by this.
  * @public
  */
  heartbeatIntervalMs: number;
  /**
  * The host it runs on.
  * @public
  */
  host: string;
  /**
  * Its process id, or null where there is none.
  * @public
  */
  pid: number | null;
  /**
  * Free-form labels from the worker's options.
  * @public
  */
  labels: Record<string, string>;
  /**
  * Whether the worker's queue runs a scheduler on that pod.
  * @public
  */
  scheduler: boolean;
}
/**
 * The registered worker's start time.
 * @public
 */
export interface RegisterWorkerResult {
  /**
  * When the record was created, in store time.
  * @public
  */
  startedAt: StoreTime;
  /**
  * The store's time.
  * @public
  */
  now: StoreTime;
}
/**
 * A worker's registry record as the store returns it.
 * @public
 */
export interface WorkerRecord extends Omit<RegisterWorkerRequest, 'names'> {
  /**
  * The job names it handles, or null for any.
  * @public
  */
  names: (string | null)[] | null;
  /**
  * Jobs it was running at its last heartbeat.
  * @public
  */
  activeJobs: number;
  /**
  * Its run state at its last heartbeat.
  * @public
  */
  status: WorkerStatus;
  /**
  * When it registered, in store time.
  * @public
  */
  startedAt: StoreTime;
  /**
  * When it last heartbeat, in store time.
  * @public
  */
  lastHeartbeatAt: StoreTime;
}
/**
 * What a worker reports on each heartbeat.
 * @public
 */
export interface HeartbeatWorkerRequest {
  /**
  * The worker's id.
  * @public
  */
  workerId: string;
  /**
  * Jobs it is running now.
  * @public
  */
  activeJobs: number;
  /**
  * Its concurrency.
  * @public
  */
  concurrency: number;
  /**
  * Its run state.
  * @public
  */
  status: WorkerStatus;
  /**
  * Whether its queue runs a scheduler on that pod.
  * @public
  */
  scheduler: boolean;
}
/**
 * Worker records and the store's time, to judge staleness.
 * @public
 */
export interface ListWorkersResult {
  /**
  * The worker records.
  * @public
  */
  workers: WorkerRecord[];
  /**
  * The store's time.
  * @public
  */
  now: StoreTime;
}

/**
 * The format versions this pod writes and reads.
 * @public
 */
export interface EnsureNamespaceMetaRequest {
  /**
  * The format this pod writes.
  * @public
  */
  current: number;
  /**
  * The oldest format this pod reads.
  * @public
  */
  minReadable: number;
  /**
  * The newest format this pod reads.
  * @public
  */
  maxReadable: number;
  /**
  * This pod's SureQ version, recorded on the record.
  * @public
  */
  sureqVersion: string;
}
/**
 * The namespace's format after the call.
 * @public
 */
export interface EnsureNamespaceMetaResult {
  /**
  * The namespace's format now.
  * @public
  */
  formatVersion: number;
  /**
  * True when this call created the record.
  * @public
  */
  created: boolean;
  /**
  * True when this call raised its version.
  * @public
  */
  raised: boolean;
}
/**
 * A namespace's format record.
 * @public
 */
export interface StoreMeta {
  /**
  * The format the namespace is at.
  * @public
  */
  formatVersion: number;
  /**
  * The SureQ version that created the record.
  * @public
  */
  createdBy: string;
  /**
  * The SureQ version that last raised the format.
  * @public
  */
  lastRaisedBy: string;
  /**
  * When it last changed, in store time.
  * @public
  */
  updatedAt: StoreTime;
}

/**
 * A stored schedule; the store never reads `template.data` or `template.opts`.
 * @public
 */
export interface ScheduleRecord {
  /**
  * The record format it was written in.
  * @public
  */
  formatVersion: number;
  /**
  * The namespace it lives in.
  * @public
  */
  namespace: string;
  /**
  * The queue it fires into.
  * @public
  */
  queue: string;
  /**
  * The schedule key, unique in its queue.
  * @public
  */
  key: string;
  /**
  * A cron expression or a fixed interval.
  * @public
  */
  kind: 'cron' | 'every';
  /**
  * The cron expression, for `kind: 'cron'`.
  * @public
  */
  cron?: string;
  /**
  * The IANA time zone for `cron`.
  * @public
  */
  tz?: string;
  /**
  * The interval in ms, for `kind: 'every'`.
  * @public
  */
  everyMs?: number;
  /**
  * The origin of the interval grid, in store time.
  * @public
  */
  anchorAt?: StoreTime;
  /**
  * The job each tick inserts. The store never reads its `data` or `opts`.
  * @public
  */
  template: { name: string | null; data: Payload; opts: Record<string, unknown> };
  /**
  * What to do when the previous job has not finished.
  * @public
  */
  overlap: OverlapPolicy;
  /**
  * The most ticks kept waiting under the `queue` overlap policy.
  * @public
  */
  maxQueued: number;
  /**
  * Whether the schedule is paused.
  * @public
  */
  paused: boolean;
  /**
  * The next tick, in store time.
  * @public
  */
  nextRunAt: StoreTime;
  /**
  * The tick time of the last tick that produced a job, or null.
  * @public
  */
  lastFiredFor: StoreTime | null;
  /**
  * The id of the last job it inserted, or null.
  * @public
  */
  lastJobId: string | null;
  /**
  * Ticks waiting to fire under the `queue` overlap policy.
  * @public
  */
  queuedTicks: StoreTime[];
  /**
  * How many jobs its fires asked for; a job ignored because its id already existed still counts.
  * @public
  */
  runCount: number;
  /**
  * A hash of the timing, template and overlap, to tell whether a re-upsert changes anything.
  * @public
  */
  definitionHash: string;
  /**
  * The `version` given with the definition; 0 when unversioned.
  * @public
  */
  definitionVersion: number;
  /**
  * Revision for optimistic concurrency, growing by 1 on every write.
  * @public
  */
  rev: number;
  /**
  * When it was created, in store time.
  * @public
  */
  createdAt: StoreTime;
  /**
  * When it last changed, in store time.
  * @public
  */
  updatedAt: StoreTime;
  /**
  * What to do with ticks missed while nothing fired. Kept as given; a missing value reads as null.
  * @public
  */
  missed?: 'skip' | 'runOnce' | 'catchUp' | null;
  /**
  * How late a tick may fire, in ms. Kept as given; a missing value reads as null.
  * @public
  */
  toleranceMs?: number | null;
  /**
  * Limits on catching up missed ticks: at most `max` ticks, none older than `windowMs`. Kept as given; a missing value reads as null.
  * @public
  */
  catchUp?: { max?: number; windowMs?: number } | null;
  /**
  * No tick fires before this, in store time. Kept as given; a missing value reads as null.
  * @public
  */
  startAt?: StoreTime | null;
  /**
  * No tick fires after this, in store time. Kept as given; a missing value reads as null.
  * @public
  */
  endAt?: StoreTime | null;
  /**
  * The most jobs it may insert. Kept as given; a missing value reads as null.
  * @public
  */
  limit?: number | null;
  /**
  * Why it ended, set by a fire that stores no next tick; an ended schedule never fires a tick again, only the ticks it
  * queued before it ended, in backlog mode. A missing value reads as null.
  * @public
  */
  endedReason?: 'endAt' | 'limit' | null;
  /**
  * Free-form JSON the store keeps and returns unchanged. A missing value reads as null.
  * @public
  */
  ext?: Record<string, JsonValue> | null;
}
/**
 * A schedule to write; the store fills scope, revision and timestamps.
 * @public
 */
export type NewSchedule = Omit<ScheduleRecord, 'namespace' | 'queue' | 'rev' | 'createdAt' | 'updatedAt'>;
/**
 * Write a schedule; `expectedRev: null` means it must not exist yet.
 * @public
 */
export interface PutScheduleRequest {
  /**
  * The schedule to write.
  * @public
  */
  schedule: NewSchedule;
  /**
  * The revision the caller read, or null to create a new schedule.
  * @public
  */
  expectedRev: number | null;
  /**
  * A job to insert with the record, in the same step; only with `expectedRev: null`.
  * @public
  */
  firstJob?: NewJob;
}
/**
 * The written schedule, or why it was not written.
 * @public
 */
export type PutScheduleResult = { ok: true; schedule: ScheduleRecord } | { ok: false; reason: 'conflict' | 'exists' };
/**
 * Page through a queue's schedules.
 * @public
 */
export interface ListSchedulesRequest {
  /**
  * Where the previous page ended.
  * @public
  */
  cursor?: string;
  /**
  * The most schedules to return.
  * @public
  */
  limit: number;
}
/**
 * One page of schedules, in key order.
 * @public
 */
export interface ListSchedulesResult {
  /**
  * The schedules.
  * @public
  */
  schedules: ScheduleRecord[];
  /**
  * Pass it to get the next page; null on the last page.
  * @public
  */
  nextCursor: string | null;
}
/**
 * Delete a schedule.
 * @public
 */
export interface DeleteScheduleRequest {
  /**
  * The schedule key.
  * @public
  */
  key: string;
  /**
  * Delete only at this revision; absent deletes whatever is there.
  * @public
  */
  expectedRev?: number;
}
/**
 * Whether the schedule was deleted, and why not.
 * @public
 */
export type DeleteScheduleResult = { deleted: true } | { deleted: false; reason: 'not-found' | 'conflict' };
/**
 * Schedules due now and the next due time.
 * @public
 */
export interface ListDueSchedulesResult {
  /**
  * The store's time.
  * @public
  */
  now: StoreTime;
  /**
  * Unpaused schedules due now, earliest first.
  * @public
  */
  due: ScheduleRecord[];
  /**
  * When the next schedule falls due, or null.
  * @public
  */
  nextDueAt: StoreTime | null;
}
/**
 * Fire one schedule tick; `nextRunAt` only in tick mode, and `job.id` is `sched:<key>:<scheduledFor>`.
 * @public
 */
export interface FireScheduleRequest {
  /**
  * The schedule key.
  * @public
  */
  key: string;
  /**
  * The revision the caller read; a different one is a `conflict`.
  * @public
  */
  expectedRev: number;
  /**
  * `'tick'` fires the due tick and moves `nextRunAt` on; `'backlog'` fires a tick queued under the `queue` overlap policy.
  * @public
  */
  mode: 'tick' | 'backlog';
  /**
  * The next tick to store, in tick mode.
  * @public
  */
  nextRunAt?: StoreTime;
  /**
  * The job to insert.
  * @public
  */
  job: NewJob;
}
/**
 * Fire one schedule tick with any number of jobs; `[]` only moves the schedule on. `nextRunAt: null` ends the schedule.
 * @public
 */
export interface FireScheduleBatchRequest {
  /**
  * The schedule key.
  * @public
  */
  key: string;
  /**
  * The revision the caller read; a different one is a `conflict`.
  * @public
  */
  expectedRev: number;
  /**
  * `'tick'` fires the due tick and moves `nextRunAt` on; `'backlog'` fires a tick queued under the `queue` overlap policy.
  * @public
  */
  mode: 'tick' | 'backlog';
  /**
  * The jobs to insert, all or nothing and each ignored on a duplicate id; empty only moves the schedule on.
  * @public
  */
  jobs: NewJob[];
  /**
  * Skip the overlap check for this fire.
  * @public
  */
  bypassOverlap?: boolean;
  /**
  * The next tick to store, in tick mode; null ends the schedule whatever the overlap policy does with the tick: a skipped
  * tick is dropped, and a queued one goes into `queuedTicks` and fires later in backlog mode. After that a tick fire is
  * `gone`, and so is a backlog fire once no queued tick is left.
  * @public
  */
  nextRunAt?: StoreTime | null;
  /**
  * Why the schedule ends; sent when `nextRunAt` is null, and only then.
  * @public
  */
  endedReason?: 'endAt' | 'limit';
}
/**
 * What a fire did; `jobIds` lists every job a batch fire inserted or found (`jobId` is the first), and current stores always write it.
 * @public
 */
export type FireScheduleResult =
  | { outcome: 'fired'; jobId: string; jobIds?: string[]; schedule: ScheduleRecord }
  | { outcome: 'advanced'; schedule: ScheduleRecord }
  | { outcome: 'skipped'; reason: 'overlap' | 'backlog-full'; schedule: ScheduleRecord }
  | { outcome: 'queued'; schedule: ScheduleRecord }
  | { outcome: 'busy' }
  | { outcome: 'conflict' }
  | { outcome: 'early' }
  | { outcome: 'gone' }
  | { outcome: 'paused' };
