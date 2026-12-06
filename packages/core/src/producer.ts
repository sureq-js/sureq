import { hubFor } from './events/cluster-hub.js';
import { QueueBase } from './queue/base.js';
import { resolveProducerOptions, type ProducerOptions } from './queue/options.js';

/**
 * The events a producer emits: its adds and filter rejections, its admin calls, its schedule management and the store
 * connection. Worker, sweeper, scheduler and pause events belong to a queue that runs jobs, as does `cancelled`.
 */
export type ProducerEvent =
  | 'added' | 'duplicate' | 'rejected' | 'error' | 'redriven' | 'cleaned' | 'obliterated' | 'storeDisconnected' | 'storeReconnected'
  | 'schedulePaused' | 'scheduleResumed' | 'scheduleDeleted';

/**
 * The add side of a queue for processes that never run jobs (an API server, a Lambda): add, read, control, schedule
 * management and admin calls on a shared store, with no worker, sweeper, scheduler, registry heartbeat, alerts or timer.
 * `close()` only marks it closed; the store it was given stays open.
 */
export class Producer<D = unknown, R = unknown> extends QueueBase<D, R, ProducerEvent> {
  constructor(name: string, opts: ProducerOptions<D>) {
    const resolved = resolveProducerOptions(name, opts);
    super(name, resolved, opts.store, false, 'producer');
    Object.freeze(this.hooks);
    // Only an interval its caller gave: the default must not override a later queue's explicit one.
    if (opts.events?.pollIntervalMs !== undefined) hubFor(this.shared.client, this.shared.scope).configure(resolved.events.pollIntervalMs);
    if (opts.namespace === undefined) {
      this.shared.logger.info(`producer "${name}" uses the default namespace "default"`, { queue: name, namespace: 'default' });
    }
  }
}

export type {
  ProducerOptions, QueueOptions, TimeoutOptions, JobDefaults, MetricsOptions, ProcessSignal, EventsOptions, ReconnectOptions, SchedulerOptions, ShutdownOptions,
} from './queue/options.js';
export type { QueueBase } from './queue/base.js';
export type { AddResult, BulkOutcome, DuplicateInfo, JobCancelResult, QueueClient } from './queue/base.js';
export { SureQError, isSureQError, errorCatalogue } from './errors/base.js';
export type { SureQErrorJSON, SureQErrorClass } from './errors/base.js';
export {
  InvalidOptionError, SerializationError, DeserializationError, PayloadTooLargeError, ResultTooLargeError, InvalidJobStateError, QueueClosedError,
  WorkerClosedError, UnrecoverableError, BackoffStrategyError, RetryIfError, StoreError, StoreUnavailableError, isStoreError, ListenerError,
  StoreFormatError, DuplicateHandlerError, BulkAddError, InternalError, StoreRequestError, StoreContractVersionError, StoreNotReadyError,
  CapabilityError, InvalidTransactionError, LeaseLostError, JobTimeoutError, JobCancelledError, JobFailedError, FinishedTimeoutError, ShutdownError, StalledJobError, PoisonPillError, DuplicateJobError,
  MergeConflictError, InvalidMergeResultError, JobNotFoundError, JobRejectedError, FilterError, AlreadySettledError, BatchResultMismatchError,
  ScheduleNotFoundError, ScheduleConflictError, QueueObliteratingError, QueueNotIdleError,
  UnsupportedRuntimeError, StoreVersionError, MigrationChecksumError, MigrationLockTimeoutError,
} from './errors/catalog.js';
export type { ConfigIssue, ConfigIssueCode, Issue, StoreErrorOptions, FormatReason, RecordKind } from './errors/catalog.js';
export { serializeError, deserializeError } from './serialize/error.js';
export type { SerializedError, JsonValue, SerializeOptions } from './serialize/error.js';
export type { Jsonify } from './serialize/jsonify.js';
export { describeMetrics } from './metrics/catalogue.js';
export type { MetricDescriptor, MetricSample, MetricType, MetricUnit, MetricsSnapshot } from './metrics/catalogue.js';
export type { Duration } from './util/duration.js';
export type { Job, JobLease, FinishedOptions } from './job/job.js';
export type { JobEvent, JobEventName } from './job/watchers.js';
export type { JobState } from './job/states.js';
export type { JobProgress, ProgressObject } from './job/progress.js';
export type { AttemptPage, AttemptRecord } from './history/attempts.js';
export type { RedriveOptions, RedriveSummary } from './admin/redrive.js';
export type { AddJobOptions, AddOptions, AddTiming, BulkOptions, DuplicateRule } from './queue/options.js';
export type { Keep, JobKeep, RetentionOptions, RetentionPolicies } from './retention/policy.js';
export type { FilterContext, FilterFn, FilterVerdict } from './queue/filter.js';
export type { BackoffFn, BackoffSpec, StoredBackoff, Jitter } from './retry/backoff.js';
export type { QueueEvents, ErrorEvent, ErrorSource, FailureReason, Unsubscribe, EventOrigin } from './events/types.js';
export type { AlertEvent, AlertRules, AlertType } from './metrics/alerts.js';
export type { PauseEvent, PauseScope } from './queue/pause.js';
export type { WorkerState } from './worker/lifecycle.js';
export type { HealthReport, HealthWarning } from './health/health.js';
export type { WorkerInfo } from './registry/info.js';
export type { ConnectionState } from './store/client.js';
export type { Logger, LogLevel, LogFields } from './logger/logger.js';
export type { ScheduleTiming } from './scheduler/timing.js';
export type { Schedule, ScheduleDefinition, ScheduleTemplate, UpsertResult } from './scheduler/schedules.js';
export type { FormatSupport } from './format/support.js';
export type { StoreCapabilities } from './store/capabilities.js';
export type { SqlExecutor } from './store/sql-executor.js';
export type {
  Store, Scope, StoreTime, Payload, JobRecord, NewJob, AddOutcome, JobCounts, DeadLetterReason, DeadLetterInfo, CleanableState,
  RedriveOutcome, StatsResult, ScheduleRecord, OverlapPolicy, WorkerStatus, NamespaceScope, StoreMeta, StoredProgress, AttemptOutcome,
  ClaimRequest, ClaimResult, RenewRequest, RenewResult, CompleteRequest, CompleteResult, FailRequest, FailResult, ReleaseRequest,
  ReleaseResult, SweepRequest, SweepResult, CancelRequest, CancelResult, RemoveResult, UpdateRequest, UpdateResult, ListRequest, ListByIdsRequest,
  GetAttemptsRequest, GetAttemptsResult, CleanRequest, CleanResult, ObliterateRequest, ObliterateResult, RedriveRequest,
  SetProgressRequest, SetProgressResult, RegisterWorkerRequest, RegisterWorkerResult, HeartbeatWorkerRequest, ListWorkersResult,
  EnsureNamespaceMetaRequest, EnsureNamespaceMetaResult, PutScheduleRequest, PutScheduleResult, ListSchedulesRequest,
  ListSchedulesResult, DeleteScheduleRequest, DeleteScheduleResult, ListDueSchedulesResult, FireScheduleRequest, FireScheduleBatchRequest, FireScheduleResult,
  ClaimBlocked, ClaimHistoryOption, FencedRejection, HistoryOption, ReleaseReason, NewSchedule, RetentionDirective, StoredAttempt, SweptJob, WorkerRecord,
  StoreOpenOptions, StoreEventOp, StoreEvent, StoreEventHandlers, JobChange, ChangedSinceRequest, ChangedSinceResult,
} from './store/contract.js';
