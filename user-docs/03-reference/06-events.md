# Events

Queues, workers and producers emit events. Listen with `on`, `once` and `off`.

```ts
const stop = queue.on('failed', ({ job, reason, error }) => console.log(job.id, reason, error.message))
worker.once('closed', () => console.log('worker stopped'))
stop()
```

- `on` and `once` return an `Unsubscribe`: `() => void`.
- Listeners run in the order they were added. A listener may be `async`, and may return any value, which is ignored, so `({ job }) => ids.push(job.id)` is fine.
- A listener that throws or rejects never breaks SureQ. Its failure is reported as an `error` event with `source: 'listener'`. A failing `error` listener is only logged.
- An `error` event with no listener is logged. Always listen for `error`.
- `J` below is the job snapshot, a [`Job<D, R>`](07-job-and-context.md#job), and `R` is the result type. The `completed` event's `result` is `Jsonify<R>`: the result as read back from JSON (a `Date` as its ISO string).

## Who emits what

| Event | Queue | Worker | Producer |
|---|---|---|---|
| `added` | yes | | yes |
| `duplicate` | yes | | yes |
| `rejected` | yes | | yes |
| `active` | yes | yes | |
| `progress` | yes | yes | |
| `completed` | yes | yes | |
| `retrying` | yes | yes | |
| `failed` | yes | yes | |
| `deadLettered` | yes | yes | |
| `leaseLost` | yes | yes | |
| `stalled` | yes | | |
| `drained` | yes | yes | |
| `cancelled` | yes | | |
| `redriven` | yes | | yes |
| `cleaned` | yes | | yes |
| `obliterated` | yes | | yes |
| `paused` | yes | yes | |
| `resumed` | yes | yes | |
| `closing` | yes | yes | |
| `closed` | yes | yes | |
| `error` | yes | yes | yes |
| `storeDisconnected` | yes | | yes |
| `storeReconnected` | yes | | yes |
| `degraded` | yes | | |
| `versionSkew` | yes | | |
| `alert` | yes | | |
| `scheduleFired` | yes | | |
| `scheduleSkipped` | yes | | |
| `scheduleQueued` | yes | | |
| `schedulePaused` | yes | | yes |
| `scheduleResumed` | yes | | yes |
| `scheduleDeleted` | yes | | yes |

A queue passes on these events of its workers: `active`, `progress`, `completed`, `retrying`, `failed`, `deadLettered`, `leaseLost`, `drained` and `error`. So `queue.on('completed', ...)` hears every worker of that queue object. `paused`, `resumed`, `closing` and `closed` are emitted by the queue and the worker each for their own change.

The event name types are `keyof QueueEvents` for a queue, `keyof WorkerEvents` for a worker and `ProducerEvent` for a producer.

## Adding

| Event | Payload | When |
|---|---|---|
| `added` | `{ job: J; origin? }` | A new job was stored. |
| `duplicate` | `{ id: string; action: 'ignored' \| 'replaced' \| 'merged' \| 'rejected'; existingState: JobState; by: 'id' \| 'singletonKey'; origin? }` | An add met a job holding its id or singleton key. `id` is that job's id. |
| `rejected` | `{ id: string \| null; reason: string; reasonCode?: string; operation: 'add' \| 'replace' \| 'merge' \| 'schedule'; origin? }` | The queue `filter` refused an add. Nothing was stored. `id` is `null` when SureQ would have made the id. |

```ts
queue.on('added', ({ job }) => console.log('added', job.id))
queue.on('duplicate', ({ id, action, by }) => console.log(id, action, by))
queue.on('rejected', ({ reason, reasonCode }) => console.log(reason, reasonCode))
```

## Running

| Event | Payload | When |
|---|---|---|
| `active` | `{ job: J; workerId: string; origin? }` | A handler started on the job. In a batch, once per job when the handler starts. |
| `progress` | `{ job: J; progress: JobProgress; origin? }` | A `ctx.progress` value was stored. At most once per `progressInterval` per job. |
| `completed` | `{ job: J; result: Jsonify<R>; durationMs: number; removed?: boolean; origin? }` | The job completed. `removed: true` when retention deleted it at once (`resultGrace: 0`). |
| `retrying` | `{ job: J; error: SerializedError; delayMs: number; runAt: number; origin? }` | The attempt failed and the job will run again at `runAt` (store time). |
| `failed` | `{ job: J; error: SerializedError; reason: FailureReason; removed?: boolean; origin? }` | The job failed for good. `reason` is `'attempts-exhausted'`, `'unrecoverable'` or `'not-retryable'`. |
| `deadLettered` | `{ job: J; reason: DeadLetterReason; origin? }` | The failed job was kept as a dead letter. Right after its `failed` event. |
| `leaseLost` | `{ job: J; token: number; reason: 'expired' \| 'superseded' \| 'not-active'; origin? }` | The worker lost the job's lease. Its outcome is thrown away; it is not reported as `failed`. |
| `stalled` | `{ job: J; previousWorkerId: string; crashCount: number; action: 'requeued' \| 'failed'; origin? }` | The sweeper found an expired lease and put the job back, or failed it when no attempts or crashes were left. |
| `drained` | `{ queue: string; origin? }` | No job is left waiting, delayed or running. |

```ts
queue.on('active', ({ job, workerId }) => console.log(job.id, 'on', workerId))
queue.on('progress', ({ job, progress }) => console.log(job.id, progress))
queue.on('completed', ({ job, result, durationMs }) => console.log(job.id, result, durationMs))
queue.on('retrying', ({ job, delayMs }) => console.log(job.id, 'retry in', delayMs))
queue.on('failed', ({ job, reason }) => console.log(job.id, reason))
queue.on('deadLettered', ({ job, reason }) => console.log(job.id, reason))
queue.on('leaseLost', ({ job, reason }) => console.log(job.id, reason))
queue.on('stalled', ({ job, action, crashCount }) => console.log(job.id, action, crashCount))
queue.on('drained', ({ queue: name }) => console.log(name, 'is empty'))
```

`DeadLetterReason` is `'exhausted' | 'unrecoverable' | 'retryRejected' | 'crashLimit' | 'legacy'`. See [Admin](14-admin.md).

A `retrying`, `completed` or `failed` event can go missing when the store wrote the outcome but its answer was lost and the job moved on before the worker could confirm it. The stored job is still correct.

## Managing jobs

| Event | Payload | When |
|---|---|---|
| `cancelled` | `{ job: J; previousState: 'waiting' \| 'delayed' \| 'active'; origin? }` | This queue object's `cancel` cancelled the job. |
| `redriven` | `{ id: string; state: 'waiting' \| 'delayed'; viaDeadLetter: boolean; origin? }` | This object moved a failed job back. `viaDeadLetter` is `false` for a plain failed job. |
| `cleaned` | `{ state: CleanableState; removed: number; origin? }` | This object's `clean` removed jobs. Once per call that removed any. |
| `obliterated` | `{ removed: number; origin? }` | This object's `obliterate` finished. |

```ts
queue.on('cancelled', ({ job, previousState }) => console.log(job.id, previousState))
queue.on('redriven', ({ id, state }) => console.log(id, state))
queue.on('cleaned', ({ state, removed }) => console.log(state, removed))
queue.on('obliterated', ({ removed }) => console.log(removed))
```

`CleanableState` is `'completed' | 'failed' | 'cancelled' | 'waiting' | 'delayed'`.

## Pause and close

| Event | Payload | When |
|---|---|---|
| `paused` | `PauseEvent` | The queue (scope `'global'`) or the worker (scope `'local'`) was paused. Once per change. |
| `resumed` | `PauseEvent` | The same, for a resume. |
| `closing` | `{ queue: string; workerId?: string }` | `close()` began. A worker's payload has its `workerId`. |
| `closed` | `{ queue: string; workerId?: string }` | `close()` finished. |

```ts
queue.on('paused', ({ scope, source }) => console.log('paused', scope, source))
queue.on('resumed', ({ scope }) => console.log('resumed', scope))
worker.on('closing', ({ workerId }) => console.log(workerId, 'closing'))
worker.on('closed', ({ workerId }) => console.log(workerId, 'closed'))
```

`PauseEvent`:

| Field | Type | Meaning |
|---|---|---|
| `scope` | `PauseScope` | `'local'`: this worker only. `'global'`: the whole queue. |
| `queue` | `string` | The queue name. |
| `workerId` | `string`, optional | Set on a worker's events. |
| `source` | `'self' \| 'observed'` | `'self'` for this pod's own call; `'observed'` when it learned the change from the store. |
| `at` | `number` | Wall-clock ms when emitted. |

A global change also fires on each worker of the queue object. Other pods see it from their claims, up to one `pollMax` later.

## Store and pods

| Event | Payload | When |
|---|---|---|
| `error` | `ErrorEvent` | A problem that is not a job failure, such as a store error or a failing listener. |
| `storeDisconnected` | `{ error: Error }` | The store became unreachable. Once per outage, on every queue sharing the store object. |
| `storeReconnected` | `{ downForMs: number; attempts: number }` | A probe reached the store again. |
| `degraded` | `{ error: StoreFormatError }` | The store moved to a format this pod cannot read. The pod stops claiming and sweeping and lets its active jobs finish. |
| `versionSkew` | `{ workers: { workerId: string; sureqVersion: string }[] }` | Live workers run a release that is not next to this pod's. A warning only. |
| `alert` | `AlertEvent` | One of this pod's alert rules started firing or resolved. See [Health and metrics](11-health-and-metrics.md). |

```ts
queue.on('error', ({ error, source, context }) => console.error(source, context.operation, error.code))
queue.on('storeDisconnected', ({ error }) => console.warn('store down', error.message))
queue.on('storeReconnected', ({ downForMs, attempts }) => console.info('store back', downForMs, attempts))
queue.on('degraded', ({ error }) => console.warn(error.code))
queue.on('versionSkew', ({ workers }) => console.warn(workers))
queue.on('alert', ({ type, status, value, threshold }) => console.warn(type, status, value, threshold))
```

`ErrorEvent`:

| Field | Type | Meaning |
|---|---|---|
| `error` | `SureQError` | The error. Its `code` names it. See [Errors](08-errors.md). |
| `source` | `ErrorSource` | `'store'`, `'listener'`, `'internal'` or `'strategy'` (a backoff strategy). |
| `context` | `{ operation?: string; jobId?: string; workerId?: string; queue: string; event?: string }` | Where it happened. `event` is set for a failing listener. |
| `origin` | `EventOrigin`, optional | See below. |

## Schedules

| Event | Payload | When |
|---|---|---|
| `scheduleFired` | `{ key: string; scheduledFor: number; jobId: string }` | This pod's scheduler made the job for a tick. |
| `scheduleSkipped` | `{ key: string; scheduledFor: number; reason: 'overlap' \| 'backlog-full' }` | This pod's scheduler dropped a tick. |
| `scheduleQueued` | `{ key: string; scheduledFor: number }` | This pod's scheduler put a tick in the backlog (overlap `'queue'`). |
| `schedulePaused` | `{ key: string }` | This object paused a schedule. |
| `scheduleResumed` | `{ key: string }` | This object resumed a schedule. |
| `scheduleDeleted` | `{ key: string }` | This object deleted a schedule. |

```ts
queue.on('scheduleFired', ({ key, scheduledFor, jobId }) => console.log(key, scheduledFor, jobId))
queue.on('scheduleSkipped', ({ key, reason }) => console.log(key, reason))
queue.on('scheduleQueued', ({ key, scheduledFor }) => console.log(key, scheduledFor))
queue.on('schedulePaused', ({ key }) => console.log(key, 'paused'))
queue.on('scheduleResumed', ({ key }) => console.log(key, 'resumed'))
queue.on('scheduleDeleted', ({ key }) => console.log(key, 'deleted'))
```

See [Schedules](13-schedules.md).

## Worker events

`WorkerEvents` is every queue event except `added`, `duplicate`, `rejected`, `cancelled`, `stalled`, `redriven`, `cleaned`, `obliterated`, `storeDisconnected`, `storeReconnected`, `degraded`, `versionSkew`, `alert` and the schedule events. A worker listener has the type `Listener<D, R, K>`.

```ts
const onFailed: Listener<{ to: string }, unknown, 'failed'> = ({ job, reason }) => console.log(job.data.to, reason)
worker.on('failed', onFailed)
```

## Producer events

`ProducerEvent` is `'added' | 'duplicate' | 'rejected' | 'error' | 'redriven' | 'cleaned' | 'obliterated' | 'storeDisconnected' | 'storeReconnected' | 'schedulePaused' | 'scheduleResumed' | 'scheduleDeleted'`. See [Producer](09-producer.md).

```ts
producer.on('added', ({ job }) => console.log('added', job.id))
```

## EventOrigin

`EventOrigin` is `{ podId: string; workerId?: string }`: the pod, and worker, an event came from. Every payload that has `origin?` may carry it. `queue.on` hears only this pod's own events and leaves `origin` unset. Every [cluster event](#cluster-events) carries it.

## Cluster events

`queue.cluster` hears job changes from every pod on the queue, this pod's own included. See [Cluster events](../02-guides/17-cluster-events.md) for how and when they arrive.

| Method | Returns |
|---|---|
| `on(event, fn)` | `Unsubscribe` |
| `once(event, fn)` | `Unsubscribe` |
| `off(event, fn)` | `void` |
| `status()` | `ClusterStatus` |

`event` is a `ClusterEventName` or `'*'` for every event. `fn` is a `ClusterListener`, `(e: ClusterEvent) => unknown`.

```ts
const stop = queue.cluster.on('completed', (e) => console.log(e.jobId, 'completed on', e.origin.podId))
queue.cluster.once('resync', () => console.log('events may have been missed; read the jobs again'))
console.log(queue.cluster.status())
stop()
```

| Event | When | Polling reports it |
|---|---|---|
| `added` | A job was added, or a schedule made one. | yes, as a waiting or delayed job on its first attempt |
| `duplicate` | An add met a job holding its id or singleton key. `reason` is `'ignored'`, `'replaced'` or `'rejected'`. | no |
| `active` | A worker claimed the job. | yes |
| `progress` | A worker stored progress. At most one per `events.progressThrottleMs` per job, and always the last value. | no |
| `retrying` | The attempt failed and the job will run again. | yes, as a waiting or delayed job after its first attempt |
| `completed` | The job completed. | yes |
| `failed` | The job failed for good. | yes |
| `deadLettered` | The failed job was kept as a dead letter. Right after its `failed` event. | no |
| `cancelled` | The job was cancelled. | yes |
| `stalled` | A sweeper found the job's lease expired and put it back or failed it. | no |
| `paused` | The queue was paused for every pod. No `jobId`. | no |
| `resumed` | The queue was resumed. No `jobId`. | no |
| `resync` | Events may have been missed. Only `'*'` and `'resync'` listeners get it. | sent when the change feed can no longer resume |

`ClusterEvent`:

| Field | Type | Meaning |
|---|---|---|
| `eventId` | `string` | The same for the pushed and the polled observation of one write when both report the same event. Its form is `namespace:queue:jobId:attempt:at:event` (`-` for no job; `at` is the write's store time in whole milliseconds; `progress`, `paused` and `resumed` add `:rev`), so a job id removed and added again gets new ids. Treat it as opaque. Repeats are dropped for 60 s, among the last 100 000 ids. Push and polling can report one write as different events (a swept job is `stalled` pushed, `retrying` polled), so across a switch between them a listener may see both. |
| `event` | `ClusterEventName` | What happened. |
| `queue` | `string` | The queue name. |
| `jobId` | `string`, optional | The job, when the event is about one. |
| `state` | `JobState`, optional | The job's state after the change. |
| `attempt` | `number`, optional | The job's attempt number after the change. |
| `reason` | `string`, optional | The duplicate action of a `duplicate`. `'dead-letter'` on a `deadLettered`. |
| `progress` | `JobProgress`, optional | The stored progress of a `progress` event, when the store could carry it. |
| `at` | `number` | Store time of the change, in epoch ms. For a `resync`, an estimate. |
| `origin` | `EventOrigin` | The pod and worker that made the change. `podId` is `''` for a polled event. |

A cluster event never carries job data, a result or an error. Read the job with `getJob` for those.

`ClusterStatus`:

| Field | Type | Meaning |
|---|---|---|
| `mode` | `'notify' \| 'polling' \| 'off'` | `'notify'`: the store pushes events. `'polling'`: the queue reads the store's change feed every `events.pollIntervalMs`. `'off'`: no events (the store has neither, or `events.subscribe` is `false`). |
| `connected` | `boolean` | The push channel is up, or the last poll succeeded. |
| `lastEventAt` | `number`, optional | Store time of the last event received. |

A cluster listener that throws or rejects is reported as an `error` event with `source: 'listener'` and `context.event` set to `'cluster.<name>'`, such as `'cluster.completed'`. The other listeners still run.

A queue whose store has neither live events nor a change feed logs `CLUSTER_EVENTS_UNAVAILABLE` once, at its first cluster listener, and lists it as a health warning while it has any. See [Health and metrics](11-health-and-metrics.md#health-warnings).

## Per-job events

`job.on(event, fn)` hears one job's events from every pod, this pod's included. It uses the same events as `queue.cluster`, so it follows the same rules for push and polling.

| Event | When | Polling reports it |
|---|---|---|
| `active` | A worker claimed the job. | yes, unless the job ended within one poll |
| `progress` | A worker stored progress. | no |
| `completed` | The job completed. | yes |
| `failed` | The job failed for good. | yes |

- The handler gets a `JobEvent`: `jobId`, `event`, `at`, `attempt` and, for `progress`, `progress`. See [Job and context](07-job-and-context.md#job-events).
- A job's handlers are removed after its terminal event (completed, failed for good, or cancelled) reaches this pod. A cancelled job delivers nothing to them.
- This pod also reads the job when handlers are registered and after every `resync`. Handlers registered on a job that has already ended get its `completed` or `failed` event once, built from the stored job, and are then removed. A cancelled job, or one with no record left, delivers nothing and its handlers are removed. So a job that ended before registration, or in a gap, holds no listener.
- Handlers match the job id only: a later job that takes the same id reaches handlers still registered for the earlier one.
- A handler that throws or rejects is reported as an `error` event with `source: 'listener'` and `context.event` set to `'job.<name>'`, such as `'job.completed'`. The other handlers still run.
- With `events: { subscribe: false }`, handlers are kept but never run or checked, until removed or the queue closes, and one warning is logged.
- A queue or producer with no handler and no pending `finished()` call holds no listener on the store.

See [Waiting for results](../02-guides/18-waiting-for-results.md).
