# Cluster events

`queue.on` hears only what this pod does. `queue.cluster` hears what happens to the queue's jobs on every pod: a job added by an API pod, claimed by a worker pod, completed, failed or cancelled anywhere.
This page listens on one pod while another pod runs the job.

## Example

```ts
import { MemoryStore, Queue } from '@sureq/core'

type Email = { to: string }

// One process plays both pods here. In production each pod has
// its own store object on the same database.
const store = new MemoryStore()

// Worker pod: runs the jobs.
const worker = new Queue<Email>('emails', { store, namespace: 'shop' })
worker.process(async (job) => console.log('sent', job.data.to), { acknowledgeVolatileStore: true })

// API pod: hears what happens to jobs on every pod.
const api = new Queue<Email>('emails', { store, namespace: 'shop' })
api.on('error', ({ error }) => console.error('api error', error))
const done = new Promise<void>((resolve) => {
  api.cluster.on('*', (e) => {
    console.log(e.event, e.state, e.attempt)
    if (e.event === 'completed') resolve()
  })
})
await api.ready()

const { job } = await api.add({ to: 'ada@example.com' })
await done

// Events are hints: read the job for the facts.
console.log((await api.getJob(job.id))?.state)
console.log(api.cluster.status().mode)

await api.close()
await worker.close()
await store.close()
```

Output:

```text
sent ada@example.com
added waiting 0
active active 1
completed completed 1
completed
notify
```

- `queue.cluster` has `on`, `once`, `off` and `status`. Listen for one event name, or `'*'` for all of them.
- The events are `added`, `duplicate`, `active`, `progress`, `retrying`, `completed`, `failed`, `deadLettered`, `cancelled`, `stalled`, `paused`, `resumed` and `resync`.
- The queue starts listening to the store when you add the first cluster listener, and stops when you remove the last one. `events: { subscribe: true }` listens from the start instead.
- A write made before the listening starts is not reported. `status().connected` turns `true` once it has started.
- `await queue.ready()` returns once the listening has started, when the queue has a cluster listener or `subscribe: true`. A write after that is reported. If the store's subscription is down, it returns once the queue falls back to polling. It waits no longer than its `timeoutMs`, then rejects with `StoreNotReadyError`.

## Events are hints

A cluster event says that something happened to a job. It does not carry the job's data, its result or its error. It carries only `eventId`, `event`, `queue`, `jobId`, `state`, `attempt`, `reason`, `progress`, `at` and `origin`.

Use an event to decide when to look, not as the answer. To know where a job stands, read it with `getJob`. An event can arrive late, and in rare cases not at all.

- `eventId` is the same for the pushed and the polled observation of one write when both report the same event. SureQ drops those repeats. The id is made of the namespace, queue, job id, the job's attempt number, the write's store time in milliseconds and the event name, so a job id that is removed and added again gets new ids, and lease renewals and progress writes do not make a job's `active` look new to polling. Push and polling do not always report a write the same way: a job a sweeper puts back is `stalled` when pushed and `retrying` when polled, and a release, redrive or update pushes nothing but shows up in polling as `retrying` or `added`. So across a switch between push and polling, a listener can see both events for one write.
- `origin.podId` is the pod that made the change. `origin.workerId` is set when a worker made it.
- `at` is store time.
- Pushed events of one job arrive in the order its writes happened. Events of different jobs have no order.

## This pod's own events

A pod hears its own events on `queue.cluster` too, once. So a handler on both `queue.on('completed', ...)` and `queue.cluster.on('completed', ...)` runs twice for a job this pod completed: once from each. Pick one of them for each piece of work.

## resync

A `resync` event means events may have been missed. It reaches only `'*'` and `'resync'` listeners. On a `resync`, read again whatever you track, for example with `getJob` or `getJobs`.

SureQ sends a `resync`:

- after the connection to the store's event channel dropped and came back;
- after listening started working again following failed attempts;
- after the listener fell more than 10 000 events behind (the oldest are dropped);
- after the store could no longer resume its change feed from where polling left off.

## Push and polling

A store delivers events in one of two ways. `status().mode` tells you which one is in use.

| `mode` | When | What you get |
|---|---|---|
| `'notify'` | The store pushes events (it declares `events`). | Every event, as it happens. |
| `'polling'` | The store has only a change feed, or its push channel has been down for longer than `events.pollIntervalMs`. | State changes only. See below. |
| `'off'` | The store has neither, or the queue has `events: { subscribe: false }`. | Nothing. |

Polling reads which jobs changed every `pollIntervalMs` (2 s by default). It has limits:

- It reports states, not steps: `active`, `completed`, `failed`, `cancelled`, and `added` or `retrying` for a waiting or delayed job.
- It never reports `progress`, `duplicate`, `stalled`, `deadLettered`, `paused` or `resumed`.
- A state that lasts shorter than the interval can be missed. A job that is claimed and completes between two polls shows only as `completed`.
- A polled event has an empty `origin.podId`.
- Each poll looks 5 s back. A write in a transaction that stays open longer than that can be reported late, or not at all.
- A job deleted the moment it finished (`keep` of 0) is gone before a poll can see it. Only push reports it.

Keep `pollIntervalMs` at 5 s or less. A longer interval can miss changes at the start of an outage of the push channel. You still get a `resync` when the channel comes back.

When the push channel comes back, polling stops and a `resync` is sent.

## A store without events

When the store can deliver no events at all, the first cluster listener logs one `CLUSTER_EVENTS_UNAVAILABLE` warning. `status().mode` is `'off'`. While such listeners exist, `health()` lists the same warning and its `status` is `'degraded'`. Remove the listeners, or set `events: { subscribe: false }`, if that is what you want.

## Listener errors

A cluster listener that throws or rejects does not stop the others. The failure goes to the queue's `error` event with `source: 'listener'` and `context.event` set to `'cluster.<name>'`, such as `'cluster.completed'`.

```ts
queue.on('error', ({ source, context }) => {
  if (source === 'listener' && context.event?.startsWith('cluster.')) console.warn('cluster listener failed', context.event)
})
```

## Progress

A `progress` event carries the stored progress value. A worker publishes at most one per `events.progressThrottleMs` (1 s by default) per job, and always its last value. If writing that last value fails, it is not sent again. Read the job for its current progress. Batch progress (`ctx.batchProgress`) is never published.

## Publishing

Every pod publishes its job changes by default. `events: { publish: false }` turns it off for a store object. Other pods then do not hear that pod's changes by push. They see them only while they poll.

`publish` is one setting per store object: the first queue or producer on it sets it, and a later one with another value throws `InvalidOptionError`. A producer takes `events: { publish }` too. It publishes its adds but has no `cluster` listeners.

## Postgres and PgBouncer

The Postgres store pushes events through LISTEN/NOTIFY, over the same listener connection it uses for wake-ups. A pooler in transaction mode (PgBouncer, or a pooled URL from your host) drops notifications. If your app goes through one:

- give the listener a direct URL with `listen: { connectionString }`, while queries still go through the pooler; or
- set `listen: false`. That pod then gets cluster events by polling, with the limits above.

A store with `listen: false` still publishes its changes, so pods that do listen hear them by push.

The store needs more than this behind a pooler; see [Behind PgBouncer](../04-stores/04-postgres.md#behind-pgbouncer).

## Common questions

**Can I use cluster events to run work exactly once?** No. Events are hints and can be missed or repeated. Use a worker for work that must run. Use cluster events to update a screen, a cache or a log.

**Why did my handler run twice?** It is on both `queue.on` and `queue.cluster.on`, and this pod made the change. See [This pod's own events](#this-pods-own-events).

**Why is `status().connected` `false`?** The store's event channel is down, or the last poll failed. Store failures also go to the queue's `error` event. Events start again by themselves, followed by a `resync`.

**Do cluster events slow down writes?** Yes, somewhat. Publishing is on by default on a store that supports events. On Postgres, each changed job sends one notification in the same statement or transaction. On one test machine that cost about 7.5 % on single adds, about 19 % on adds of 100 jobs, and about 14 % on claim and complete. Turn it off with `events: { publish: false }` on pods whose changes nobody listens to.

## Waiting for one job

To wait for one job's outcome, or to hear its events, use `job.finished()` and `job.on` instead of filtering `queue.cluster`. See [Waiting for results](18-waiting-for-results.md).

## Reference

- [Queue options: events](../03-reference/01-queue.md#events)
- [Events: cluster events](../03-reference/06-events.md#cluster-events)
- [Health warnings](../03-reference/11-health-and-metrics.md#health-warnings)
- [Store contract: events and the change feed](../04-stores/01-store-contract.md#events-and-the-change-feed)
