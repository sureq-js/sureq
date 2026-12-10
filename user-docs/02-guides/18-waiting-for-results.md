# Waiting for results

`job.finished()` waits for a job's outcome, wherever the job runs. An API pod can add a job, let a worker pod run it, and answer the request with the result.
This page adds a job from a producer and waits for it.

## Example

```ts
import { FinishedTimeoutError, JobCancelledError, JobFailedError, JobNotFoundError, MemoryStore, Queue, UnrecoverableError } from '@sureq/core'
import { Producer } from '@sureq/core/producer'

type Report = { account: string }
type Done = { rows: number }

// One process plays both pods here. In production each pod has
// its own store object on the same database.
const store = new MemoryStore()

// Worker pod: runs the jobs.
const worker = new Queue<Report, Done>('reports', { store, namespace: 'shop', logger: false })
worker.process(
  async (job) => {
    if (job.data.account === 'closed') throw new UnrecoverableError('account closed')
    if (job.data.account === 'slow') await new Promise((resolve) => setTimeout(resolve, 2000))
    return { rows: 42 }
  },
  { acknowledgeVolatileStore: true },
)

// API pod: adds a job and waits for its outcome.
const producer = new Producer<Report, Done>('reports', { store, namespace: 'shop', logger: false })
producer.on('error', ({ error }) => console.error('producer error', error))
await producer.ready()

async function handle(account: string, timeoutMs: number): Promise<{ status: number; body: unknown }> {
  const { job } = await producer.add({ account })
  try {
    const result = await job.finished({ timeoutMs })
    return { status: 200, body: result }
  } catch (e) {
    if (e instanceof FinishedTimeoutError) return { status: 202, body: { id: e.jobId, state: e.state } }
    if (e instanceof JobFailedError) return { status: 422, body: { message: e.error.message } }
    if (e instanceof JobCancelledError || e instanceof JobNotFoundError) return { status: 410, body: { id: e.jobId } }
    throw e
  }
}

console.log(await handle('ada', 5000))
console.log(await handle('closed', 5000))
console.log((await handle('slow', 300)).status)

await producer.close()
await worker.close()
await store.close()
```

Output:

```text
{ status: 200, body: { rows: 42 } }
{ status: 422, body: { message: 'account closed' } }
202
```

- `finished()` resolves with the job's result, as `job.result` reads it back from JSON.
- It rejects `JobFailedError` when the job failed for good, and `JobCancelledError` when it was cancelled.
- It rejects `JobNotFoundError` when no record of the job is left, or when its id is now held by a later job.
- A job that fails and is still to be retried does not settle the call. It settles on the final outcome.
- `finished()` is a method of the job, on a producer as on a queue: the job you get from `add`, `getJob` or `getJobs` has it.

## Always pass a timeout

`timeoutMs` has no default. Without it, a call waits as long as the job takes, and a job nobody runs makes it wait for ever. In a request path, pass `timeoutMs`, and answer with something useful when it fires, as the example does.

- A timeout rejects `FinishedTimeoutError`. It has `jobId`, `timeoutMs` and `state`, the last state read (`null` when nothing was read yet). That read can be up to one poll period old (see below), so a job shown as `waiting` may already be running. Read the job with `getJob` when you need its current state.
- A timeout does not cancel the job. It keeps its place in the queue and runs. Cancel it with `job.cancel()` if you want it gone.
- `signal` stops the wait the same way. An aborted signal rejects with `signal.reason`, and the job is not cancelled.
- `timeoutMs` is a whole number from 1 to 2147483647 (ms). Anything else makes the call reject `InvalidOptionError`, and so does a `signal` that is not an `AbortSignal`.

```ts
const controller = new AbortController()
req.on('close', () => controller.abort())
const result = await job.finished({ timeoutMs: 30_000, signal: controller.signal })
```

In this snippet `req` is the incoming request of your server.

## What it reads

`finished()` settles from the job's stored record, never from an event. Events only tell it when to look.

- It reads the job right away, and again on each event that says the job ended, after a gap in events (`resync`), when the store is back, and at every safety poll.
- The first final state it reads wins.
- The result is `undefined` when the handler returned nothing, and `null` when it returned `null`.
- A job that failed and was dead-lettered rejects `JobFailedError` too. `error` is the stored error and `cause` is the same error rebuilt.
- A snapshot that is already final still reads the store again. So when a job was redriven, `finished()` on an old snapshot follows the job to its new outcome.
- The call follows the job that held the id when you called it. If a later job takes the same id, the call rejects `JobNotFoundError`. It never resolves with the later job's result.
- A store that cannot be reached leaves the call pending. Its `timeoutMs` still fires on time, and it reads again as soon as the store is back.

## Events are hints

Another pod's events reach `finished()` when the store can deliver them. They make it settle in milliseconds. Without them it still settles, a little later.

`events.finishedPollMs` sets how often a pending call reads the job on its own. It is at least 250 ms. Each wait varies by up to 20 %, so waiters do not read in step.

| Situation | Poll period when `finishedPollMs` is not set |
|---|---|
| Live events are connected | 10 s |
| Anything else: a change feed only, a store with no events, or `events: { subscribe: false }` | 1 s |

An explicit `finishedPollMs` applies in every case. With no events at all, a call can settle up to about one poll period after the job ends. Lower `finishedPollMs` when that is too slow and the extra reads are acceptable.

```ts
const queue = new Queue('reports', { store, events: { finishedPollMs: '500ms' } })
```

In this snippet `store` is your store. A `Producer` takes `events: { finishedPollMs }` too, with `publish` and `pollIntervalMs`.

## Keep finished jobs long enough

A waiter needs the stored record. If retention deletes the job before the waiter reads it, the call rejects `JobNotFoundError`. Keep finished jobs longer than your longest wait.

- With `keep: 0` and the default `resultGrace` (30 s), a finished job stays readable for the grace. A waiter on any pod gets the result if it attaches within that time.
- With `keep: 0` and `resultGrace: 0`, the job is deleted as it finishes. Only the pod that ran it settles, from its own event. Waiters on other pods reject `JobNotFoundError`.
- A count (`completed: 1000`) never removes a job that finished less than `resultGrace` ago.
- If another pod deletes the job while this pod runs it, the waiter on this pod rejects `JobNotFoundError` once the attempt ends, plus up to one poll.

See [Queue options: retention](../03-reference/01-queue.md#retention).

## After a restart or a close

A waiter lives in the process that made the call. It does not survive a restart. After a restart, get the job again and wait again:

```ts
const job = await queue.getJob(id)
if (job) await job.finished({ timeoutMs: 30_000 })
```

While a call is pending, it keeps the process alive. Its timers hold the event loop open until it settles.

Closing a queue or producer rejects its pending `finished()` calls with `QueueClosedError`. That includes a call for a job this pod finishes during its graceful close. `finished()` on a closed queue or producer rejects `QueueClosedError` too.

## Watching a job: job.on

`job.on(event, fn)` runs `fn` each time the job has that event, on any pod. It returns a function that removes the handler.

```ts
const { job } = await queue.add({ n: 7 })
const stop = job.on('progress', (e) => {
  if (e.progress?.kind === 'counter') console.log(job.id, e.progress.percent, '%')
})
job.once('completed', () => console.log(job.id, 'done'))
await job.finished({ timeoutMs: 30_000 })
stop()
```

In this snippet `queue` is a `Queue<{ n: number }>` whose worker reports progress. Register handlers before the job can run: an event that happened before is not replayed.

- The events are `active`, `progress`, `completed` and `failed`. Any other name throws `InvalidOptionError`.
- `once(event, fn)` runs `fn` for the next matching event only. `off(event, fn)` removes one registration.
- The handler gets `jobId`, `event`, `at` (store time), `attempt`, and `progress` on a progress event. It does not get the job's data or result. Read the job for those.
- Handlers are removed once the job's terminal event (completed, failed for good, or cancelled) reaches this pod.
- This pod also reads the job when you register handlers and after a gap in events (`resync`). If the job has already ended, its handlers get its `completed` or `failed` event once, built from the stored job, and are then removed. A cancelled job, or one with no record left, calls nothing and its handlers are removed. So a job that ended before you registered, or during a gap, holds nothing, and its end is not missed.
- Handlers match the job id only. If a later job takes the same id while handlers of the earlier one are still registered, they receive the later job's events.
- A handler that throws or rejects does not stop the others. The failure goes to the queue's `error` event with `source: 'listener'` and `context.event` set to `'job.<name>'`, such as `'job.completed'`.
- In polling mode `progress` is not delivered, and a job shorter than one poll may not show `active`. See [Cluster events](17-cluster-events.md#push-and-polling).
- With `events: { subscribe: false }`, handlers never run and the job is never read for them: they stay until you call the returned function or close the queue or producer. One warning is logged.
- Closing the queue or producer drops its handlers. `on()` on a closed one throws `QueueClosedError`.

## Common questions

**Does `finished()` run the job?** No. It only waits. A worker on some pod must run the job.

**Why did `finished()` take a second after the job ended?** The pod got no event, so it found out at its next safety poll. See [Events are hints](#events-are-hints).

**Can I call `finished()` many times for one job?** Yes. Each call settles by itself, and calls for the same job share their reads. A call made after the job ended reads again.

**Should I use `finished()` instead of a queue of results?** Use it for a person or a request that waits for a short job. For work that takes minutes, answer at once with the job id and let the client look up the job later with `getJob`.

## Reference

- [Job and context: finished, on, once, off](../03-reference/07-job-and-context.md#methods)
- [Queue options: events](../03-reference/01-queue.md#events)
- [Events: per-job events](../03-reference/06-events.md#per-job-events)
- [Errors: JobFailedError and FinishedTimeoutError](../03-reference/08-errors.md)
- [Cluster events](17-cluster-events.md)
