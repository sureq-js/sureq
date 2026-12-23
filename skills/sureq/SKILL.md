---
name: sureq
description: Use when building or changing a SureQ job queue in Node.js or TypeScript - adding a queue, a job or a worker, background work, retries, delays, priorities, schedules, dead letters, graceful shutdown, or a custom SureQ store.
metadata:
  version: 1.2.1
---

# SureQ

SureQ is a job queue for Node.js and TypeScript, published as `@sureq/core`.
A `Queue` stores jobs, `queue.process(handler)` starts a worker that runs them, and a store keeps the jobs.
This skill documents the SureQ release in `metadata.version` above.
Read the rules here first, then open a reference file for the details.

## Use SureQ for

- Background work that must not block a request, because a worker runs the job after the caller returns.
- Work that must retry on failure, because SureQ retries with backoff up to `maxAttempts`.
- Work that runs later or in order of importance, because jobs take a `delay` and a `priority`.
- Work that runs on a schedule, because a schedule makes a job on a `cron` rule or a fixed `every` period.
- Work that must not be lost when it fails for good, because failed jobs become dead letters you can redrive.

## Do not use SureQ for

- A request and response call, because a job runs later and the caller should not wait on a worker for an answer.
- A fan-out message bus, because each job runs on one worker, not on every subscriber.
- A stream of events, because SureQ keeps no ordered log for consumers to replay.

## Start from these defaults

- Create one queue per kind of job, because each queue gets its own retries, retention, alerts and workers.
- Use a durable, shared store in production, because the built-in `MemoryStore` loses every job when the process exits.
- Pick `@sureq/postgres` when pods run on several machines, and `@sureq/sqlite` when every process runs on one machine, because a SQLite file cannot be shared over a network. See [Postgres](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/04-postgres.md) and [SQLite](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/08-sqlite.md).
- Set a `namespace` per app and environment, because it keeps their jobs apart in one store.
- Set `maxAttempts` on purpose, because the default of 3 attempts rarely fits every kind of job.
- Write handlers that are safe to run twice, because SureQ runs each job at least once and a job can run again after a crash.

## Production checklist

Each line follows [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md).

- Use a durable, shared store that passes the conformance kit, because `MemoryStore` cannot be shared between processes. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Remove `acknowledgeVolatileStore` from production code, because it only hides the warning that the store is not durable. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Set the same `namespace` on every queue and producer of an app and environment, because pods only share jobs inside one namespace. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Set `signals: ['SIGTERM']` or call `close()` yourself, and fit `shutdownTimeout` plus `shutdownAbortGrace` plus about a second inside the pod's grace period, because a killed pod does not release its jobs. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Serve `live` and `ready` from `health()` on two endpoints, and call `await queue.ready()` at start-up, because the orchestrator needs them to route and restart pods. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Set `alerts` rules and listen for `alert` and `error` on every queue and worker, because store failures and alert changes reach your code only as events. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Pass your own `logger`, because SureQ logs errors and alert changes but never each job. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Pick `concurrency` from what one pod can handle, and give long jobs a longer `leaseDuration`, because a lease that runs out lets another worker run the job again. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Set `timeout` on jobs that can hang and pass `ctx.signal` to your I/O, because a hung handler holds a worker slot. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Keep job data small and set `maxPayloadBytes` and `maxResultBytes`, because a bad caller then fails fast. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Make handlers safe to run twice and pass `job.idempotencyKey` to outside APIs, because a job can run again after a crash or a lost lease. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Check how long finished jobs and dead letters are kept, and decide who redrives dead letters, because nobody else will. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).
- Read the CHANGELOG and run your store's migrations before you roll pods when you upgrade, never after: new pods refuse an older schema. See [Going to production](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/16-going-to-production.md#checklist).

## Mistakes to avoid

- Do not set `acknowledgeVolatileStore` outside tests and local scripts, because in production the warning it hides means the queue is on the wrong store.
- Do not share the in-memory store across processes, because each process gets its own copy and the other process never sees the jobs.
- Do not create a `Queue` per request, because a queue with no `store` makes its own in-memory store, so jobs added to it never reach your worker; create the queue once at start-up and reuse it.
- Do not leave out the `error` listener, because store and listener failures are reported as `error` events.
- Do not treat `queue.cluster` events as the record of what happened, because they are hints that carry no job data and can be late or missed; read the job with `getJob`, and read again on `resync`.
- Do not call `job.finished()` in a request path without `timeoutMs`, because it has no default and waits as long as the job takes; a timeout rejects `FinishedTimeoutError` and does not cancel the job. Keep finished jobs longer than the longest wait, or a waiter rejects `JobNotFoundError`. See [Waiting for results](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/18-waiting-for-results.md).
- Do not pass a `pg` pool as `transaction`, or send your own queries on the client while an add is in flight: pass the client that ran `BEGIN`, and `await` each add, because a pool fails with `InvalidTransactionError` and an interleaved query can be undone with a failed add. A job is durable only when you commit. See [Adding jobs inside your own transaction](https://github.com/sureq-js/sureq/blob/main/user-docs/02-guides/19-transactional-enqueue.md).
- Do not call `close()` without `await`, because the process can exit before running jobs finish or are released.
- Do not give job data or results a `Date`, `Map`, `Set` or class instance and expect it back, because jobs are stored as JSON and handlers read `job.data` as `Jsonify<D>`: a `Date` arrives as its ISO string and a `Map` or `Set` as `{}`; send dates as ISO strings or epoch ms and read them with `new Date(...)`, and use arrays or plain objects instead.
- Do not pass a bare number as a job's `keep` value, because it is refused on a job (only `0`, meaning none, is accepted); `keep` is per outcome, so write `keep: { completed: '1d' }` or `keep: { completed: { age: 1000 } }`.

## Where to look

- [references/options.md](references/options.md): queue, worker, batch worker, job and producer options, with names, defaults and ranges.
- [references/recipes.md](references/recipes.md): the common tasks, each a complete sample.
- [references/custom-store.md](references/custom-store.md): the store contract, what a store must keep, a template and the conformance kit.
- The user docs in the SureQ repository, starting at [Your first queue](https://github.com/sureq-js/sureq/blob/main/user-docs/01-getting-started/02-first-queue.md).
- The public docs: https://sureq-js.github.io/sureq/.
