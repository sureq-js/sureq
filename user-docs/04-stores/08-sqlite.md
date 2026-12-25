# SQLite

`@sureq/sqlite` keeps jobs in one SQLite file, so they survive restarts with no server to run.
It is for one machine: one process, or several processes on the same host. For pods on several machines, use [Postgres](04-postgres.md).

## Install

```text
npm install @sureq/core @sureq/sqlite better-sqlite3
```

- Node.js 22 or newer, ESM or CommonJS.
- It needs `@sureq/core` 1.2.1 or later. Older releases clean finished jobs too slowly for a busy queue.
- `better-sqlite3` 13 is a peer dependency. It is a native module that contains prebuilt binaries for common systems. On Windows, `npm ci` with npm 10 or 11 can still ask for Visual Studio. To install without it, run `npm ci --ignore-scripts`, then `npm rebuild <package>` for each other package that needs its install script, such as `bcrypt`.

## Run a queue

```ts
import { Queue } from '@sureq/core'
import { createSqliteStore } from '@sureq/sqlite'

type Email = { to: string }

const store = createSqliteStore({ path: './jobs.db' })
const queue = new Queue<Email>('emails', { store })
queue.on('error', ({ error }) => console.error('queue error', error))

queue.process(async (job) => {
  console.log('sending to', job.data.to)
})

const { job } = await queue.add({ to: 'ada@example.com' })
await job.finished({ timeoutMs: 10_000 }) // here only, so the job runs before the script closes

// On shutdown: the queue first, then the store.
await queue.close()
await store.close()
```

The store creates its tables when it opens, so there is no migration step. All its tables start with `sureq_`.

## Options

| Option | Default | What it does |
|---|---|---|
| `path` | | The database file, on a local disk. It is created when missing; its directory must exist. `:memory:` is refused: use [MemoryStore](../03-reference/10-memory-store.md). |
| `busyTimeoutMs` | `5000` | How long a call that writes waits while another process writes to the file, before it fails with a retryable `StoreError`. |

## Several processes on one machine

Give each process its own store on the same path, for example a web server that adds jobs and a worker that runs them. Several queues in one process can share one store.

SQLite lets one connection write at a time, so calls from all processes take turns. A worker that is idle looks for commits by other processes every 50 ms, so it starts a new job soon after another process adds it.

Containers can share the file only when they run on the same host and mount the same local volume.

## Durability and backups

- A job is on disk before `add` resolves: the store runs in WAL mode with `synchronous = FULL`. On macOS, SQLite does not flush the drive's own cache, so a power cut there can lose the last writes.
- WAL mode keeps two more files beside the database, `jobs.db-wal` and `jobs.db-shm`. Do not delete them, and do not copy `jobs.db` alone while a process has it open.
- Back up a live file with `sqlite3 jobs.db "VACUUM INTO 'backup.db'"`.
- Keep the file off network filesystems such as NFS, SMB or EFS. File locks do not work reliably there, and two processes could damage the file.

## Limits

- **One machine.** See above.
- **The driver is synchronous.** Each call blocks the event loop while SQLite works, usually well under a millisecond. Large payloads and long lists take longer.
- **No cluster events.** `queue.cluster` needs a store with live events or a change feed. `job.finished()` works from another process, but it learns of the result by reading the job, so it can settle about a second late.
- **No transactional add.** The `transaction` option of `add` throws `CapabilityError`.
- **`queue.clean()` and `queue.drain()` read every job of the state they clean, once per page.** On a queue with tens of thousands of such jobs each page blocks the event loop for a while, so run them at a quiet time. [Retention](../03-reference/01-queue.md#retention), which runs by itself, reads only the jobs it deletes.
- **Your app's own tables can live in the same file**, but a long write transaction of yours then blocks the queue. A file of its own is safer.

## Errors

| Error | When | What to do |
|---|---|---|
| `StoreError`, retryable | The file stayed locked for `busyTimeoutMs`. | Look for a long write transaction on the file, or raise `busyTimeoutMs`. |
| `StoreUnavailableError` | The disk is full, or the file cannot be opened, read or written. | Free space or fix the permissions. The queue goes on by itself when the file works again. |
| `StoreError`, not retryable | The directory is missing, the file is not a SQLite database, or it cannot use WAL mode. | Fix the path, or move the file to a local disk. |
| `StoreFormatError` | A newer release of `@sureq/sqlite` changed the file. | Upgrade the package in this process. |
