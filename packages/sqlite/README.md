# @sureq/sqlite

The official SQLite store for SureQ: durable jobs in one file, with no server to run. It passes the full SureQ store
conformance suite.

**For one machine only.** One process, or several processes on the same host, can share the file. Pods on different
machines cannot, not even over a network volume: use
[`@sureq/postgres`](https://github.com/sureq-js/sureq/tree/main/packages/postgres) for that.

```sh
npm install @sureq/core @sureq/sqlite better-sqlite3
```

Node 22 or newer, ESM and CommonJS. `@sureq/core` 1.2.1 or later and `better-sqlite3` 13 are peer dependencies.

```ts
import { Queue } from '@sureq/core'
import { createSqliteStore } from '@sureq/sqlite'

const store = createSqliteStore({ path: './jobs.db' })
const queue = new Queue<{ to: string }>('emails', { store })

queue.process(async (job) => {
  // ... send the email to job.data.to
})

await queue.add({ to: 'ada@example.com' })

// on shutdown: the queue first, then the store
await queue.close()
await store.close()
```

There is no migration step: the store creates its tables when it opens.

| Option | Default | What it does |
|---|---|---|
| `path` | | The database file, on a local disk. Created when missing; its directory must exist. |
| `busyTimeoutMs` | `5000` | How long a call waits while another process writes, before it fails with a retryable `StoreError`. |

Backups, sharing the file between processes, limits and errors are in the
[SQLite page of the docs](https://github.com/sureq-js/sureq/blob/main/user-docs/04-stores/08-sqlite.md).

## License

MIT
