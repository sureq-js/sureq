# SureQ documentation

SureQ is a job queue for Node.js, written in TypeScript.
You add jobs to a queue, and workers run them with retries, delays, priorities and schedules.
Jobs live in a store: an in-memory store is built in, `@sureq/postgres` keeps them in Postgres, `@sureq/sqlite` in a SQLite file, and other stores plug in through the store contract.

## Start here

1. [Install SureQ](01-getting-started/01-install.md)
2. [Build your first queue](01-getting-started/02-first-queue.md)
3. [Learn the core concepts](01-getting-started/03-concepts.md)

## Sections

| Section | What you find there |
|---|---|
| [Getting started](01-getting-started/01-install.md) | Install, a first working queue, and the words the rest of the docs use. |
| [Guides](02-guides/01-adding-jobs.md) | Short, task-based pages, each with one runnable example. |
| [Reference](03-reference/01-queue.md) | Every option, default, method, event and error. |
| [Stores](04-stores/01-store-contract.md) | The store contract, writing your own store, the conformance kit, the Postgres store with its migrations and permissions, the SQLite store, and building a store with `createStore`. |
| [Operations](05-operations/01-upgrade-notes.md) | Upgrade notes, troubleshooting, FAQ and known limits. |

## Common tasks

- Add jobs: [Adding jobs](02-guides/01-adding-jobs.md)
- Run jobs: [Processing jobs](02-guides/02-processing-jobs.md)
- Retry failed jobs: [Retries and failures](02-guides/03-retries-and-failures.md)
- Shut down cleanly: [Graceful shutdown](02-guides/13-graceful-shutdown.md)
- Hear what other pods do: [Cluster events](02-guides/17-cluster-events.md)
- Wait for a job's result: [Waiting for results](02-guides/18-waiting-for-results.md)
- Add a job in the same transaction as your own rows: [Adding jobs inside your own transaction](02-guides/19-transactional-enqueue.md)
- Keep jobs in Postgres: [Postgres](04-stores/04-postgres.md)
- Migrate the Postgres schema and grant the app's role: [Postgres migrations and permissions](04-stores/05-postgres-migrations-and-permissions.md)
- Keep jobs in one file, with no server: [SQLite](04-stores/08-sqlite.md)
- Build a store for your own database from 13 functions: [Writing a store with createStore](04-stores/06-create-store.md)
- Keep jobs in a key-value database: [Using a key-value database](04-stores/07-key-value-store.md)
- Upgrade to a new release: [Upgrade notes](05-operations/01-upgrade-notes.md)
- Get ready for production: [Going to production](02-guides/16-going-to-production.md)
