# @sureq/sqlite

## 1.0.0 - Unreleased

First release of the SQLite store.

- `createSqliteStore({ path })`: the SureQ store contract on one SQLite file, through `better-sqlite3`, passing the
  full conformance suite. For one machine: one process, or several processes on the same host.
- Jobs are on disk before a call resolves (WAL with `synchronous = FULL`). The tables are created when the store opens.
- Reads do not wait for a process that is writing.
- Idle workers in other processes hear of a new job within about 50 ms.
