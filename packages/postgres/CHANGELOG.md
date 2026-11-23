# @sureq/postgres

## Unreleased

- Package scaffold.
- `migrate()`, `status()` and `verify()`, and the initial schema migration.
- `PostgresStore`: options, `open()` (server version and schema checks, no DDL), `close()` and `now()`; the other
  operations are not implemented yet.
- `onWarning` option: receives warnings such as a server newer than the newest tested version or `synchronous_commit = off`.
  Core has no channel for store warnings, so the store reports them through this option; by default they are dropped.
