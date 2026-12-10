# Postgres migrations and permissions

The Postgres store never changes its own tables. A separate step, `migrate`, creates and upgrades them, and you run it before any pod opens a store.
This page covers the three migration commands, how a run stays safe, the two database roles to use, and what to do when a pod refuses the schema.

## The commands

The `sureq-postgres` bin comes with `@sureq/postgres`.

```sh
npx sureq-postgres migrate --url "$DATABASE_URL"            # apply every pending migration
npx sureq-postgres migrate --url "$DATABASE_URL" --dry-run  # print the SQL it would run, and run nothing
npx sureq-postgres status --url "$DATABASE_URL"             # current and latest version; exits 1 when anything is pending
npx sureq-postgres print > sureq.sql                        # the SQL of every migration, for a DBA; needs no database
```

Give `--url` a direct connection to Postgres, or a pooler in session mode. The migration lock belongs to one session, so `migrate` checks that each step runs on the session that holds the lock. Through a pooler in transaction mode (PgBouncer, or a host's pooled URL) the next statement can land on another session, or two runs can share one, and `migrate` stops with a `StoreError` that says to run migrate on a direct or session-mode connection. The lock can stay held on the pooler's server connection, so later runs fail with `MigrationLockTimeoutError` until the pooler closes it, or, if they land on that same server connection, with a `StoreError` saying another migrate holds the lock on this connection. See [Behind PgBouncer](04-postgres.md#behind-pgbouncer).

| Command | What it does | Exit code |
|---|---|---|
| `migrate` | Applies the pending migrations, in order, under a lock. Prints the versions it applied and skipped, and the current version. | `0` when done, `1` on an error. |
| `migrate --dry-run` | Reads which migrations are applied, then prints the SQL the run would send. Changes nothing. | `0`, or `1` on an error. |
| `status` | Prints `current`, `latest`, `pending` and whether the applied migrations still match the files this build ships (`checksums: ok` or `MISMATCH`). | `1` when a migration is pending or a checksum differs, else `0`. |
| `print` | Prints the SQL that takes an empty schema to the latest version, with the bookkeeping inserts. It never connects. | `0`. |

| Flag | Default | Meaning |
|---|---|---|
| `--url <url>` | `$DATABASE_URL` | Connection string. `migrate` and `status` need one; `print` ignores it. |
| `--schema <name>` | `sureq` | The schema to create or upgrade. Give the store the same `schema`. A plain name: letters, digits, `_` and `$`, not starting with a digit. |
| `--target <n>` | the latest | Stop at version `n`. For `migrate` and `print`; `status` refuses it. |
| `--dry-run` | off | `migrate` only: print the SQL and run nothing. |
| `--help` | | Print the usage text. |

A wrong flag or command prints the usage text and exits `2`. A failure prints its error code and message, never the SQL parameters, and exits `1`.

### From code

The same three steps are exported from `@sureq/postgres`, for a deploy script or a test setup:

```ts
import { migrate, status, verify } from '@sureq/postgres'

const connectionString = process.env.DATABASE_URL
if (!connectionString) throw new Error('Set DATABASE_URL')

const plan = await migrate({ connectionString, dryRun: true })
console.log(plan.sql?.join('\n\n'))

const report = await migrate({ connectionString, lockTimeoutMs: 120_000 })
console.log('applied', report.applied, 'now at', report.current)

const s = await status({ connectionString })
if (s.pending.length > 0 || !s.checksumOk) throw new Error('schema not ready')

// The check a store runs when it opens: throws StoreFormatError when this build cannot run on the schema.
await verify({ connectionString })
```

Each takes exactly one of `connectionString` and `pool`, and `schema` (default `'sureq'`). `migrate` also takes `target`, `dryRun` and `lockTimeoutMs`, how long to wait for the migration lock (default 60 000 ms). A `pool` you pass is never ended. An unknown option, a `null`, or a value of the wrong type, such as `dryRun: 0`, throws `InvalidOptionError` before anything connects.

## How a run stays safe

- **Forward only.** Migrations only add: tables, columns that are nullable or have a default, indexes. None drops, renames or narrows anything within a major version, so pods of the release before keep running on the new schema. There is no down migration. To go back, deploy the older release on the newer schema.
- **Recorded and checked.** Each applied migration is a row in `<schema>.sureq_migrations`, with a checksum of its file. A run, and `status`, compare the checksums with the files the build ships. A changed file stops `migrate` with `MigrationChecksumError` and makes `status` report `MISMATCH`. Never edit the SQL of an applied migration.
- **One runner at a time.** `migrate` takes a Postgres advisory lock for the schema before it reads what is applied. Many runners started together, such as an init container in every pod, are safe: one applies each migration, and the others wait and then find nothing pending. A runner that waits longer than `lockTimeoutMs` fails with `MigrationLockTimeoutError` and changes nothing.
- **Safe while old pods run.** Run `migrate` before you roll pods, not after. Pods on the previous release keep working on the migrated schema.
- **One transaction per migration.** Each migration and its bookkeeping row commit together, so a failed migration leaves nothing behind and the next run starts it again.
- **`no-transaction` files.** A migration whose first lines include `-- sureq:no-transaction` runs one statement at a time outside a transaction, for statements Postgres refuses inside one, such as `CREATE INDEX CONCURRENTLY`. Its bookkeeping row is written after its last statement, so after a crash the next run repeats the whole file: such files use `IF NOT EXISTS` and similar guards so that a repeat is harmless. The dry-run output marks them with `-- migration <n> runs outside a transaction`. They cannot use dollar quotes (`$$` or `$tag$`).
- **Every file says what it is.** Each migration starts with `-- sureq:additive` or `-- sureq:breaking`. A file with neither is refused.
- **Statistics.** After a run that applied something, `migrate` runs `ANALYZE` on tables Postgres has never analyzed. If you apply the SQL from `print` with your own tool, run `ANALYZE` on the new tables yourself; until autovacuum gets to them, the first burst of adds can be many times slower.

The SQL from `print` and `--dry-run` sets `search_path` to the schema, wraps each transactional migration in `BEGIN` and `COMMIT`, and ends each one with its insert into `sureq_migrations`. Run it as it is, in order, with `psql` or your migration tool. A later `migrate` or `status` then sees those migrations as applied.

## Two roles

Use one database role to migrate and another to run the app.

| Role | Used by | Needs |
|---|---|---|
| Migration role | `migrate`, or the DBA who runs the `print` SQL | For the first `migrate`, and for the SQL from `print`: `CREATE` on the database. Both run `CREATE SCHEMA IF NOT EXISTS`, and Postgres checks that right even when the schema exists. Later runs send no `CREATE SCHEMA` and need only ownership of the schema, or `CREATE` on it. It owns every table and sequence the migrations make. |
| Runtime role | Every `PostgresStore`, and the clients you pass as `transaction` | Read and write on the schema's tables and use of its sequences. Nothing else: it never runs DDL. |

Keeping them apart means a pod can never change the schema, even by mistake: the store sends no DDL, and the runtime role could not run it.

### Grants for the runtime role

Run this script once, as the migration role or a superuser, after the first `migrate`. It assumes the schema `sureq`, the migration role `sureq_migrator` and the runtime role `sureq_app`; replace the three names with yours. Create the runtime role first, for example `CREATE ROLE sureq_app LOGIN PASSWORD '...'`.

```sql
GRANT USAGE ON SCHEMA sureq TO sureq_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA sureq TO sureq_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA sureq TO sureq_app;
ALTER DEFAULT PRIVILEGES FOR ROLE sureq_migrator IN SCHEMA sureq
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sureq_app;
ALTER DEFAULT PRIVILEGES FOR ROLE sureq_migrator IN SCHEMA sureq
  GRANT USAGE, SELECT ON SEQUENCES TO sureq_app;
```

- The first three lines cover what the migrations made so far. The two `ALTER DEFAULT PRIVILEGES` lines give the same rights on tables and sequences that `sureq_migrator` creates later, so a future migration needs no new grants.
- `ALTER DEFAULT PRIVILEGES FOR ROLE` must name the role that runs `migrate`. If you migrate as another role, the default privileges do not apply to its tables, and the runtime role fails with `42501` after the next migration that adds a table.
- That is all the runtime role needs: adding, claiming and finishing jobs, schedules, the worker registry, cluster events (LISTEN/NOTIFY needs no grant), the change feed and adds in your own transaction. SureQ's test suite runs a store under a role granted exactly this script, and checks that the role cannot create a table.
- A role that adds jobs with `transaction` needs the same grants. A missing grant there is a `StoreError` that names `42501`, and your transaction stays usable.
- Point the store at the schema with `new PostgresStore({ connectionString, schema })` when it is not `sureq`.

## When a pod refuses the schema

When a store opens, it reads `sureq_migrations` and checks that this build can run on the schema. If it cannot, it throws `StoreFormatError` with `recordKind: 'schema'`, and the queue does not start.

| `reason` | What it means | What to do |
|---|---|---|
| `missing` | The schema, or its `sureq_migrations` table, does not exist, or no migration is applied. `found` is `null`. | Run `migrate` with the same `--schema` the store uses. Check the store's `schema` option and the database in its connection string. |
| `too-old` | The schema is older than this build needs. `found` is the schema version, `supported` the version it needs. | Run `migrate` with this release's bin, then start the pods again. This is what you see when pods were rolled before the migration ran. |
| `too-new` | The database has a migration from a newer release that this build cannot run on. `found` is the schema version a pod must know to run on it, `supported` the newest this build knows. | Deploy a release that supports it. Within a major version this does not happen: every migration is additive, and older pods accept a newer additive schema. |

`schemaCompat`, exported from `@sureq/postgres`, holds the versions behind these checks for the build you run: `required`, the lowest schema version it runs on; `writes`, the highest its migrations write; and `supportedMax`, the newest it knows, which is the same as `writes`. A schema newer than `supportedMax` is still accepted when every newer migration is additive. Log it from a deploy script to see which schema a release needs before you roll it.

`migrate` and `status` report other errors: `MigrationChecksumError` when an applied migration differs from the file this build ships, and `MigrationLockTimeoutError` when the migration lock did not come in time.

## Next

- [Postgres](04-postgres.md): install, migrate, and a first queue.
- [Upgrade notes](../05-operations/01-upgrade-notes.md): the order to migrate and roll pods in.
- [Adding jobs inside your own transaction](../02-guides/19-transactional-enqueue.md)
