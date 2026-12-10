import { migrate as runMigrate, status as runStatus, verify as runVerify } from './migrations/runner.js';
import type { MigrateOptions, MigrationReport, MigrationStatus, StatusOptions, VerifyOptions } from './migrations/runner.js';

export { schemaCompat } from './compat.js';
export type { SchemaCompat } from './compat.js';
export type { MigrateOptions, MigrationReport, MigrationStatus, StatusOptions, VerifyOptions };

/** Applies the pending migrations under a lock, or returns the SQL with `dryRun`. */
export const migrate: (opts: MigrateOptions) => Promise<MigrationReport> = runMigrate;
/** Reports the applied and pending migrations and whether the applied ones still match the shipped files. */
export const status: (opts: StatusOptions) => Promise<MigrationStatus> = runStatus;
/** Checks the schema is one this build can run on; throws StoreFormatError otherwise. */
export const verify: (opts: VerifyOptions) => Promise<void> = runVerify;
export { PostgresStore } from './store.js';
export type { PostgresStoreOptions, PostgresStoreWarning } from './options.js';
