/** The Postgres SQLSTATE codes the store tells apart. */
export const SQLSTATE = {
  UNIQUE_VIOLATION: '23505',
  SERIALIZATION_FAILURE: '40001',
  DEADLOCK_DETECTED: '40P01',
  NO_ACTIVE_TRANSACTION: '25P01',
  IN_FAILED_TRANSACTION: '25P02',
  QUERY_CANCELED: '57014',
  LOCK_NOT_AVAILABLE: '55P03',
  UNDEFINED_TABLE: '42P01',
  INVALID_SCHEMA_NAME: '3F000',
  PROTOCOL_VIOLATION: '08P01',
  ADMIN_SHUTDOWN: '57P01',
  CRASH_SHUTDOWN: '57P02',
  CANNOT_CONNECT_NOW: '57P03',
  TOO_MANY_CONNECTIONS: '53300',
  IDLE_IN_TRANSACTION_TIMEOUT: '25P03',
  DISK_FULL: '53100',
  IDLE_SESSION_TIMEOUT: '57P05',
  DATABASE_DROPPED: '57P04',
} as const;

/**
 * Failures of one call, with the server up (so no outage): a statement timeout (outside a caller's transaction), an idle
 * timeout of the session or its transaction, a full disk, or a database dropped under the connection. All but the last
 * two are worth repeating; see LASTING_CODES.
 */
export const TRANSIENT_CODES = new Set<string>([
  SQLSTATE.QUERY_CANCELED,
  SQLSTATE.IDLE_IN_TRANSACTION_TIMEOUT,
  SQLSTATE.DISK_FULL,
  SQLSTATE.IDLE_SESSION_TIMEOUT,
  SQLSTATE.DATABASE_DROPPED,
]);

/**
 * The transient codes that do not clear by themselves: a full disk or a dropped database needs an operator. The error
 * is not retryable (so `ready()` fails at once) but keeps its unknown outcome, so a worker still repeats its finishing write.
 */
export const LASTING_CODES = new Set<string>([SQLSTATE.DISK_FULL, SQLSTATE.DATABASE_DROPPED]);

/** SQLSTATE classes: the first two characters of a code. */
export const SQLSTATE_CLASS = { CONNECTION_EXCEPTION: '08', INTEGRITY_CONSTRAINT_VIOLATION: '23' } as const;

/** Names of the `jobs` unique indexes whose violations the store reads (created in migrations/sql/0001_initial.sql). */
export const CONSTRAINT = { ID_HOLDING: 'jobs_id_holding', SINGLETON: 'jobs_singleton' } as const;
