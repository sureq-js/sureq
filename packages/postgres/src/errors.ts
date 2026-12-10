import { InvalidTransactionError, StoreError, StoreUnavailableError, isSureQError } from '@sureq/core';
import { LASTING_CODES, SQLSTATE, SQLSTATE_CLASS, TRANSIENT_CODES } from './sql/codes.js';
import { isConflict } from './sql/query.js';

const SOCKET_CODES = new Set(['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EPIPE', 'ENOTFOUND', 'EAI_AGAIN', 'ECONNABORTED']);

// The server is shutting down (57P01), crash-restarting (57P02), starting up or failing over (57P03), or out of
// connection slots (53300): it comes back by itself, so the call is worth repeating.
const SERVER_DOWN_CODES = new Set<string>([SQLSTATE.ADMIN_SHUTDOWN, SQLSTATE.CRASH_SHUTDOWN, SQLSTATE.CANNOT_CONNECT_NOW, SQLSTATE.TOO_MANY_CONNECTIONS]);

// node-pg raises these without a `code`: lost connections and connection timeouts. Matched by exact message only to
// choose the error class; the text is never copied into the SureQ error.
const CONNECTION_LOSS_MESSAGES = new Set([
  'Connection terminated',
  'Connection terminated unexpectedly',
  'Connection terminated due to connection timeout',
  'timeout expired',
  'timeout exceeded when trying to connect',
  'Client has encountered a connection error and is not queryable',
  'Client was closed and is not queryable',
]);

// pg-pool raises this, also without a `code`, for a call that asks the pool for a connection after the store closed it
// (the second phase of an operation that was still running): nothing of that call was sent.
const POOL_ENDED_MESSAGE = 'Cannot use a pool after calling end on the pool';

// PgBouncer refuses a startup parameter it does not track (the store sends its timeouts and `options` that way), top
// level or inside `options`. It is a setting, not an outage, so waiting would never help.
const POOLER_REFUSED_PREFIX = 'unsupported startup parameter';

function isConnectionLoss(err: unknown): boolean {
  return err instanceof globalThis.Error && CONNECTION_LOSS_MESSAGES.has(err.message);
}

function field(err: unknown, key: string): string | undefined {
  if (typeof err !== 'object' || err === null) return undefined;
  const value = (err as Record<string, unknown>)[key];
  return typeof value === 'string' ? value : undefined;
}

/**
 * Maps a driver error to a typed store error. Messages carry the SQLSTATE and, for constraint violations, the
 * constraint name only; the driver's own message may hold SQL text or parameters, so it stays in `cause`.
 * `sent` says whether a write was sent before the failure. `transactional`: the statement ran on the caller's
 * transaction, which SureQ never commits, so nothing it sent can be kept without the caller's commit: the outcome is
 * known (`outcomeUnknown: false`), a statement timeout or lock timeout of the caller's is transient, and an aborted or
 * missing transaction is named.
 */
export function mapPgError(err: unknown, operation: string, sent: boolean, details?: Record<string, unknown>, transactional = false): Error {
  if (isSureQError(err)) return err as Error;
  const code = field(err, 'code');
  const extra = details ? { details } : {};
  if (transactional) {
    if (code === SQLSTATE.NO_ACTIVE_TRANSACTION) return new InvalidTransactionError({ reason: 'no-transaction' });
    if (code === SQLSTATE.IN_FAILED_TRANSACTION) {
      return new StoreError(`The caller's transaction is already aborted during ${operation} (${code})`, {
        operation,
        retryable: false,
        outcomeUnknown: false,
        cause: err,
        ...extra,
      });
    }
    if (code === SQLSTATE.QUERY_CANCELED || code === SQLSTATE.LOCK_NOT_AVAILABLE) {
      // A timeout of the caller's, like a deadlock in it: the server is up, so no outage.
      return new StoreError(`A timeout of the caller's transaction ended ${operation} (${code}); it can be retried`, {
        operation,
        retryable: true,
        outcomeUnknown: false,
        cause: err,
        ...extra,
      });
    }
    sent = false;
  }
  if (err instanceof globalThis.Error && err.message === POOL_ENDED_MESSAGE) {
    return new StoreUnavailableError(`The store was closed during ${operation}`, {
      operation,
      retryable: true,
      outcomeUnknown: false,
      cause: err,
      ...extra,
    });
  }
  if (code === SQLSTATE.PROTOCOL_VIOLATION && err instanceof globalThis.Error && err.message.startsWith(POOLER_REFUSED_PREFIX)) {
    return new StoreError(
      `A connection pooler refused the store's connection settings during ${operation} (${code}): behind PgBouncer, pass your own \`pool\` instead of \`connectionString\``,
      { operation, retryable: false, outcomeUnknown: false, cause: err, ...extra },
    );
  }
  if ((code !== undefined && (SERVER_DOWN_CODES.has(code) || code.startsWith(SQLSTATE_CLASS.CONNECTION_EXCEPTION) || SOCKET_CODES.has(code))) || isConnectionLoss(err)) {
    return new StoreUnavailableError(`The store is unavailable during ${operation}${code ? ` (${code})` : ''}`, {
      operation,
      retryable: true,
      outcomeUnknown: sent,
      cause: err,
      ...extra,
    });
  }
  if (isConflict(err)) return conflictError(err, operation, extra);
  if (code !== undefined && TRANSIENT_CODES.has(code)) {
    // The server is up; this call failed. A plain StoreError, so it is no outage. Retryable unless the code is lasting.
    const lasting = LASTING_CODES.has(code);
    return new StoreError(`The store failed during ${operation} (${code})${lasting ? '' : '; it can be retried'}`, {
      operation,
      retryable: !lasting,
      outcomeUnknown: sent,
      cause: err,
      ...extra,
    });
  }
  if (code !== undefined && code.startsWith(SQLSTATE_CLASS.INTEGRITY_CONSTRAINT_VIOLATION)) {
    const constraint = field(err, 'constraint');
    return new StoreError(
      `Constraint${constraint ? ` "${constraint}"` : ''} was violated during ${operation} (${code})`,
      { operation, retryable: false, outcomeUnknown: false, cause: err, ...extra },
    );
  }
  return new StoreError(`The store failed during ${operation}${code ? ` (${code})` : ''}`, {
    operation,
    retryable: false,
    outcomeUnknown: false,
    cause: err,
    ...extra,
  });
}

/**
 * A conflict with concurrent writes: the statement or transaction was rolled back whole after its tries (see
 * sql/query.ts), so nothing was kept. Contention, not an outage: a plain retryable StoreError.
 */
export function conflictError(err: unknown, operation: string, extra: { details?: Record<string, unknown> } = {}): StoreError {
  const code = field(err, 'code');
  return new StoreError(`Transaction conflict during ${operation}${code ? ` (${code})` : ''}; it can be retried`, {
    operation,
    retryable: true,
    outcomeUnknown: false,
    cause: err,
    ...extra,
  });
}
