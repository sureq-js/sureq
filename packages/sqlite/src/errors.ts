import { StoreError, StoreUnavailableError } from '@sureq/core';

/** Disk full, unreadable or unopenable: the store may come back, so core waits for it and tries again. */
const OUTAGE = /^SQLITE_(FULL|IOERR|CANTOPEN|READONLY)/;

const codeOf = (err: unknown): string | undefined => {
  const code = err instanceof Error ? (err as { code?: unknown }).code : undefined;
  return typeof code === 'string' && code.startsWith('SQLITE_') ? code : undefined;
};

export const isBusy = (err: unknown): boolean => codeOf(err)?.startsWith('SQLITE_BUSY') === true;

/**
 * A typed store error for an error of the driver; any other error comes back unchanged. `committing` says the COMMIT
 * itself failed, the one step after which a write may have been kept.
 */
export function mapError(err: unknown, operation: string, committing = false): unknown {
  const code = codeOf(err);
  if (code === undefined) return err;
  const opts = { operation, outcomeUnknown: committing, cause: err };
  // Another process held the write lock for the whole wait: contention, not an outage.
  if (isBusy(err)) return new StoreError(`The database file stayed locked during ${operation} (${code}); it can be retried`, { ...opts, retryable: true });
  if (OUTAGE.test(code)) return new StoreUnavailableError(`The database file is unavailable during ${operation} (${code})`, { ...opts, retryable: true });
  return new StoreError(`The store failed during ${operation} (${code})`, { ...opts, retryable: false });
}
