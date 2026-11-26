import { MemoryStore, StoreRequestError, defineCapabilities, type AddOutcome, type NewJob, type Scope, type SqlExecutor } from '@sureq/core';
import type { ExternalTransactions, TestTransaction } from '../../src/types.js';

// Declares externalTransaction but writes at once, as if the handle were not there.
export class IgnoresTransaction extends MemoryStore {
  override readonly capabilities = defineCapabilities({ ...new MemoryStore().capabilities, externalTransaction: true });
  override async add(scope: Scope, jobs: NewJob[], opts?: { atomic?: boolean; transaction?: SqlExecutor }): Promise<AddOutcome[]> {
    const { transaction: _ignored, ...rest } = opts ?? {};
    return super.add(scope, jobs, rest);
  }
}

// Declares no externalTransaction and refuses a handle of the wrong shape, but writes at once with a real one.
export class ChecksHandleShapeOnly extends MemoryStore {
  override async add(scope: Scope, jobs: NewJob[], opts?: { atomic?: boolean; transaction?: SqlExecutor }): Promise<AddOutcome[]> {
    const { transaction, ...rest } = opts ?? {};
    if (transaction !== undefined && typeof (transaction as { query?: unknown }).query !== 'function') {
      throw new StoreRequestError('add: transaction is not a handle', { operation: 'add' });
    }
    return super.add(scope, jobs, rest);
  }
}

/** Handles that answer every statement with no rows, and transactions that end without doing anything. */
export function noopTransactions(): ExternalTransactions {
  const handle: SqlExecutor = { query: async () => ({ rows: [], rowCount: 0 }) };
  const tx = async (): Promise<TestTransaction> => ({ handle, commit: async () => {}, rollback: async () => {} });
  return { begin: tx, foreign: tx, autocommit: async () => ({ handle, close: async () => {} }) };
}
