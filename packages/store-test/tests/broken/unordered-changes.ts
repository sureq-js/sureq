import { MemoryStore, type ChangedSinceRequest, type ChangedSinceResult, type Scope } from '@sureq/core';
import { inject } from './inject.js';

// Each page of the change feed comes newest first.
class UnorderedChanges extends MemoryStore {
  override async changedSince(scope: Scope, req: ChangedSinceRequest): Promise<ChangedSinceResult> {
    const res = await super.changedSince(scope, req);
    return res.expired ? res : { ...res, changes: [...res.changes].reverse() };
  }
}

export const unorderedChanges = inject('unorderedChanges', ['changedSince'], ['changefeed: changes come in change order with a resumable cursor'], UnorderedChanges);
