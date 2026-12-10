import { MemoryStore, type JobRecord, type ListByIdsRequest, type ListRequest, type Scope } from '@sureq/core';
import { inject } from './inject.js';

// Declares listIds but answers a job for an id that has none.
class ListIdsReturnsMissing extends MemoryStore {
  override async list(scope: Scope, req: ListRequest | ListByIdsRequest): Promise<JobRecord[]> {
    const found = await super.list(scope, req);
    if (!('ids' in req) || found.length === 0) return found;
    const have = new Set(found.map((j) => j.id));
    const missing = req.ids.find((id) => !have.has(id));
    return missing === undefined ? found : [...found, { ...found[0]!, id: missing }];
  }
}

export const listIdsReturnsMissing = inject(
  'listIdsReturnsMissing',
  ['list'],
  ['listids: unknown ids are left out', 'listids: 1000 ids in one call'],
  ListIdsReturnsMissing,
);
