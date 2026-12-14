import { MemoryStore, type JobRecord, type Scope } from '@sureq/core';

export const scope: Scope = { namespace: 'ns', queue: 'q' };

/** A full job record as a real store writes it: a fresh add on MemoryStore, read back. */
export async function freshRecord(id = 'a'): Promise<JobRecord> {
  const store = new MemoryStore();
  await store.open();
  try {
    await store.add(scope, [{ id, data: '1', formatVersion: 1, maxAttempts: 1 }]);
    const rec = await store.get(scope, id);
    if (!rec) throw new Error('the added job is missing');
    return rec;
  } finally {
    await store.close();
  }
}
