import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { StoreRequestError } from '@sureq/core';
import type { ClaimRequest, NewJob, Scope } from '@sureq/core';
import { migrate } from '../src/migrations/runner.js';
import { PostgresStore } from '../src/store.js';
import { dropSchema, freshSchema, pgUrl } from './helpers/pg.js';

let url: string;
let schema: string;
let store: PostgresStore;

beforeAll(async () => {
  url = await pgUrl();
  schema = freshSchema('validate');
  await migrate({ connectionString: url, schema });
  store = new PostgresStore({ connectionString: url, schema, listen: false, wakeCoalesceMs: 0 });
  await store.open({ publish: true });
});

afterAll(async () => {
  try {
    await store.close();
  } finally {
    await dropSchema(url, schema);
  }
});

const job = (): NewJob => ({ id: randomUUID(), data: '{}', formatVersion: 1, maxAttempts: 3 });
const claim = (over: Partial<ClaimRequest> = {}): ClaimRequest => ({ workerId: 'w1', limit: 1, leaseMs: 30_000, claimId: randomUUID(), ...over });
const refused = async (p: Promise<unknown>): Promise<void> => {
  await expect(p).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
  await p.catch((e: unknown) => expect(e).toBeInstanceOf(StoreRequestError));
};

describe('validate', () => {
  it('validate: a queue name over 255 bytes is refused before any write', async () => {
    await refused(store.add({ namespace: 'ns', queue: 'q'.repeat(256) }, [job()]));
    await refused(store.add({ namespace: 'ns', queue: 'é'.repeat(128) }, [job()]));
  });

  it('validate: a 255-byte queue name still adds and publishes', async () => {
    const sc: Scope = { namespace: `ns-${randomUUID()}`, queue: 'q'.repeat(255) };
    const out = await store.add(sc, [job()]);
    expect(out[0]?.status).toBe('added');
  });

  it('validate: a NUL in a queue name is refused', async () => {
    await refused(store.add({ namespace: 'ns', queue: 'a\0b' }, [job()]));
  });

  it('validate: a lone surrogate in a namespace is refused', async () => {
    await refused(store.add({ namespace: 'sur\ud800', queue: 'q' }, [job()]));
    await refused(store.stats({ namespace: 'ns', queue: 'sur\udbff' }, {}));
  });

  it('validate: a NUL in a claim name filter is refused', async () => {
    const sc: Scope = { namespace: 'ns', queue: 'q' };
    await refused(store.claim(sc, claim({ names: ['a\0b'] })));
    await refused(store.claim(sc, claim({ names: ['x'.repeat(256)] })));
  });

  it('validate: a worker id over 255 bytes is refused', async () => {
    await refused(store.claim({ namespace: 'ns', queue: 'q' }, claim({ workerId: 'w'.repeat(256) })));
  });
});
