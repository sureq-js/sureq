import { MemoryStore, type ClaimRequest, type ClaimResult, type Scope } from '@sureq/core';
import { describe, expect, it } from 'vitest';
import { runAgainst } from './helpers/run-against.js';

const TITLE = 'lease: renew and sweep race — exactly one wins';
const JOBS = 20;
// Store time the claims of one race use up in all: twice the suite's lease, spread evenly over the claims.
const CLAIMS_TAKE_MS = 2000;

// A correct store whose claims are slow: each one moves the store's clock forward, as if the claim had waited on a
// busy database, without the test really waiting. Nothing else about it differs from the memory store.
class SlowClaims extends MemoryStore {
  readonly #time: { offset: number };

  constructor(time = { offset: 0 }) {
    super({ clock: () => Date.now() + time.offset });
    this.#time = time;
  }

  override async claim(scope: Scope, req: ClaimRequest): Promise<ClaimResult> {
    const res = await super.claim(scope, req);
    this.#time.offset += CLAIMS_TAKE_MS / JOBS;
    return res;
  }
}

describe('slow claims', { timeout: 60_000 }, () => {
  it('the renew and sweep race passes against a correct store whose claims are slow', async () => {
    const r = await runAgainst(() => new SlowClaims(), [TITLE], { iterations: JOBS });
    expect(r.errors[TITLE], 'no error').toBeUndefined();
    expect(r.passed).toEqual([TITLE]);
  });
});
