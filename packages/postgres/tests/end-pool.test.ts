import { describe, expect, it } from 'vitest';
import type { Pool } from 'pg';
import { END_GRACE_MS, endPool } from '../src/connection.js';

describe('endPool', () => {
  it('returns within the deadline and the grace period when the pool never finishes ending', async () => {
    // No private fields to force-end: only the grace period can end the wait.
    const pool = { waitingCount: 0, end: () => new Promise<void>(() => {}) } as unknown as Pool;
    const deadline = 100;
    const started = Date.now();
    await endPool(pool, deadline);
    const took = Date.now() - started;
    expect(took).toBeGreaterThanOrEqual(deadline);
    expect(took).toBeLessThan(deadline + END_GRACE_MS + 500);
  });

  it('does not leave an unhandled rejection when a late end() fails', async () => {
    let fail: (e: Error) => void = () => {};
    const pool = { waitingCount: 0, end: () => new Promise<void>((_, reject) => (fail = reject)) } as unknown as Pool;
    const seen: unknown[] = [];
    const on = (e: unknown): number => seen.push(e);
    process.on('unhandledRejection', on);
    try {
      await endPool(pool, 10);
      fail(new Error('late'));
      await new Promise((r) => setTimeout(r, 50));
    } finally {
      process.off('unhandledRejection', on);
    }
    expect(seen).toEqual([]);
  });
});
