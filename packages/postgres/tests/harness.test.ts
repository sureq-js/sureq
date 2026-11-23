import { describe, expect, it } from 'vitest';
import { freshSchema, pgUrl, serverVersionNum } from './helpers/pg.js';

describe('harness', () => {
  it('a Postgres of version 15 or newer is reachable and schemas are isolated', async () => {
    expect(freshSchema()).not.toBe(freshSchema());
    expect(freshSchema('abc')).toMatch(/^sq_abc_[0-9a-f]{8}$/);
    expect(await serverVersionNum(await pgUrl())).toBeGreaterThanOrEqual(150000);
  });
});
