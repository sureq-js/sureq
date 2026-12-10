import pg from 'pg';
import { vi } from 'vitest';

/**
 * Records the text of every query any `pg` client sends while `run` executes, pool clients included (a pool's
 * `query` goes through `Client.prototype.query`). The spy is removed afterwards, also on failure.
 */
export async function recordSql<T>(run: () => Promise<T>): Promise<{ result: T; sql: string[] }> {
  const sql: string[] = [];
  const original = pg.Client.prototype.query;
  const spy = vi.spyOn(pg.Client.prototype, 'query').mockImplementation(function (this: pg.Client, ...args: unknown[]) {
    const first = args[0];
    const text = typeof first === 'string' ? first : (first as { text?: unknown } | null)?.text;
    if (typeof text === 'string') sql.push(text);
    return (original as (...a: unknown[]) => unknown).apply(this, args) as never;
  });
  try {
    return { result: await run(), sql };
  } finally {
    spy.mockRestore();
  }
}

export const DDL = /\b(CREATE|ALTER|DROP)\b/i;
