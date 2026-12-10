/**
 * The statement clock: a CTE named `c` with one column `t`, read once per statement and referenced as
 * `(SELECT t FROM c)`. A materialised CTE runs once, so every comparison and write in the statement sees the same
 * instant, and the scalar subselect stays usable as an index condition. `now()` is never used: it is the start of
 * the transaction, not of the statement.
 *
 * With a test clock its value is appended to `params` and read from there instead of the database.
 *
 * `after` names a CTE that runs to its end before the clock is read. A write that first locks its row reads the clock
 * once it holds the lock, so a wait on the lock counts and the statement is judged at the instant it acts.
 */
export function clockCte(params: unknown[], clock?: () => number, after?: string): string {
  const from = after ? ` FROM (SELECT count(*) FROM ${after}) gate` : '';
  if (!clock) return `c AS MATERIALIZED (SELECT clock_timestamp() AS t${from})`;
  params.push(clock());
  return `c AS MATERIALIZED (SELECT to_timestamp($${params.length} / 1000.0) AS t${from})`;
}

/**
 * An instant as integer epoch milliseconds, computed in SQL. Rounded down, never to the nearest: a rounded value can
 * be up to half a millisecond after the instant, so `runAt = now()` would read as not yet due.
 */
export function epochMs(expr: string): string {
  return `floor(extract(epoch from ${expr}) * 1000)::bigint`;
}

/** The statement clock's instant, as `clockCte` defines it. */
export const T = '(SELECT t FROM c)';
/** `T` as integer epoch milliseconds. */
export const NOW_MS = epochMs(T);
