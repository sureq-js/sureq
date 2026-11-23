/**
 * The statement clock: a CTE named `c` with one column `t`, read once per statement and referenced as
 * `(SELECT t FROM c)`. A materialised CTE runs once, so every comparison and write in the statement sees the same
 * instant, and the scalar subselect stays usable as an index condition. `now()` is never used: it is the start of
 * the transaction, not of the statement.
 *
 * With a test clock its value is appended to `params` and read from there instead of the database.
 */
export function clockCte(params: unknown[], clock?: () => number): string {
  if (!clock) return 'c AS MATERIALIZED (SELECT clock_timestamp() AS t)';
  params.push(clock());
  return `c AS MATERIALIZED (SELECT to_timestamp($${params.length} / 1000.0) AS t)`;
}

/** An instant column as integer epoch milliseconds, computed in SQL. */
export function epochMs(expr: string): string {
  return `(extract(epoch from ${expr}) * 1000)::bigint`;
}
