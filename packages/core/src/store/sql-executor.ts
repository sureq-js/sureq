/**
 * What the store needs of a caller's transaction handle: a way to run one SQL statement. A `pg` client or pool client
 * that already began a transaction fits; core imports nothing from a driver.
 * @public
 */
export interface SqlExecutor {
  /** Run one statement with optional positional values; resolves to the result rows and the affected row count. */
  query(text: string, values?: unknown[]): Promise<{ rows: unknown[]; rowCount: number | null }>;
}
