/**
 * The signed 32-bit integer range. Counts and versions stay inside it on every store, so a value the memory store
 * accepts also fits a database store's `integer` column.
 */
export const INT32_MIN = -2_147_483_648;
export const INT32_MAX = 2_147_483_647;
