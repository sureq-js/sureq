import { SHIPPED, type Migration } from './migrations/files.js';

/** The schema versions a build works with. */
export interface SchemaCompat {
  /** The lowest schema version this build runs on. */
  readonly required: number;
  /** The highest schema version this build's migrations write. */
  readonly writes: number;
  /**
   * The newest schema version this build knows. A newer schema is still accepted when every newer migration is
   * additive, so it leaves `min_reader_version` at or below this value.
   */
  readonly supportedMax: number;
}

/** The compatibility of a migration set: a build always opens the schema its own migrations write. */
export function compatOf(migrations: readonly Migration[]): SchemaCompat {
  const writes = Math.max(...migrations.map((m) => m.version));
  return { required: 1, writes, supportedMax: writes };
}

/**
 * The schema versions this build works with: it needs at least `required`, writes up to `writes`, and knows versions up
 * to `supportedMax`; a newer schema is still accepted when every newer migration is additive.
 */
export const schemaCompat: SchemaCompat = compatOf(SHIPPED);
