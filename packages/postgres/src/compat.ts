import { SHIPPED } from './migrations/files.js';

/** The schema versions a build works with. */
export interface SchemaCompat {
  /** The lowest schema version this build runs on. */
  readonly required: number;
  /** The highest schema version this build's migrations write. */
  readonly writes: number;
  /** The highest schema version this build tolerates, as long as the newer migrations are additive. */
  readonly supportedMax: number;
}

const writes = Math.max(...SHIPPED.map((m) => m.version));

/** The schema versions this build works with: it needs at least `required`, writes up to `writes`, and tolerates newer additive ones up to `supportedMax`. */
export const schemaCompat: SchemaCompat = { required: 1, writes, supportedMax: 1 };
