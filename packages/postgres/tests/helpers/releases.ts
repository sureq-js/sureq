import { Queue, type FormatSupport, type QueueOptions } from '@sureq/core';
// Test-only deep imports. The vitest config and tsconfig alias `@sureq/core` to core's source, so these are the very
// modules the Queue above uses: one client registry, one format table. The test asserts that `clientFor` answers the
// queue's own client before relying on it.
import { FORMAT_SUPPORT } from '../../../core/src/format/support.js';
import { RECHECK_MS } from '../../../core/src/format/watch.js';
import { clientFor } from '../../../core/src/store/client.js';
import { PostgresStore } from '../../src/store.js';

export { clientFor, RECHECK_MS };

export type Release = FormatSupport & { sureqVersion: string };

/** A simulated SureQ release: its format support and version string. */
export const release = (over: Partial<FormatSupport> & { sureqVersion: string }): Release => ({ ...FORMAT_SUPPORT, ...over });

/** Expand release: still writes 1, already reads 2. */
export const K = release({ current: 1, minReadable: 1, maxReadable: 2, sureqVersion: '0.4.0' });
/** Switch release: writes 2, reads 1 and 2. */
export const K1 = release({ current: 2, minReadable: 1, maxReadable: 2, sureqVersion: '0.5.0' });
/** A release that reads only format 1. */
export const OLD = release({ current: 1, minReadable: 1, maxReadable: 1, sureqVersion: '0.3.0' });

/** One pod's backend: the database and the migrated schema every pod shares. */
export type Backend = { url: string; schema: string };

/**
 * A pod of release `rel`: a Queue on its own PostgresStore over the shared schema. Core keeps one client per store
 * object, so the pod has its own client and so its own format support.
 */
export function podOn(db: Backend, rel: Release, opts: QueueOptions & { name?: string } = {}): { queue: Queue; store: PostgresStore } {
  const { name = 'fmt', ...rest } = opts;
  const store = new PostgresStore({ connectionString: db.url, schema: db.schema });
  clientFor(store).__formatSupport = { ...rel };
  const queue = new Queue(name, { logger: false, ...rest, store });
  return { queue, store };
}
