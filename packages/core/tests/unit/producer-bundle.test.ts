import { gzipSync } from 'node:zlib';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';
import { beforeAll, describe, expect, it } from 'vitest';

/**
 * The gzipped size the minified producer bundle may reach. First set to the measured size plus 10 % (36 519); raised
 * to 36 864 when the merge, reconnect, logger and serializeError fixes took the bundle from 36 399 to 36 677; raised
 * to 37 120 when the store-contract additions (reserved fields, release reasons, later capability flags, version
 * and migration errors) joined those fixes, at 37 002; raised to 37 500 when the events options, the per-store publish setting and the pod id took it to 37 330; raised
 * to 37 800 when the client's event subscription passthrough and the CLUSTER_EVENTS_UNAVAILABLE health warning took it to 37 514; raised
 * to 37 900 when reading jobs by id (`listByIds`) took it to 37 893; raised to 38 100 when JobFailedError and
 * FinishedTimeoutError joined the producer entry, at 38 037; raised to 42 700 when `job.finished()` and `job.on` on a
 * producer brought in the cluster hub, its change-feed poller and the waiter and watcher registries, at 42 663;
 * raised to 43 000 when the watchers' check of ended jobs and the waiters' signal validation took it to 42 973;
 * raised to 43 100 when that check delivered the terminal event from the stored record, at 43 026.
 * Raised to 43 300 for the error class of a caller transaction handle, at 43 273; raised to 43 800 when `add` and
 * `addBulk` took a caller transaction (the handle check, its rules and the local-only publishing), at 43 714; raised to
 * 43 900 when ids and keys refused U+0000 and unpaired surrogates, at 43 887; raised to 44 000 when list pages read an
 * unreadable job with that field empty instead of failing the page, at 43 973; raised to 44 100 when time units,
 * shared error codes and the retention and backoff defaults became named constants, at 44 038.
 * Little headroom is left: re-measure before the next raise.
 */
export const PRODUCER_BUDGET_BYTES = 44_100;

const packageRoot = fileURLToPath(new URL('../..', import.meta.url));
/** Worker-side modules the producer entry must never pull in. The cluster hub is in: a producer's finished() and job.on use it. */
const FORBIDDEN = [
  'src/worker/', 'src/queue/queue.ts', 'src/scheduler/scheduler.ts', 'src/worker/batch.ts', 'src/metrics/metrics.ts', 'src/metrics/alerts.ts',
  'src/registry/heartbeat.ts', 'src/registry/skew.ts', 'src/format/watch.ts', 'src/store/memory/memory-store.ts', 'src/retention/cleaner.ts',
  'src/events/cluster.ts',
];

let inputs: string[] = [];
let gzipped = 0;

beforeAll(async () => {
  const r = await build({
    entryPoints: [fileURLToPath(new URL('../../src/producer.ts', import.meta.url))],
    bundle: true, minify: true, format: 'esm', platform: 'node', target: 'node22', write: false, metafile: true, logLevel: 'silent', absWorkingDir: packageRoot,
  });
  inputs = Object.keys(r.metafile.inputs).sort();
  gzipped = gzipSync(r.outputFiles[0]!.contents).length;
  if (process.env['SUREQ_PRINT_BUNDLE'] === '1') {
    const parts = Object.values(r.metafile.outputs)[0]!.inputs;
    const share = Object.entries(parts).filter(([f]) => f.startsWith('src/scheduler/')).reduce((n, [, v]) => n + v.bytesInOutput, 0);
    console.log(`producer bundle: ${gzipped} bytes gzipped (budget ${PRODUCER_BUDGET_BYTES}); src/scheduler/ ${share} bytes minified\n${inputs.join('\n')}`);
  }
}, 60_000);

describe('producer bundle', () => {
  it('producer: entry point module graph does not import worker, sweeper, scheduler loop or batching modules, and does import the cron parser', () => {
    expect(inputs.filter((f) => FORBIDDEN.some((p) => f.startsWith(p)))).toEqual([]);
    expect(inputs).toEqual(expect.arrayContaining(['src/scheduler/cron.ts', 'src/scheduler/interval.ts']));
  });

  it('producer: bundle size stays under the budget', () => {
    expect(gzipped, `producer bundle is ${gzipped} bytes gzipped`).toBeLessThanOrEqual(PRODUCER_BUDGET_BYTES);
  });
});
