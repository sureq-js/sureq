import { expectTypeOf, test } from 'vitest';
import { defineCapabilities, type StoreCapabilities } from '../../src/index.js';

test('capabilities: StoreCapabilities lists the six current flags, the later flags and limits', () => {
  expectTypeOf<keyof StoreCapabilities>().toEqualTypeOf<
    'transactions' | 'skipLocked' | 'notify' | 'ttl' | 'durable' | 'shared' | 'claimConstraints' | 'boundedAdd' | 'flows' |
    'logs' | 'archive' | 'audit' | 'metricsHistory' | 'changeFeed' | 'externalTransaction' | 'migrations' | 'singleNode' |
    'patch' | 'deadlines' | 'queueRecords' | 'listIds' | 'events' | 'limits'
  >();
  expectTypeOf<StoreCapabilities['ttl']>().toEqualTypeOf<boolean>();
  expectTypeOf<StoreCapabilities['limits']>().toEqualTypeOf<{ readonly maxIdBytes: number; readonly maxClaimLimit: number }>();
  expectTypeOf(defineCapabilities).returns.toExtend<StoreCapabilities>();
  // a store written before the later flags states its capabilities without them
  const oneZero: StoreCapabilities = {
    transactions: true, skipLocked: true, notify: false, ttl: false, durable: true, shared: false, claimConstraints: false,
    boundedAdd: false, flows: false, logs: false, archive: false, audit: false, metricsHistory: false, changeFeed: false,
    externalTransaction: false, migrations: false, singleNode: false, patch: false, deadlines: false, queueRecords: false,
    limits: { maxIdBytes: 255, maxClaimLimit: 1000 },
  };
  void oneZero;
  expectTypeOf(defineCapabilities({}).listIds).toEqualTypeOf<boolean>();
  expectTypeOf(defineCapabilities({}).events).toEqualTypeOf<boolean>();
  defineCapabilities({});
  defineCapabilities({ limits: { maxIdBytes: 64 } });
  // @ts-expect-error a flag is boolean
  defineCapabilities({ transactions: 1 });
  // @ts-expect-error a limit is a number
  defineCapabilities({ limits: { maxIdBytes: '64' } });
});
