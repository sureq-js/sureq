// One process of kill.test.ts: node --import tsx pod.ts <file> <name>. Adds jobs, runs jobs, and prints a line for every
// write the store acknowledged, until it is killed or told to drain (a line on stdin), which ends it once the queue is empty.
import type { NewJob } from '@sureq/core';
import { createSqliteStore } from '../../src/index.js';

const [path, name] = process.argv.slice(2) as [string, string];
const s = { namespace: 'ns', queue: 'q' };
const store = createSqliteStore({ path, busyTimeoutMs: 30_000 });
const say = (line: string): void => void process.stdout.write(`${line}\n`);

let draining = false;
process.stdin.once('data', () => (draining = true));

await store.open();
say('open');
for (let i = 0; ; i++) {
  if (!draining) {
    const jobs = [0, 1, 2].map((k): NewJob => ({ id: `${name}-${i}-${k}`, data: '1', formatVersion: 1, maxAttempts: 50 }));
    await store.add(s, jobs, { atomic: true });
    say(`added ${jobs.map((j) => j.id).join(' ')}`);
  }
  const { jobs } = await store.claim(s, { workerId: name, claimId: `${name}-${i}`, limit: 4, leaseMs: 400 });
  for (const j of jobs) if ((await store.complete(s, { id: j.id, token: j.token, result: null })).ok) say(`done ${j.id}`);
  await store.sweep(s, { limit: 100, maxCrashes: 1000, failError: '{}', poisonError: '{}' });
  // the store's calls finish in microtasks: let the loop read stdin
  await new Promise((r) => setTimeout(r, draining && jobs.length === 0 ? 50 : 0));
  if (draining && jobs.length === 0) {
    const { waiting, delayed, active } = await store.counts(s);
    if (waiting + delayed + active === 0) break;
  }
}
await store.close();
process.exit(0);
