import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import pg from "pg";
import {
  JobCancelledError,
  JobFailedError,
  Queue,
  QueueClosedError,
  type Job,
  type JobEvent,
} from "@sureq/core";
import { migrate } from "../src/migrations/runner.js";
import { PostgresStore, type PostgresStoreOptions } from "../src/index.js";
import { dropSchema, freshSchema, pgUrl } from "./helpers/pg.js";
import { proxy } from "./helpers/proxy.js";

// finished() and job.on across pods: each pod is a Queue on its own PostgresStore over one schema. The waiting pod
// hears notifications (on), has none to hear (listen: false), or loses every one of them (its listener is cut).

let url: string;
let pool: pg.Pool;
let schema: string;
const stores: PostgresStore[] = [];
const queues: Queue[] = [];
const proxies: Array<{ end: () => Promise<void> }> = [];

beforeAll(async () => {
  url = await pgUrl();
  pool = new pg.Pool({ connectionString: url, max: 4 });
  schema = freshSchema("finished");
  await migrate({ pool, schema });
});

afterAll(async () => {
  try {
    await Promise.all(queues.map((q) => q.close()));
    await Promise.all(stores.map((s) => s.close()));
    await Promise.all(proxies.map((p) => p.end()));
    await dropSchema(url, schema);
  } finally {
    await pool.end();
  }
});

const sleep = (ms: number): Promise<void> =>
  new Promise((r) => setTimeout(r, ms));

async function eventually(
  check: () => boolean | Promise<boolean>,
  ms = 10_000,
): Promise<boolean> {
  const end = Date.now() + ms;
  for (;;) {
    if (await check()) return true;
    if (Date.now() > end) return false;
    await sleep(10);
  }
}

/** One pod: a store of its own on the shared schema and a queue on it. */
function pod(
  namespace: string,
  store: Partial<PostgresStoreOptions> = {},
  finishedPollMs?: number,
): Queue {
  const s = new PostgresStore({
    connectionString: url,
    schema,
    ...store,
  } as PostgresStoreOptions);
  stores.push(s);
  const queue = new Queue("q", {
    store: s,
    namespace,
    logger: false,
    events: {
      pollIntervalMs: 250,
      ...(finishedPollMs === undefined ? {} : { finishedPollMs }),
    },
  });
  queues.push(queue);
  return queue;
}

type Mode = "notifications on" | "listen off" | "notifications lost";

/** The pod that waits, set up for `mode`; when the mode is lost its listener goes through a proxy that refuses every connection, so no notification arrives and the hub polls. */
async function waiter(mode: Mode, ns: string): Promise<Queue> {
  // With notifications on, the safety poll is far too slow to explain a settle: only a notification can.
  if (mode === "notifications on") return pod(ns, {}, 60_000);
  const finishedPollMs = 1000;
  if (mode === "listen off") return pod(ns, { listen: false }, finishedPollMs);
  const via = await proxy(url);
  proxies.push(via);
  const q = pod(ns, { listen: { connectionString: via.url } }, finishedPollMs);
  await via.cut();
  return q;
}

/** Proves the waiting pod is on the path its mode names; call once something waits on it, since the hub connects on demand. */
async function expectPath(q: Queue, mode: Mode): Promise<void> {
  if (mode === "notifications on") {
    expect(await eventually(() => q.cluster.status().connected)).toBe(true);
    expect(q.cluster.status()).toMatchObject({
      mode: "notify",
      connected: true,
    });
  } else {
    expect(await eventually(() => q.cluster.status().mode === "polling")).toBe(
      true,
    );
  }
}

const MODES: Mode[] = ["notifications on", "listen off", "notifications lost"];

describe.each(MODES)("finished and job.on on postgres, %s", (mode) => {
  it("finished: resolves with result when job completes on another pod", async () => {
    const ns = `ns-${randomUUID()}`;
    const a = await waiter(mode, ns);
    const b = pod(ns);
    const { job } = await a.add(21);
    const done = job.finished({ timeoutMs: 20_000 });
    await expectPath(a, mode);
    // The job only runs once the waiter is registered and its path is up.
    const started = Date.now();
    b.process(async (j) => ({ doubled: (j.data as number) * 2 }));
    await expect(done).resolves.toEqual({ doubled: 42 });
    // Far below the 60 s safety poll: only a notification explains it.
    if (mode === "notifications on")
      expect(Date.now() - started).toBeLessThan(10_000);
  }, 30_000);

  it("finished: rejects JobFailedError with restored cause when job fails", async () => {
    const ns = `ns-${randomUUID()}`;
    const a = await waiter(mode, ns);
    const b = pod(ns);
    const { job } = await a.add(1, { maxAttempts: 1 });
    const failing = job
      .finished({ timeoutMs: 20_000 })
      .catch((err: unknown) => err);
    await expectPath(a, mode);
    b.process(async () => {
      throw new Error("outer", { cause: new Error("inner") });
    });
    const e = await failing;
    expect(e).toBeInstanceOf(JobFailedError);
    expect((e as JobFailedError).error).toMatchObject({ message: "outer" });
    expect((e as JobFailedError).cause).toMatchObject({ message: "outer" });
    expect(((e as JobFailedError).cause as Error).cause).toMatchObject({
      message: "inner",
    });
  }, 30_000);

  it("finished: cancelled job rejects JobCancelledError", async () => {
    const ns = `ns-${randomUUID()}`;
    const a = await waiter(mode, ns);
    const b = pod(ns);
    const { job } = await a.add(1, { delay: 600_000 });
    const waiting = job.finished({ timeoutMs: 20_000 });
    waiting.catch(() => {});
    await expectPath(a, mode);
    expect(await b.cancel(job.id)).toMatchObject({ cancelled: true });
    await expect(waiting).rejects.toBeInstanceOf(JobCancelledError);
  }, 30_000);

  it("finished: waiter pod restart can re-attach with getJob(id).finished()", async () => {
    const ns = `ns-${randomUUID()}`;
    const a = await waiter(mode, ns);
    const { job } = await a.add(7);
    const first = job.finished({ timeoutMs: 20_000 });
    first.catch(() => {});
    await a.close();
    await expect(first).rejects.toBeInstanceOf(QueueClosedError);
    const restarted = await waiter(mode, ns);
    const handle = (await restarted.getJob(job.id))!;
    const again = handle.finished({ timeoutMs: 20_000 });
    await expectPath(restarted, mode);
    pod(ns).process(async (j) => `after restart ${String(j.data)}`);
    await expect(again).resolves.toBe("after restart 7");
  }, 40_000);

  it("jobevents: job.on receives active, completed, failed from another pod", async () => {
    const ns = `ns-${randomUUID()}`;
    const a = await waiter(mode, ns);
    const b = pod(ns);
    const ok = (await a.add("ok")).job;
    const bad = (await a.add("bad", { maxAttempts: 1 })).job;
    const seen: JobEvent[] = [];
    for (const j of [ok, bad])
      for (const ev of ["active", "completed", "failed"] as const)
        j.on(ev, (e) => void seen.push(e));
    await expectPath(a, mode);
    // Without notifications the pod sees states by polling, so a job has to stay active long enough to be seen.
    b.process(async (j) => {
      await sleep(900);
      if (j.data === "bad") throw new Error("bad job");
      return 1;
    });
    const of = (job: Job) =>
      seen.filter((e) => e.jobId === job.id).map((e) => e.event);
    expect(
      await eventually(
        () => of(ok).includes("completed") && of(bad).includes("failed"),
        20_000,
      ),
    ).toBe(true);
    await sleep(300);
    expect(of(ok)).toEqual(["active", "completed"]);
    expect(of(bad)).toEqual(["active", "failed"]);
  }, 30_000);
});

describe("finished on postgres, under load", () => {
  it("finished: waiters on 4 pods all settle exactly once and none past finishedPollMs after completion", async () => {
    const ns = `ns-${randomUUID()}`;
    const POLL = 1000;
    const JOBS = 200;
    const pods = [
      pod(ns, {}, POLL),
      pod(ns, {}, POLL),
      pod(ns, { listen: false }, POLL),
      pod(ns, {}, POLL),
    ];
    const ids: string[] = [];
    for (let i = 0; i < JOBS; i++) ids.push((await pods[i % 4]!.add(i)).job.id);
    // Every waiter is registered on every pod before any job can run.
    const counts = new Map<string, number>();
    const lateness: number[] = [];
    const ranAt = new Map<string, number>();
    const waits: Promise<void>[] = [];
    for (const [p, q] of pods.entries()) {
      for (const [i, id] of ids.entries()) {
        const handle = (await q.getJob(id))!;
        waits.push(
          handle.finished({ timeoutMs: 45_000 }).then((value) => {
            expect(value).toBe(i);
            const key = `${p}:${id}`;
            counts.set(key, (counts.get(key) ?? 0) + 1);
            lateness.push(Date.now() - ranAt.get(id)!);
          }),
        );
      }
    }
    // Fixed per-job durations keep the load the same on every run.
    pods[0]!.process(
      async (job) => {
        await sleep(((job.data as number) % 5) * 4);
        ranAt.set(job.id, Date.now());
        return job.data;
      },
      { concurrency: 20 },
    );
    await Promise.all(waits);
    // No waiter settles a second time.
    await sleep(1500);
    expect(counts.size).toBe(pods.length * JOBS);
    expect([...counts.values()].every((n) => n === 1)).toBe(true);
    expect(lateness).toHaveLength(pods.length * JOBS);
    // finishedPollMs with its 20 % jitter, plus a margin for the store write and a slow machine
    expect(Math.max(...lateness)).toBeLessThanOrEqual(POLL * 1.2 + 1500);
  }, 90_000);
});
