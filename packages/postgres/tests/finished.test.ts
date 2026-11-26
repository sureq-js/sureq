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
async function waiter(
  mode: Mode,
  ns: string,
  finishedPollMs = 1000,
): Promise<Queue> {
  if (mode === "notifications on") return pod(ns, {}, finishedPollMs);
  if (mode === "listen off") return pod(ns, { listen: false }, finishedPollMs);
  const via = await proxy(url);
  proxies.push(via);
  const q = pod(ns, { listen: { connectionString: via.url } }, finishedPollMs);
  await via.cut();
  return q;
}

const MODES: Mode[] = ["notifications on", "listen off", "notifications lost"];

describe.each(MODES)("finished and job.on on postgres, %s", (mode) => {
  it("finished: resolves with result when job completes on another pod", async () => {
    const ns = `ns-${randomUUID()}`;
    const a = await waiter(mode, ns);
    const b = pod(ns);
    b.process(async (job) => ({ doubled: (job.data as number) * 2 }));
    const { job } = await a.add(21);
    await expect(job.finished({ timeoutMs: 20_000 })).resolves.toEqual({
      doubled: 42,
    });
  }, 30_000);

  it("finished: rejects JobFailedError with restored cause when job fails", async () => {
    const ns = `ns-${randomUUID()}`;
    const a = await waiter(mode, ns);
    const b = pod(ns);
    b.process(async () => {
      throw new Error("outer", { cause: new Error("inner") });
    });
    const { job } = await a.add(1, { maxAttempts: 1 });
    const e = await job
      .finished({ timeoutMs: 20_000 })
      .catch((err: unknown) => err);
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
    await sleep(100);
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
    const pods = [
      pod(ns, {}, POLL),
      pod(ns, {}, POLL),
      pod(ns, { listen: false }, POLL),
      pod(ns, {}, POLL),
    ];
    const ranAt = new Map<string, number>();
    pods[0]!.process(
      async (job) => {
        await sleep(Math.floor(Math.random() * 20));
        ranAt.set(job.id, Date.now());
        return job.data;
      },
      { concurrency: 20 },
    );
    const added: Job[] = [];
    for (let i = 0; i < 200; i++) added.push((await pods[i % 4]!.add(i)).job);
    const settles = new Map<string, number[]>();
    const waits: Promise<void>[] = [];
    for (const job of added) {
      for (const p of pods) {
        waits.push(
          (async () => {
            const handle = (await p.getJob(job.id))!;
            const value = await handle.finished({ timeoutMs: 45_000 });
            expect(value).toBe(job.data);
            const list = settles.get(`${job.id}`) ?? [];
            list.push(Date.now());
            settles.set(`${job.id}`, list);
          })(),
        );
      }
    }
    await Promise.all(waits);
    let worst = 0;
    for (const job of added) {
      const times = settles.get(job.id)!;
      expect(times).toHaveLength(4);
      for (const t of times) worst = Math.max(worst, t - ranAt.get(job.id)!);
    }
    // finishedPollMs with its 20 % jitter, plus the store write and scheduling
    expect(worst).toBeLessThanOrEqual(POLL * 1.2 + 500);
  }, 90_000);
});
