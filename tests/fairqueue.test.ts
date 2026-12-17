import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { AddressInfo } from "node:net";
import { Redis } from "ioredis";
import {
  defineGroupedCommands,
  loadGroupedScripts,
  GroupedDefer,
  GroupedQueue,
  startGroupedWorker,
} from "../src/index.js";
import type { GroupedLogger } from "../src/index.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let url: string;
let redis: ReturnType<typeof defineGroupedCommands>;

const silent: GroupedLogger = { warn: () => {}, error: () => {} };

beforeAll(async () => {
  ({ url, stop } = await startTestRedis());
  redis = defineGroupedCommands(new Redis(url));
  await loadGroupedScripts(redis);
}, 120_000);

afterAll(async () => {
  await redis.quit();
  await stop();
});

beforeEach(async () => {
  await redis.flushall();
});

function queue(opts: Partial<GroupedQueue["options"]> = {}): GroupedQueue {
  return new GroupedQueue(redis, { name: "t", ordered: true, leaseMs: 5000, ...opts });
}

async function add(q: GroupedQueue, id: string, group: string, sub: string, delayMs = 0) {
  return q.add({ id, group, sub, payload: id, delayMs });
}

describe("grouped queue", () => {
  it("is idempotent by id", async () => {
    const q = queue();
    expect(await add(q, "a", "g", "s")).toBe(true);
    expect(await add(q, "a", "g", "s")).toBe(false);
    expect((await q.stats()).awaiting).toBe(1);
  });

  it("serves one item per subgroup at a time, in order, when ordered", async () => {
    const q = queue();
    for (const id of ["1", "2", "3"]) {
      await add(q, id, "g", "conv");
    }
    const first = await q.claim(10);
    expect(first.map((i) => i.id)).toEqual(["1"]);
    expect(await q.claim(10)).toEqual([]);
    await q.ack("1", first[0].token);
    expect((await q.claim(10)).map((i) => i.id)).toEqual(["2"]);
  });

  it("rotates groups so a big group does not hold a small one", async () => {
    const q = queue({ ordered: false });
    for (let i = 0; i < 50; i += 1) {
      await add(q, `big-${i}`, "big", "s");
    }
    await add(q, "small-0", "small", "s");
    const claimed = await q.claim(3);
    expect(claimed.map((i) => i.group)).toContain("small");
  });

  it("alternates groups even when every claim takes a single item", async () => {
    const q = queue({ ordered: false });
    for (let i = 0; i < 20; i += 1) {
      await add(q, `big-${i}`, "big", `s${i}`);
    }
    for (let i = 0; i < 3; i += 1) {
      await add(q, `small-${i}`, "small", `s${i}`);
    }
    const order: Array<string> = [];
    let [item] = await q.claim(1);
    while (item !== undefined && order.length < 6) {
      order.push(item.group);
      [item] = (await q.ackAndPoll(item.id, item.token, 1)).items;
    }
    expect(order).toEqual(["big", "small", "big", "small", "big", "small"]);
  });

  it("admits at claim by the group's bucket", async () => {
    const q = queue({ ordered: false, ratePerSecond: 2, burst: 2 });
    for (let i = 0; i < 10; i += 1) {
      await add(q, `x-${i}`, "num", "s");
    }
    await add(q, "other", "num2", "s");
    const claimed = await q.claim(10);
    expect(claimed.filter((i) => i.group === "num")).toHaveLength(2);
    expect(claimed.filter((i) => i.group === "num2")).toHaveLength(1);
  });

  it("applies a group's own rate over the queue's, and goes back on clear", async () => {
    const q = queue({ ordered: false, ratePerSecond: 2, burst: 2 });
    await q.setGroupRate("big", { ratePerSecond: 100, burst: 5 });
    for (let i = 0; i < 10; i += 1) {
      await add(q, `big-${i}`, "big", `s${i}`);
      await add(q, `std-${i}`, "std", `s${i}`);
    }
    const claimed = await q.claim(20);
    expect(claimed.filter((i) => i.group === "big")).toHaveLength(5);
    expect(claimed.filter((i) => i.group === "std")).toHaveLength(2);
    expect(await q.groupRate("big")).toEqual({ ratePerSecond: 100, burst: 5 });

    await q.clearGroupRate("big");
    expect(await q.groupRate("big")).toEqual({ ratePerSecond: 2, burst: 2 });
  });

  it("gives a parked group its turn back when its rate goes up", async () => {
    const q = queue({ ordered: false, ratePerSecond: 0.1, burst: 1 });
    for (let i = 0; i < 3; i += 1) {
      await add(q, `x-${i}`, "num", `s${i}`);
    }
    expect(await q.claim(10)).toHaveLength(1);
    // Out of tokens: the next one only in 10 s. The new rate cannot wait that long.
    expect(await q.claim(10)).toHaveLength(0);
    await q.setGroupRate("num", { ratePerSecond: 50, burst: 2 });
    await sleep(60);
    expect((await q.claim(10)).length).toBeGreaterThan(0);
  });

  it("refuses a group rate that would mean no bucket", async () => {
    await expect(queue().setGroupRate("g", { ratePerSecond: 0, burst: 1 })).rejects.toThrow(
      RangeError,
    );
  });

  it("holds a delayed item until it is due", async () => {
    const q = queue();
    await add(q, "later", "g", "s", 300);
    expect(await q.claim(1)).toEqual([]);
    expect((await q.stats()).deferred).toBe(1);
    await sleep(350);
    expect((await q.claim(1)).map((i) => i.id)).toEqual(["later"]);
  });

  it("keeps the head on fail and counts only real failures", async () => {
    const q = queue();
    await add(q, "1", "g", "s");
    await add(q, "2", "g", "s");
    const [first] = await q.claim(1);
    await q.fail("1", first.token, 0, { countAttempt: false });
    let next = await q.claim(5);
    expect(next.map((i) => [i.id, i.attempts])).toEqual([["1", 0]]);
    await q.fail("1", next[0].token, 0, { countAttempt: true });
    next = await q.claim(5);
    expect(next.map((i) => [i.id, i.attempts])).toEqual([["1", 1]]);
  });

  it("gives back an expired lease", async () => {
    const q = queue({ leaseMs: 50 });
    await add(q, "1", "g", "s");
    await q.claim(1);
    await sleep(80);
    expect(await q.reap()).toBe(1);
    expect((await q.claim(1)).map((i) => i.attempts)).toEqual([1]);
  });

  it("delivers each conversation in order with many concurrent slots", async () => {
    const q = queue({ leaseMs: 5000 });
    const seen = new Map<string, Array<number>>();
    for (let n = 0; n < 20; n += 1) {
      for (const conv of ["a", "b", "c"]) {
        await add(q, `${conv}-${n}`, "num", conv);
      }
    }
    const blocking = new Redis(url);
    let deferredOnce = false;
    const worker = startGroupedWorker({
      queue: q,
      blocking,
      concurrency: 8,
      maxAttempts: 3,
      backoffMs: () => 0,
      log: silent,
      handler: async (item) => {
        if (item.id === "a-3" && !deferredOnce) {
          deferredOnce = true;
          throw new GroupedDefer(20);
        }
        await sleep(Math.random() * 5);
        const [conv = "", n = "0"] = item.id.split("-");
        seen.set(conv, [...(seen.get(conv) ?? []), Number(n)]);
      },
    });
    const deadline = Date.now() + 10_000;
    while ([...seen.values()].flat().length < 60 && Date.now() < deadline) {
      await sleep(20);
    }
    await worker.stop();
    await blocking.quit();
    const ordered = Array.from({ length: 20 }, (_, i) => i);
    expect(seen.get("a")).toEqual(ordered);
    expect(seen.get("b")).toEqual(ordered);
    expect(seen.get("c")).toEqual(ordered);
  });

  it("answers for each thing an item carries through aliases", async () => {
    const q = queue();
    await q.alias(["m1", "m2"], "seq-1", 60_000);
    await add(q, "seq-1", "num", "conv");
    expect(await q.hasAlias("m2")).toBe(true);
    const [item] = await q.claim(1);
    await q.ack(item.id, item.token);
    expect(await q.hasAlias("m2")).toBe(false);
    expect(await q.hasAlias("never")).toBe(false);
  });

  it("resumes from the payload a defer leaves, and counts only when asked", async () => {
    const q = queue({ leaseMs: 5000 });
    await add(q, "seq", "num", "conv");
    const blocking = new Redis(url);
    const runs: Array<{ payload: string; attempts: number }> = [];
    const worker = startGroupedWorker({
      queue: q,
      blocking,
      concurrency: 2,
      maxAttempts: 3,
      backoffMs: () => 0,
      log: silent,
      handler: async (item) => {
        runs.push({ payload: item.payload, attempts: item.attempts });
        if (item.payload === "seq") {
          throw new GroupedDefer(10, { payload: "cursor-1" });
        }
        if (item.payload === "cursor-1") {
          throw new GroupedDefer(10, { payload: "cursor-2", countAttempt: true });
        }
      },
    });
    const deadline = Date.now() + 5000;
    while (runs.length < 3 && Date.now() < deadline) {
      await sleep(20);
    }
    await worker.stop();
    await blocking.quit();
    expect(runs).toEqual([
      { payload: "seq", attempts: 0 },
      { payload: "cursor-1", attempts: 0 },
      { payload: "cursor-2", attempts: 1 },
    ]);
    expect(await q.has("seq")).toBe(false);
  });
});

describe("ownership, wake and counters", () => {
  it("ignores the ack of a worker whose lease was reaped, and keeps the order", async () => {
    const q = queue({ leaseMs: 50 });
    await add(q, "1", "g", "conv");
    await add(q, "2", "g", "conv");
    const [zombie] = await q.claim(1);
    await sleep(80);
    expect(await q.reap()).toBe(1);
    const [owner] = await q.claim(1);
    expect(owner.id).toBe("1");
    expect(owner.token).not.toBe(zombie.token);

    expect(await q.ack("1", zombie.token)).toBe(false);
    expect(await q.fail("1", zombie.token, 0, { countAttempt: true })).toBe(false);
    expect(await q.extend([zombie])).toEqual(["1"]);
    // "2" stays stuck behind "1", which still belongs to the new owner.
    expect(await q.claim(5)).toEqual([]);
    expect(await q.has("1")).toBe(true);

    expect(await q.ack("1", owner.token)).toBe(true);
    expect((await q.claim(5)).map((i) => i.id)).toEqual(["2"]);
    const { counters } = await q.stats();
    expect(counters).toMatchObject({ done: 1, reaped: 1, stale: 2 });
  });

  it("renews every lease in one call", async () => {
    const q = queue({ ordered: false, leaseMs: 100 });
    for (const id of ["a", "b"]) {
      await add(q, id, "g", id);
    }
    const items = await q.claim(2);
    await sleep(60);
    expect(await q.extend(items)).toEqual([]);
    await sleep(60);
    expect(await q.reap()).toBe(0);
  });

  it("drops an item whose lease runs out on its last attempt", async () => {
    const q = queue({ leaseMs: 50 });
    await add(q, "1", "g", "s");
    await add(q, "2", "g", "s");
    for (let attempt = 0; attempt < 2; attempt++) {
      expect((await q.claim(1)).map((i) => [i.id, i.attempts])).toEqual([["1", attempt]]);
      await sleep(80);
      expect(await q.reap(100, 0, 2)).toBe(1);
    }
    expect(await q.has("1")).toBe(false);
    expect((await q.claim(1)).map((i) => i.id)).toEqual(["2"]);
    expect((await q.stats()).counters).toMatchObject({ reaped: 1, dropped: 1 });
  });

  it("lets one reap per interval through", async () => {
    const q = queue();
    expect(await q.reap(100, 1000)).toBe(0);
    expect(await q.reap(100, 1000)).toBe(-1);
  });

  it("tells how long until the next item is due", async () => {
    const q = queue();
    await add(q, "later", "g", "s", 300);
    const poll = await q.poll(5);
    expect(poll.items).toEqual([]);
    expect(poll.waitMs).toBeGreaterThan(250);
    expect(poll.waitMs).toBeLessThanOrEqual(300);
    expect((await queue({ name: "empty" }).poll(1)).waitMs).toBe(-1);
  });

  it("tells how long until the group's next token", async () => {
    const q = queue({ ordered: false, ratePerSecond: 10, burst: 1 });
    for (const id of ["a", "b"]) {
      await add(q, id, "g", id);
    }
    expect((await q.poll(5)).items).toHaveLength(1);
    const poll = await q.poll(5);
    expect(poll.items).toEqual([]);
    expect(poll.waitMs).toBeGreaterThan(80);
    expect(poll.waitMs).toBeLessThanOrEqual(100);
  });

  it("acks and claims the next one in the same call", async () => {
    const q = queue();
    await add(q, "1", "g", "conv");
    await add(q, "2", "g", "conv");
    const [first] = await q.claim(1);
    const poll = await q.ackAndPoll("1", first.token, 1);
    expect(poll.acked).toBe(true);
    expect(poll.items.map((i) => i.id)).toEqual(["2"]);
  });

  it("keeps the wake marker at two members whatever the load", async () => {
    const q = queue({ ordered: false });
    for (let i = 0; i < 50; i++) {
      await add(q, `n${i}`, "g", `s${i}`, i % 2 === 0 ? 0 : 500);
    }
    expect(await redis.zcard(q.wakeKey)).toBe(2);
  });

  it("counts what leaves and what comes back", async () => {
    const q = queue({ ordered: false });
    for (const id of ["a", "b", "c", "d"]) {
      await add(q, id, "g", id);
    }
    const [a, b, c, d] = await q.claim(4);
    await q.ack(a.id, a.token);
    await q.ack(b.id, b.token, "dropped");
    await q.fail(c.id, c.token, 0, { countAttempt: true });
    await q.fail(d.id, d.token, 0, { countAttempt: false });
    const { counters } = await q.stats();
    expect(counters).toEqual({
      done: 1,
      dropped: 1,
      retried: 1,
      deferred: 1,
      reaped: 0,
      stale: 0,
    });
  });
});

describe("groupsWaiting", () => {
  it("puts the group starved longest first, not the one with the oldest item", async () => {
    const q = queue({ ordered: false });
    await add(q, "a-0", "a", "s");
    await add(q, "a-1", "a", "s");
    await sleep(40);
    await add(q, "b-0", "b", "s");
    expect((await q.claim(1)).map((i) => i.group)).toEqual(["a"]);
    const waiting = await q.groupsWaiting(10);
    expect(waiting.map((w) => [w.group, w.state])).toEqual([
      ["b", "ready"],
      ["a", "ready"],
    ]);
    expect(waiting[0].waitingMs).toBeGreaterThanOrEqual(0);
    expect(waiting[0].waitingMs).toBeLessThan(1000);
  });

  it("measures the wait on the server's clock", async () => {
    const q = queue();
    await add(q, "x", "g", "s");
    await sleep(60);
    const [g] = await q.groupsWaiting(1);
    expect(g).toMatchObject({ group: "g", state: "ready" });
    expect(g.waitingMs).toBeGreaterThanOrEqual(50);
  });

  it("shows a group parked on its bucket as rate-limited, with the time to its next token", async () => {
    const q = queue({ ordered: false, ratePerSecond: 10, burst: 1 });
    await add(q, "a", "g", "a");
    await add(q, "b", "g", "b");
    await add(q, "c", "other", "c");
    expect(await q.claim(1)).toHaveLength(1);
    await q.claim(5);
    const waiting = await q.groupsWaiting(10);
    expect(waiting).toHaveLength(1);
    expect(waiting[0]).toMatchObject({ group: "g", state: "rate-limited" });
    expect(waiting[0].waitingMs).toBeGreaterThan(0);
    expect(waiting[0].waitingMs).toBeLessThanOrEqual(100);
  });

  it("leaves out a group with everything in flight or only deferred items", async () => {
    const q = queue();
    await add(q, "busy", "busy", "s");
    expect(await q.claim(1)).toHaveLength(1);
    await add(q, "later", "later", "s", 5000);
    await add(q, "now", "now", "s");
    expect((await q.groupsWaiting(10)).map((w) => w.group)).toEqual(["now"]);
  });

  it("returns at most n, and nothing for an empty queue or n below 1", async () => {
    const q = queue();
    expect(await q.groupsWaiting(5)).toEqual([]);
    for (const g of ["a", "b", "c"]) {
      await add(q, g, g, "s");
    }
    expect((await q.groupsWaiting(10)).map((w) => w.group)).toEqual(["a", "b", "c"]);
    expect((await q.groupsWaiting(2)).map((w) => w.group)).toEqual(["a", "b"]);
    expect(await q.groupsWaiting(0)).toEqual([]);
  });
});

describe("worker idle wait", () => {
  it("starts a delayed item on time and stops without waiting out the idle", async () => {
    const q = queue({ ordered: false });
    const blocking = new Redis(url, { maxRetriesPerRequest: null });
    const started: Array<number> = [];
    const worker = startGroupedWorker({
      queue: q,
      blocking,
      concurrency: 4,
      maxAttempts: 3,
      backoffMs: () => 0,
      log: silent,
      idleWaitSeconds: 5,
      handler: async () => {
        started.push(Date.now());
      },
    });
    await sleep(100);
    const due = Date.now() + 150;
    await add(q, "later", "g", "s", 150);
    while (started.length === 0 && Date.now() < due + 2000) {
      await sleep(5);
    }
    const late = (started[0] ?? Infinity) - due;
    expect(late).toBeGreaterThanOrEqual(-5);
    expect(late).toBeLessThan(40);

    const stopAt = Date.now();
    await worker.stop();
    expect(Date.now() - stopAt).toBeLessThan(1000);
    await blocking.quit();
  });

  it("finishes the items in flight on stop and takes no new ones", async () => {
    const q = queue({ ordered: false });
    const blocking = new Redis(url, { maxRetriesPerRequest: null });
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const started: Array<string> = [];
    const worker = startGroupedWorker({
      queue: q,
      blocking,
      concurrency: 2,
      maxAttempts: 3,
      backoffMs: () => 0,
      log: silent,
      handler: async (item) => {
        started.push(item.id);
        await gate;
      },
    });
    for (const id of ["a", "b", "c"]) {
      await add(q, id, id, "s");
    }
    while (started.length < 2) {
      await sleep(5);
    }
    const stopped = worker.stop();
    release();
    await stopped;
    expect(started).toHaveLength(2);
    const stats = await q.stats();
    expect(stats).toMatchObject({ awaiting: 1, inflight: 0 });
    expect(stats.counters.done).toBe(2);
    await blocking.quit();
  });

  it("leaves what does not finish within the drain to the reap", async () => {
    const q = queue({ ordered: false, leaseMs: 200 });
    const blocking = new Redis(url, { maxRetriesPerRequest: null });
    const worker = startGroupedWorker({
      queue: q,
      blocking,
      concurrency: 1,
      maxAttempts: 3,
      backoffMs: () => 0,
      log: silent,
      drainTimeoutMs: 50,
      handler: () => new Promise(() => {}),
    });
    await add(q, "stuck", "g", "s");
    while (worker.active === 0) {
      await sleep(5);
    }
    const stopAt = Date.now();
    await worker.stop();
    expect(Date.now() - stopAt).toBeLessThan(500);
    await sleep(300);
    expect(await q.reap(100, 0, 3)).toBe(1);
    expect((await q.claim(1)).map((i) => [i.id, i.attempts])).toEqual([["stuck", 1]]);
    await blocking.quit();
  });

  it("gets past a blocking connection that never answers", async () => {
    const { createServer } = await import("node:net");
    const silentServer = createServer(() => {});
    await new Promise<void>((r) => {
      silentServer.listen(0, "127.0.0.1", () => r());
    });
    // SAFETY: a TCP server listening on a port returns `AddressInfo`.
    const { port } = silentServer.address() as AddressInfo;
    const stuck = new Redis({ port, host: "127.0.0.1", maxRetriesPerRequest: null });
    stuck.on("error", () => {});

    const q = queue({ ordered: false });
    let done = false;
    const worker = startGroupedWorker({
      queue: q,
      blocking: stuck,
      concurrency: 2,
      maxAttempts: 3,
      backoffMs: () => 0,
      log: silent,
      idleWaitSeconds: 0.2,
      blockingGraceMs: 200,
      handler: async () => {
        done = true;
      },
    });
    await sleep(300);
    await add(q, "x", "g", "s", 100);
    await vi.waitFor(() => expect(done).toBe(true), { timeout: 5000, interval: 20 });
    await worker.stop();
    stuck.disconnect();
    silentServer.close();
  });
});

describe("worker idle wait under churn", () => {
  it("starts delayed items on time with several idle workers racing", async () => {
    const q = queue({ ordered: false });
    const late: Array<number> = [];
    const connections = [0, 1, 2, 3].map(() => new Redis(url, { maxRetriesPerRequest: null }));
    const workers = connections.map((blocking) =>
      startGroupedWorker({
        queue: q,
        blocking,
        concurrency: 16,
        maxAttempts: 3,
        backoffMs: () => 0,
        log: silent,
        handler: async (item) => {
          late.push(Date.now() - Number(item.payload));
        },
      }),
    );
    await sleep(200);
    const N = 1500;
    for (let i = 0; i < N; i++) {
      const delayMs = Math.floor(Math.random() * 500);
      await q.add({
        id: `d${i}`,
        group: `g${i % 200}`,
        sub: `s${i}`,
        payload: String(Date.now() + delayMs),
        delayMs,
      });
      if (i % 10 === 9) {
        await sleep(5);
      }
    }
    const deadline = Date.now() + 5000;
    while (late.length < N && Date.now() < deadline) {
      await sleep(20);
    }
    await Promise.all(workers.map((w) => w.stop()));
    await Promise.all(connections.map((c) => c.quit()));
    late.sort((a, b) => a - b);
    expect(late).toHaveLength(N);
    expect(late[Math.floor(N * 0.99)]).toBeLessThan(50);
  }, 15_000);
});
