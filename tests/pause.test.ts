import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import {
  defineGroupedCommands,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "../src/index.js";
import type { GroupedItem, GroupedRedis } from "../src/index.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let url: string;
let redis: GroupedRedis;
const cleanups: Array<() => Promise<void>> = [];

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

afterEach(async () => {
  await Promise.all(cleanups.splice(0).map((cleanup) => cleanup()));
});

const silent = { warn: () => {}, error: () => {} };

function queue(opts: Partial<GroupedQueue["options"]> = {}): GroupedQueue {
  return new GroupedQueue(redis, { name: "p", ordered: false, leaseMs: 5000, ...opts });
}

function add(q: GroupedQueue, id: string, group: string, sub = "s") {
  return q.add({ id, group, sub, payload: id });
}

// `untilMs` is compared with Valkey's clock, so the tests read that clock too.
async function serverNow(): Promise<number> {
  const [s, us] = await redis.time();
  return Number(s) * 1000 + Math.floor(Number(us) / 1000);
}

async function claimIds(q: GroupedQueue, max = 10): Promise<Array<string>> {
  return (await q.claim(max)).map((i) => i.id).toSorted();
}

/** A worker that only waits on its wake key: a 30 s idle cap, so a pickup in ms means it was woken. */
function startWorker(q: GroupedQueue, seen: Array<{ id: string; at: number }>) {
  const blocking = new Redis(url, { maxRetriesPerRequest: null });
  const worker = startGroupedWorker({
    queue: q,
    blocking,
    concurrency: 4,
    maxAttempts: 3,
    backoffMs: () => 0,
    log: silent,
    idleWaitSeconds: 30,
    handler: async (item: GroupedItem) => {
      seen.push({ id: item.id, at: Date.now() });
    },
  });
  cleanups.push(async () => {
    await worker.stop();
    await blocking.quit();
  });
  return worker;
}

async function until(check: () => boolean, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) {
      throw new Error(`not reached within ${timeoutMs} ms`);
    }
    await sleep(5);
  }
}

describe("pause a group", () => {
  it("gives the paused group nothing while the others flow", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await add(q, "b1", "b");
    await add(q, "c1", "c");
    await q.pause("b");
    expect(await claimIds(q)).toEqual(["a1", "c1"]);
    await add(q, "a2", "a");
    await add(q, "b2", "b");
    expect(await claimIds(q)).toEqual(["a2"]);
    expect(await q.resume("b")).toBe(true);
    expect(await claimIds(q)).toEqual(["b1", "b2"]);
  });

  it("resumes on its own at untilMs, and the paused group then goes first", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await add(q, "b1", "b");
    await q.pause("a", (await serverNow()) + 300);
    expect(await claimIds(q, 1)).toEqual(["b1"]);
    expect(await claimIds(q)).toEqual([]);
    await add(q, "b2", "b");
    const poll = await q.poll(10);
    expect(poll.items.map((i) => i.id)).toEqual(["b2"]);
    expect(poll.waitMs).toBeGreaterThan(150);
    expect(poll.waitMs).toBeLessThanOrEqual(300);
    await sleep(poll.waitMs + 20);
    await add(q, "b3", "b");
    expect((await q.claim(1)).map((i) => i.id)).toEqual(["a1"]);
  });

  it("wakes an idle worker when the pause ends, without waiting for a poll", async () => {
    const q = queue();
    const seen: Array<{ id: string; at: number }> = [];
    startWorker(q, seen);
    const endsAt = (await serverNow()) + 400;
    await q.pause("a", endsAt);
    await add(q, "a1", "a");
    await sleep(250);
    expect(seen).toEqual([]);
    const startedAt = Date.now();
    await until(() => seen.length === 1, 2000);
    // Woken by the pause's end (~150 ms away), well before the 30 s idle cap.
    expect((seen[0]?.at ?? 0) - startedAt).toBeLessThan(600);
  });

  it("resume wakes an idle worker at once", async () => {
    const q = queue();
    const seen: Array<{ id: string; at: number }> = [];
    startWorker(q, seen);
    await q.pause("a");
    await add(q, "a1", "a");
    await sleep(200);
    expect(seen).toEqual([]);
    const resumedAt = Date.now();
    await q.resume("a");
    await until(() => seen.length === 1, 2000);
    expect((seen[0]?.at ?? 0) - resumedAt).toBeLessThan(200);
  });

  it("lets items in flight finish and holds the subgroup's next item", async () => {
    const q = queue({ ordered: true });
    await add(q, "a1", "a");
    await add(q, "a2", "a");
    const [first] = await q.claim(1);
    if (first === undefined) {
      throw new Error("nothing claimed");
    }
    await q.pause("a");
    expect(await q.extend([first])).toEqual([]);
    expect(await q.ack(first.id, first.token)).toBe(true);
    expect(await claimIds(q)).toEqual([]);
    expect(await q.get("a2")).toMatchObject({ state: "awaiting" });
    await q.resume("a");
    expect(await claimIds(q)).toEqual(["a2"]);
  });

  it("holds a retry of an item that was in flight when the group paused", async () => {
    const q = queue();
    await add(q, "a1", "a");
    const [item] = await q.claim(1);
    if (item === undefined) {
      throw new Error("nothing claimed");
    }
    await q.pause("a");
    expect(await q.fail(item.id, item.token, 0, { countAttempt: true })).toBe(true);
    expect(await claimIds(q)).toEqual([]);
    await q.resume("a");
    expect(await claimIds(q)).toEqual(["a1"]);
  });

  it("queues what is added to a paused group, visible to get, list and stats", async () => {
    const q = queue();
    await q.pause("a");
    await q.addMany([
      { id: "a1", group: "a", sub: "s", payload: "" },
      { id: "a2", group: "a", sub: "t", payload: "" },
    ]);
    await add(q, "a3", "a");
    expect(await claimIds(q)).toEqual([]);
    expect(await q.get("a1")).toMatchObject({ state: "awaiting", group: "a" });
    expect((await q.list("awaiting")).items.map((i) => i.id).toSorted()).toEqual([
      "a1",
      "a2",
      "a3",
    ]);
    expect(await q.stats()).toMatchObject({ awaiting: 3, paused: 1, pausedAll: false });
    await q.resume("a");
    expect(await claimIds(q)).toEqual(["a1", "a2", "a3"]);
    expect((await q.stats()).paused).toBe(0);
  });

  it("does not spend the paused group's tokens", async () => {
    const q = queue({ ratePerSecond: 1, burst: 1 });
    await add(q, "a1", "a");
    await add(q, "a2", "a");
    await q.pause("a");
    for (let i = 0; i < 5; i++) {
      expect(await claimIds(q)).toEqual([]);
    }
    expect(await redis.exists(`${q.prefix}bucket:a`)).toBe(0);
    await q.resume("a");
    expect(await claimIds(q)).toEqual(["a1"]);
  });

  it("keeps the pause when the group's rate changes", async () => {
    const q = queue({ ratePerSecond: 1, burst: 1 });
    await add(q, "a1", "a");
    await add(q, "a2", "a");
    expect(await claimIds(q)).toEqual(["a1"]);
    // a2 now waits for a token under a future score; a timed pause stretches it.
    await q.pause("a", (await serverNow()) + 60_000);
    await q.setGroupRate("a", { ratePerSecond: 100, burst: 5 });
    expect(await claimIds(q)).toEqual([]);
    await q.resume("a");
    // The bucket refills at the new rate: 30 ms is three tokens.
    await sleep(30);
    expect(await claimIds(q)).toEqual(["a2"]);
  });

  it("reports paused groups in groupsWaiting, after the ready ones", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await add(q, "b1", "b");
    await add(q, "c1", "c");
    await q.pause("b", (await serverNow()) + 5000);
    await q.pause("c");
    await q.pause("idle");
    const waiting = await q.groupsWaiting(10);
    expect(waiting.map((w) => [w.group, w.state])).toEqual([
      ["a", "ready"],
      ["b", "paused"],
      ["c", "paused"],
    ]);
    expect(waiting[1]?.waitingMs).toBeGreaterThan(4000);
    expect(waiting[2]?.waitingMs).toBe(-1);
    expect((await q.stats()).paused).toBe(3);
    expect(await q.groupsWaiting(1)).toHaveLength(1);
  });

  it("changes the end when paused again, and a time already past resumes", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await q.pause("a");
    await q.pause("a", (await serverNow()) + 60_000);
    expect(await claimIds(q)).toEqual([]);
    expect((await q.groupsWaiting(1))[0]?.waitingMs).toBeGreaterThan(50_000);
    await q.pause("a", (await serverNow()) - 1);
    expect(await claimIds(q)).toEqual(["a1"]);
    expect(await q.resume("a")).toBe(false);
  });

  it("forgets an ended pause: no longer counted, cleared on the next pause", async () => {
    const q = queue();
    await q.pause("a", (await serverNow()) + 50);
    await sleep(80);
    expect((await q.stats()).paused).toBe(0);
    await q.pause("b");
    expect(await redis.zrange(`${q.prefix}paused`, 0, -1)).toEqual(["b"]);
  });

  it("rejects an untilMs that is not a finite number", async () => {
    await expect(queue().pause("a", Number.NaN)).rejects.toThrow(RangeError);
    await expect(queue().pauseAll(Number.POSITIVE_INFINITY)).rejects.toThrow(RangeError);
  });
});

describe("pause the whole queue", () => {
  it("hands out nothing until resumeAll, and finishes what is in flight", async () => {
    const q = queue({ ordered: true });
    await add(q, "a1", "a");
    await add(q, "a2", "a");
    await add(q, "b1", "b");
    const [first] = await q.claim(1);
    if (first === undefined) {
      throw new Error("nothing claimed");
    }
    await q.pauseAll();
    expect(await q.poll(10)).toEqual({ items: [], waitMs: -1 });
    const after = await q.ackAndPoll(first.id, first.token, 5);
    expect(after.acked).toBe(true);
    expect(after.items).toEqual([]);
    expect(await q.stats()).toMatchObject({ pausedAll: true, awaiting: 2 });
    expect(await q.resumeAll()).toBe(true);
    expect(await q.resumeAll()).toBe(false);
    expect(await claimIds(q)).toEqual(["a2", "b1"]);
  });

  it("ends on its own at untilMs and tells the caller how long to wait", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await q.pauseAll((await serverNow()) + 300);
    const poll = await q.poll(10);
    expect(poll.items).toEqual([]);
    expect(poll.waitMs).toBeGreaterThan(150);
    expect(poll.waitMs).toBeLessThanOrEqual(300);
    await sleep(poll.waitMs + 20);
    expect(await claimIds(q)).toEqual(["a1"]);
    expect((await q.stats()).pausedAll).toBe(false);
  });

  it("keeps a group's own pause after resumeAll", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await add(q, "b1", "b");
    await q.pause("a");
    await q.pauseAll();
    await q.resumeAll();
    expect(await claimIds(q)).toEqual(["b1"]);
  });

  it("resumeAll and a past untilMs wake an idle worker at once", async () => {
    const q = queue();
    const seen: Array<{ id: string; at: number }> = [];
    startWorker(q, seen);
    await q.pauseAll();
    await add(q, "a1", "a");
    await sleep(200);
    expect(seen).toEqual([]);
    let resumedAt = Date.now();
    await q.resumeAll();
    await until(() => seen.length === 1, 2000);
    expect((seen[0]?.at ?? 0) - resumedAt).toBeLessThan(200);

    await q.pauseAll((await serverNow()) + 60_000);
    await add(q, "a2", "a");
    await sleep(200);
    expect(seen).toHaveLength(1);
    resumedAt = Date.now();
    await q.pauseAll((await serverNow()) - 1);
    await until(() => seen.length === 2, 2000);
    expect((seen[1]?.at ?? 0) - resumedAt).toBeLessThan(200);
  });

  it("wakes an idle worker when a timed pauseAll ends", async () => {
    const q = queue();
    const seen: Array<{ id: string; at: number }> = [];
    startWorker(q, seen);
    await q.pauseAll((await serverNow()) + 400);
    await add(q, "a1", "a");
    await sleep(250);
    expect(seen).toEqual([]);
    const startedAt = Date.now();
    await until(() => seen.length === 1, 2000);
    expect((seen[0]?.at ?? 0) - startedAt).toBeLessThan(600);
  });
});
