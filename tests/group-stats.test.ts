import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { defineGroupedCommands, GROUP_STATS_BUDGET, GroupedQueue } from "../src/index.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let redis: ReturnType<typeof defineGroupedCommands>;

beforeAll(async () => {
  let url: string;
  ({ url, stop } = await startTestRedis());
  redis = defineGroupedCommands(new Redis(url));
}, 120_000);

afterAll(async () => {
  await redis.quit();
  await stop();
});

beforeEach(async () => {
  await redis.flushall();
});

function queue(opts: Partial<GroupedQueue["options"]> = {}): GroupedQueue {
  return new GroupedQueue(redis, { name: "t", ordered: false, leaseMs: 5000, ...opts });
}

async function add(q: GroupedQueue, id: string, group: string, sub: string, delayMs = 0) {
  return q.add({ id, group, sub, payload: id, delayMs });
}

async function addSubgroups(q: GroupedQueue, group: string, count: number) {
  await Promise.all(
    Array.from({ length: count }, (_, i) => add(q, `${group}-${i}`, group, `${i}`)),
  );
}

async function serverNow(): Promise<number> {
  const [s, us] = await redis.time();
  return Number(s) * 1000 + Math.floor(Number(us) / 1000);
}

describe("groupStats", () => {
  it("counts a small group exactly, leaving out deferred subgroups and other groups", async () => {
    const q = queue();
    await add(q, "1", "g", "a");
    await add(q, "2", "g", "a");
    await add(q, "3", "g", "b");
    await add(q, "later", "g", "c", 60_000);
    await add(q, "other", "h", "a");
    await sleep(30);

    const stats = await q.groupStats("g");
    expect(stats).toMatchObject({ awaiting: 3, exact: true, paused: false, pausedAll: false });
    expect(stats.oldestAwaitingMs).toBeGreaterThanOrEqual(20);
    expect(stats.oldestAwaitingMs).toBeLessThan(5000);
  });

  it("keeps counting a rate-limited group's backlog while its bucket is empty", async () => {
    const q = queue({ ratePerSecond: 1, burst: 1 });
    for (const sub of ["a", "b", "c"]) {
      await add(q, sub, "g", sub);
    }
    expect(await q.claim(10)).toHaveLength(1);
    expect(await q.claim(10)).toHaveLength(0);
    await sleep(30);

    const stats = await q.groupStats("g");
    expect(stats).toMatchObject({ awaiting: 2, exact: true });
    expect(stats.oldestAwaitingMs).toBeGreaterThanOrEqual(20);
  });

  it("reports a group with everything in flight as nothing awaiting", async () => {
    const q = queue();
    for (const sub of ["a", "b", "c"]) {
      await add(q, sub, "g", sub);
    }
    await add(q, "other", "h", "a");
    await q.claim(10);

    expect(await q.groupStats("g")).toEqual({
      oldestAwaitingMs: 0,
      awaiting: 0,
      exact: true,
      paused: false,
      pausedAll: false,
    });
  });

  it("leaves out the items behind an in-flight head when ordered", async () => {
    const q = queue({ ordered: true });
    await add(q, "1", "g", "conv");
    await add(q, "2", "g", "conv");
    await q.claim(10);

    expect(await q.groupStats("g")).toMatchObject({ awaiting: 0, exact: true });
  });

  it("is exact with as many ready subgroups as the budget", async () => {
    const q = queue();
    await addSubgroups(q, "g", GROUP_STATS_BUDGET);

    expect(await q.groupStats("g")).toMatchObject({
      awaiting: GROUP_STATS_BUDGET,
      exact: true,
    });
  });

  it("stops at the budget over a larger group", async () => {
    const q = queue();
    await addSubgroups(q, "g", GROUP_STATS_BUDGET + 2);

    expect(await q.groupStats("g")).toMatchObject({ awaiting: GROUP_STATS_BUDGET, exact: false });
  });

  it("reports the group's pause until it ends, and the queue's pause", async () => {
    const q = queue();
    await add(q, "1", "g", "a");
    await q.pause("g");
    expect(await q.groupStats("g")).toMatchObject({ awaiting: 1, paused: true, pausedAll: false });
    expect(await q.groupStats("h")).toMatchObject({ paused: false });

    await q.resume("g");
    await q.pause("g", (await serverNow()) + 50);
    expect(await q.groupStats("g")).toMatchObject({ paused: true });
    await sleep(80);
    expect(await q.groupStats("g")).toMatchObject({ paused: false });

    await q.pauseAll();
    expect(await q.groupStats("g")).toMatchObject({ paused: false, pausedAll: true });
  });

  it("counts the due deferred items of an unordered subgroup like stats does", async () => {
    const q = queue();
    await add(q, "ready", "g", "a");
    await add(q, "later", "g", "a", 50);
    const [ready] = await q.claim(1);
    expect(ready?.id).toBe("ready");
    await q.ack(ready.id, ready.token);
    await sleep(100);
    expect((await q.groupStats("g")).awaiting).toBe(1);
    expect((await q.stats()).awaiting).toBe(1);
  });

  it("returns zeros for an unknown group", async () => {
    const q = queue();
    await add(q, "1", "g", "a");

    expect(await q.groupStats("nobody")).toEqual({
      oldestAwaitingMs: 0,
      awaiting: 0,
      exact: true,
      paused: false,
      pausedAll: false,
    });
  });
});
