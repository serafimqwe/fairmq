import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { defineGroupedCommands, GroupedQueue, loadGroupedScripts } from "../src/index.js";
import type { GroupedHistoryBucket, GroupedQueueOptions, GroupedRedis } from "../src/index.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let redis: GroupedRedis;

beforeAll(async () => {
  let url: string;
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

function queue(opts: Partial<GroupedQueueOptions> = {}): GroupedQueue {
  return new GroupedQueue(redis, {
    name: "h",
    ordered: true,
    leaseMs: 5000,
    history: {},
    ...opts,
  });
}

async function serverMs(): Promise<number> {
  const [s, us] = await redis.time();
  return Number(s) * 1000 + Math.floor(Number(us) / 1000);
}

const minuteOf = (ms: number) => Math.floor(ms / 60_000) * 60_000;

/** One settle of every kind: done (ack and ackAndPoll), dropped, retried, deferred, reaped, stale. */
async function settleOfEveryKind(q: GroupedQueue): Promise<void> {
  const take = async (id: string) => {
    await q.add({ id, group: id, sub: "s", payload: "" });
    const [item] = await q.claim(1);
    expect(item?.id).toBe(id);
    return item?.token ?? "";
  };
  expect(await q.ack("done1", await take("done1"))).toBe(true);
  expect((await q.ackAndPoll("done2", await take("done2"), 0)).acked).toBe(true);
  expect(await q.ack("drop", await take("drop"), "dropped")).toBe(true);
  expect(await q.fail("retry", await take("retry"), 60_000, { countAttempt: true })).toBe(true);
  expect(await q.fail("defer", await take("defer"), 60_000, { countAttempt: false })).toBe(true);
  expect(await q.ack("ghost", "nope")).toBe(false);
  expect(await q.fail("ghost", "nope", 0, { countAttempt: true })).toBe(false);
}

function sum(buckets: Array<GroupedHistoryBucket>) {
  const total = { done: 0, dropped: 0, retried: 0, deferred: 0, reaped: 0, stale: 0 };
  for (const b of buckets) {
    for (const k of Object.keys(total) as Array<keyof typeof total>) {
      total[k] += b[k];
    }
  }
  return total;
}

describe("history", () => {
  it("counts each outcome in its minute, matching the counters", async () => {
    const q = queue({ leaseMs: 50 });
    await settleOfEveryKind(q);
    await q.add({ id: "lost", group: "lost", sub: "s", payload: "" });
    expect(await q.claim(1)).toHaveLength(1);
    await sleep(80);
    expect(await q.reap()).toBe(1);
    const buckets = await q.history({ from: (await serverMs()) - 120_000 });
    const totals = sum(buckets);
    expect(totals).toEqual({ done: 2, dropped: 1, retried: 1, deferred: 1, reaped: 1, stale: 2 });
    expect(totals).toEqual((await q.stats()).counters);
  });

  it("returns every minute of the range, missing ones as zeros", async () => {
    const q = queue({ history: { retentionMinutes: 5 } });
    expect(await q.ack("ghost", "nope")).toBe(false);
    const now = await serverMs();
    const all = await q.history();
    expect(all).toHaveLength(5);
    expect(all.map((b) => b.minuteMs)).toEqual(
      [4, 3, 2, 1, 0].map((back) => minuteOf(now) - back * 60_000),
    );
    expect(sum(all)).toEqual({ done: 0, dropped: 0, retried: 0, deferred: 0, reaped: 0, stale: 1 });
    // An explicit range clamps to 7 days back and to now, both ends included.
    expect(await q.history({ from: 0, to: now + 3_600_000 })).toHaveLength(7 * 24 * 60);
    expect(await q.history({ from: now - 4 * 60_000, to: now + 3_600_000 })).toEqual(all);
    expect(await q.history({ from: now - 60_000, to: now - 60_000 })).toEqual([
      expect.objectContaining({ minuteMs: minuteOf(now - 60_000), stale: 0 }),
    ]);
    expect(await q.history({ from: now, to: now - 120_000 })).toEqual([]);
  });

  it("expires each bucket when it leaves the retention, even with no traffic", async () => {
    const q = queue({ history: { retentionMinutes: 3 } });
    expect(await q.ack("ghost", "nope")).toBe(false);
    const keys = await redis.keys("gq:{h}:hist:*");
    expect(keys).toHaveLength(1);
    const minute = Number(keys[0]?.split(":").at(-1));
    expect(await redis.call("EXPIRETIME", keys[0] ?? "")).toBe((minute + 3) * 60);
  });

  it("writes no key when off", async () => {
    const off = [
      queue({ name: "off1", history: undefined }),
      queue({ name: "off2", history: false }),
    ];
    for (const q of off) {
      await settleOfEveryKind(q);
      expect(await q.reap()).toBe(0);
    }
    expect(await redis.keys("*hist*")).toEqual([]);
  });

  it("reads the writers' buckets without the option, 7 days by default", async () => {
    const writer = queue({ history: { retentionMinutes: 60 } });
    expect(await writer.ack("ghost", "nope")).toBe(false);
    const reader = queue({ history: undefined });
    const buckets = await reader.history();
    expect(buckets).toHaveLength(7 * 24 * 60);
    expect(sum(buckets).stale).toBe(1);
    expect(await writer.history()).toHaveLength(60);
  });

  it("rejects a bad retention and a bad range", async () => {
    for (const retentionMinutes of [0, 1.5, 7 * 24 * 60 + 1]) {
      expect(() => queue({ history: { retentionMinutes } })).toThrow(RangeError);
    }
    await expect(queue().history({ from: Number.NaN })).rejects.toThrow(RangeError);
  });

  it("splits settles across a minute boundary and drops the minute past the retention", async () => {
    const kept = queue({ history: { retentionMinutes: 2 } });
    const short = queue({ name: "short", history: { retentionMinutes: 1 } });
    // Settle just before a minute starts on Valkey's clock, then just after.
    const toBoundary = 60_000 - ((await serverMs()) % 60_000);
    if (toBoundary < 1500) {
      await sleep(toBoundary + 100);
    }
    await sleep(60_000 - ((await serverMs()) % 60_000) - 700);
    const before = await serverMs();
    expect(await kept.ack("a", "nope")).toBe(false);
    expect(await short.ack("a", "nope")).toBe(false);
    expect(await redis.exists(`gq:{short}:hist:${minuteOf(before) / 60_000}`)).toBe(1);
    await sleep(60_000 - ((await serverMs()) % 60_000) + 100);
    expect(await kept.ack("b", "nope")).toBe(false);
    expect(await kept.ack("c", "nope")).toBe(false);
    const buckets = await kept.history();
    expect(buckets.map((b) => [b.minuteMs, b.stale])).toEqual([
      [minuteOf(before), 1],
      [minuteOf(before) + 60_000, 2],
    ]);
    expect(await redis.exists(`gq:{short}:hist:${minuteOf(before) / 60_000}`)).toBe(0);
  }, 130_000);
});
