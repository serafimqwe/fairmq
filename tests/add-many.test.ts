import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { defineGroupedCommands, GroupedQueue, loadGroupedScripts } from "../src/index.js";
import type { GroupedAddInput } from "../src/index.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let redis: ReturnType<typeof defineGroupedCommands>;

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

function queue(ordered = true): GroupedQueue {
  return new GroupedQueue(redis, { name: "t", ordered, leaseMs: 5000 });
}

function item(id: string, sub = "s", extra: Partial<GroupedAddInput> = {}): GroupedAddInput {
  return { id, group: "g", sub, payload: id, ...extra };
}

async function drainInOrder(q: GroupedQueue): Promise<Array<string>> {
  const ids: Array<string> = [];
  for (let [next] = await q.claim(1); next !== undefined; [next] = await q.claim(1)) {
    ids.push(next.id);
    await q.ack(next.id, next.token);
  }
  return ids;
}

describe("addMany", () => {
  it("returns an empty list for an empty batch", async () => {
    const q = queue();
    expect(await q.addMany([])).toEqual([]);
    expect((await q.stats()).awaiting).toBe(0);
  });

  it("is idempotent by id inside a batch, across batches and with add", async () => {
    const q = queue();
    await q.add(item("a"));
    expect(await q.addMany([item("a"), item("b"), item("b"), item("c")])).toEqual([
      false,
      true,
      false,
      true,
    ]);
    expect(await q.addMany([item("c"), item("d")])).toEqual([false, true]);
    expect((await q.stats()).awaiting).toBe(4);
  });

  it("keeps the order of a subgroup's items within one batch", async () => {
    const q = queue();
    await q.addMany([item("1", "conv"), item("x", "other"), item("2", "conv"), item("3", "conv")]);
    const conv = (await drainInOrder(q)).filter((id) => id !== "x");
    expect(conv).toEqual(["1", "2", "3"]);
  });

  it("holds each delayed item until it is due and keeps its cost", async () => {
    const q = queue(false);
    await q.addMany([
      item("now", "a"),
      item("later", "b", { delayMs: 300, cost: 0 }),
      item("much-later", "c", { delayMs: 5000 }),
    ]);
    expect(await redis.hget(`${q.prefix}item:later`, "c")).toBe("0");
    expect((await q.stats()).deferred).toBe(2);
    expect(await redis.zrange(q.wakeKey, 0, -1)).toEqual(["now", "next"]);
    expect((await q.claim(10)).map((i) => i.id)).toEqual(["now"]);
    await sleep(350);
    expect((await q.claim(10)).map((i) => i.id)).toEqual(["later"]);
  });

  it("splits a long batch into chunks and answers in input order", async () => {
    const q = queue();
    await q.add(item("700", "conv"));
    const ids = Array.from({ length: 1201 }, (_, i) => String(i));
    const added = await q.addMany(ids.map((id) => item(id, "conv")));
    expect(added).toHaveLength(1201);
    expect(added.filter((a) => !a)).toHaveLength(1);
    expect(added[700]).toBe(false);
    const drained = await drainInOrder(q);
    expect(drained).toEqual(["700", ...ids.filter((id) => id !== "700")]);
  });
});
