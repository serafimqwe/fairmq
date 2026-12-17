import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { defineGroupedCommands, GroupedQueue } from "../src/index.js";
import type { GroupedItemState, GroupedRedis } from "../src/index.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let redis: GroupedRedis;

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

function queue(ordered = false): GroupedQueue {
  return new GroupedQueue(redis, { name: "t", ordered, leaseMs: 5000 });
}

// Concurrent adds land in the same ms, so the pages cross ties in score.
async function addMany(q: GroupedQueue, n: number) {
  await Promise.all(
    Array.from({ length: n }, (_, i) =>
      q.add({ id: `id:${i}`, group: "g", sub: `s${i % 3}`, payload: "" }),
    ),
  );
}

async function listAll(q: GroupedQueue, state: GroupedItemState, limit: number) {
  const pages: Array<Array<string>> = [];
  let cursor: string | null = null;
  do {
    const page = await q.list(state, { cursor, limit });
    pages.push(page.items.map((i) => i.id));
    ({ cursor } = page);
  } while (cursor !== null);
  return pages;
}

describe("get", () => {
  it("returns null for an unknown id", async () => {
    expect(await queue().get("nope")).toBeNull();
  });

  it("reads an awaiting item", async () => {
    const q = queue();
    const before = Date.now();
    await q.add({ id: "a", group: "g", sub: "s", payload: "p" });
    const item = await q.get("a");
    expect(item).toMatchObject({
      id: "a",
      payload: "p",
      group: "g",
      sub: "s",
      attempts: 0,
      state: "awaiting",
      leaseEndsAt: null,
    });
    expect(item?.enqueuedAt).toBeGreaterThanOrEqual(before - 1000);
    expect(item?.readyAt).toBe(item?.enqueuedAt);
  });

  it("reads a deferred item, by the server's clock", async () => {
    const q = queue();
    await q.add({ id: "a", group: "g", sub: "s", payload: "p", delayMs: 60_000 });
    const item = await q.get("a");
    expect(item?.state).toBe("deferred");
    expect(item?.readyAt).toBe((item?.enqueuedAt ?? 0) + 60_000);
  });

  it("reads an in-flight item with its lease end, and null once acked", async () => {
    const q = queue();
    await q.add({ id: "a", group: "g", sub: "s", payload: "p" });
    const [claimed] = await q.claim(1);
    const item = await q.get("a");
    expect(item?.state).toBe("inflight");
    expect(item?.leaseEndsAt).toBeGreaterThanOrEqual(item?.readyAt ?? 0);
    expect(item?.leaseEndsAt).toBeLessThanOrEqual(Date.now() + 5000 + 1000);
    expect(item).not.toHaveProperty("token");
    await q.ack("a", claimed?.token ?? "");
    expect(await q.get("a")).toBeNull();
  });

  it("counts failed attempts and sees the deferral after a fail", async () => {
    const q = queue();
    await q.add({ id: "a", group: "g", sub: "s", payload: "p" });
    const [claimed] = await q.claim(1);
    await q.fail("a", claimed?.token ?? "", 60_000, { countAttempt: true });
    expect(await q.get("a")).toMatchObject({ state: "deferred", attempts: 1, leaseEndsAt: null });
  });
});

describe("list", () => {
  it("splits the items by state", async () => {
    const q = queue(true);
    await q.add({ id: "head", group: "g", sub: "s", payload: "" });
    await q.add({ id: "next", group: "g", sub: "s", payload: "" });
    await q.add({ id: "later", group: "g", sub: "s2", payload: "", delayMs: 60_000 });
    await q.claim(10);
    const ids = async (state: GroupedItemState) => (await q.list(state)).items.map((i) => i.id);
    expect(await ids("inflight")).toEqual(["head"]);
    // Behind an in-flight head, an ordered item is still awaiting, as `stats` counts it.
    expect(await ids("awaiting")).toEqual(["next"]);
    expect(await ids("deferred")).toEqual(["later"]);
    const page = await q.list("inflight");
    expect(page.cursor).toBeNull();
    expect(page.items[0]?.leaseEndsAt).not.toBeNull();
  });

  it("returns an empty last page for an empty state", async () => {
    expect(await queue().list("awaiting")).toEqual({ items: [], cursor: null });
  });

  it("pages through more items than one page, each item once", async () => {
    const q = queue();
    await addMany(q, 25);
    const pages = await listAll(q, "awaiting", 10);
    expect(pages.map((p) => p.length)).toEqual([10, 10, 5]);
    expect(new Set(pages.flat()).size).toBe(25);
  });

  it("pages deferred items in the order they come due", async () => {
    const q = queue();
    for (let i = 0; i < 5; i += 1) {
      await q.add({ id: `d${i}`, group: "g", sub: "s", payload: "", delayMs: 60_000 - i * 1000 });
    }
    await q.add({ id: "now", group: "g", sub: "s", payload: "" });
    expect(await listAll(q, "deferred", 2)).toEqual([["d4", "d3"], ["d2", "d1"], ["d0"]]);
  });

  it("resumes after the cursor's item has left the state", async () => {
    const q = queue();
    for (let i = 0; i < 4; i += 1) {
      await q.add({ id: `a${i}`, group: "g", sub: "s", payload: "" });
    }
    const first = await q.list("awaiting", { limit: 2 });
    expect(first.items.map((i) => i.id)).toEqual(["a0", "a1"]);
    expect((await q.claim(2)).map((i) => i.id)).toEqual(["a0", "a1"]);
    const rest = await q.list("awaiting", { cursor: first.cursor, limit: 2 });
    expect(rest.items.map((i) => i.id)).toEqual(["a2", "a3"]);
  });

  it("caps the page size at 1000", async () => {
    const q = queue();
    await addMany(q, 1001);
    const page = await q.list("awaiting", { limit: 5000 });
    expect(page.items).toHaveLength(1000);
    expect(page.cursor).not.toBeNull();
  });

  it("rejects an unknown state before calling Valkey", async () => {
    const q = queue();
    // A JavaScript caller can pass any string.
    const state = "x" as GroupedItemState;
    await expect(q.list(state)).rejects.toThrow(
      new TypeError('unknown state "x"; expected awaiting, deferred or inflight'),
    );
  });

  it("rejects a bad limit or cursor", async () => {
    const q = queue();
    await expect(q.list("awaiting", { limit: 0 })).rejects.toThrow(RangeError);
    await expect(q.list("awaiting", { cursor: "garbage" })).rejects.toThrow(RangeError);
  });
});
