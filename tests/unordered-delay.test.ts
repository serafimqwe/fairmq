import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { defineGroupedCommands, GroupedQueue, loadGroupedScripts } from "../src/index.js";
import type { GroupedItem } from "../src/index.js";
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

function queue(opts: Partial<GroupedQueue["options"]> = {}): GroupedQueue {
  return new GroupedQueue(redis, { name: "u", ordered: false, leaseMs: 5000, ...opts });
}

async function add(q: GroupedQueue, id: string, sub = "s", delayMs = 0) {
  return q.add({ id, group: "g", sub, payload: id, delayMs });
}

function ids(items: Array<GroupedItem>): Array<string> {
  return items.map((i) => i.id).sort();
}

/** Claims until `n` items came or `ms` passed, checking that none came before its ready time. */
async function drain(q: GroupedQueue, n: number, ms: number): Promise<Array<GroupedItem>> {
  const got: Array<GroupedItem> = [];
  const deadline = Date.now() + ms;
  while (got.length < n && Date.now() < deadline) {
    const items = await q.claim(10);
    for (const item of items) {
      expect(item.claimedAt, item.id).toBeGreaterThanOrEqual(item.readyAt);
      await q.ack(item.id, item.token);
    }
    got.push(...items);
    if (items.length === 0) {
      await sleep(5);
    }
  }
  return got;
}

describe("unordered queue with delays in a shared subgroup", () => {
  it("does not hand out a delayed item with a ready one of its subgroup (#57)", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "later", "s", 60_000);
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    expect(await q.claim(10)).toEqual([]);
    expect((await q.get("later"))?.state).toBe("deferred");
  });

  it("serves a ready item queued behind a delayed one at once", async () => {
    const q = queue();
    await add(q, "later", "s", 60_000);
    await add(q, "ready");
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    expect(await q.claim(10)).toEqual([]);
  });

  it("serves a ready item queued behind several delayed ones at once", async () => {
    const q = queue();
    await add(q, "later1", "s", 60_000);
    await add(q, "later2", "s", 30_000);
    await add(q, "ready");
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    const poll = await q.poll(10);
    expect(poll.items).toEqual([]);
    expect(poll.waitMs).toBeGreaterThan(25_000);
    expect(poll.waitMs).toBeLessThanOrEqual(30_000);
  });

  it("hands out each delayed item once it is due, not before", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "d200", "s", 200);
    await add(q, "d100", "s", 100);
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    const got = await drain(q, 2, 2000);
    expect(got.map((i) => i.id)).toEqual(["d100", "d200"]);
  });

  it("claims many items with mixed delays in one subgroup, none before its time", async () => {
    const q = queue();
    const n = 300;
    for (let i = 0; i < n; i++) {
      await add(q, `i${i}`, "s", i % 3 === 0 ? 0 : Math.floor(Math.random() * 400));
    }
    const got = await drain(q, n, 5000);
    expect(new Set(got.map((i) => i.id)).size).toBe(n);
    const stats = await q.stats();
    expect(stats.awaiting + stats.deferred + stats.inflight).toBe(0);
  });

  it("promotes more due items than one marker pop moves", async () => {
    const q = queue();
    await add(q, "ready");
    for (let i = 0; i < 150; i++) {
      await add(q, `d${i}`, "s", 50);
    }
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    await sleep(80);
    expect(await drain(q, 150, 2000)).toHaveLength(150);
  });

  it("does not hold the subgroup on a retry with backoff", async () => {
    const q = queue();
    await add(q, "a");
    await add(q, "b");
    const [a] = await q.claim(1);
    expect(a.id).toBe("a");
    await q.fail(a.id, a.token, 60_000, { countAttempt: true });
    expect(ids(await q.claim(10))).toEqual(["b"]);
    expect(await q.claim(10)).toEqual([]);
    expect((await q.get("a"))?.state).toBe("deferred");
  });

  it("does not hand out a deferred item with a ready one of its subgroup", async () => {
    const q = queue();
    await add(q, "a");
    const [a] = await q.claim(1);
    await add(q, "b");
    await q.fail(a.id, a.token, 60_000, { countAttempt: false, payload: "step2" });
    expect(ids(await q.claim(10))).toEqual(["b"]);
    expect(await q.claim(10)).toEqual([]);
  });

  it("brings a retried item back once its backoff ends", async () => {
    const q = queue();
    await add(q, "a");
    await add(q, "b");
    await add(q, "c", "s", 60_000);
    const [a] = await q.claim(1);
    await q.fail(a.id, a.token, 150, { countAttempt: true });
    const got = await drain(q, 2, 2000);
    expect(got.map((i) => i.id)).toEqual(["b", "a"]);
    expect(got[1].attempts).toBe(1);
    expect(await q.claim(10)).toEqual([]);
  });

  it("puts a lone retried item back on its own time", async () => {
    const q = queue();
    await add(q, "a");
    const [a] = await q.claim(1);
    await q.fail(a.id, a.token, 100, { countAttempt: true });
    expect(await q.claim(10)).toEqual([]);
    expect((await drain(q, 1, 2000)).map((i) => i.id)).toEqual(["a"]);
  });

  it("counts neither deferred items nor the marker as awaiting in groupStats", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "later", "s", 60_000);
    await add(q, "other", "t");
    expect((await q.groupStats("g")).awaiting).toBe(2);
  });

  it("holds a delayed item queued before the fix when it reaches the head", async () => {
    const q = queue();
    await add(q, "ready");
    // The pre-fix layout: a delayed item pushed into the list of a subgroup that is already due.
    const time = await redis.time();
    const nb = Number(time[0]) * 1000 + 60_000;
    await redis.hset(`${q.prefix}item:old`, {
      p: "old",
      g: "g",
      s: "s",
      att: 0,
      c: 1,
      nb,
      enq: nb,
    });
    await redis.zadd(`${q.prefix}enq`, nb, "old");
    await redis.lpush(`${q.prefix}sub:g:s`, "old");
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    expect(await q.claim(10)).toEqual([]);
    expect((await q.get("old"))?.state).toBe("deferred");
  });

  it("drops a marker whose deferred items are gone", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "later", "s", 60_000);
    await redis.del(`${q.prefix}later:g:s`);
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    expect(await q.claim(10)).toEqual([]);
    expect(await redis.exists(`${q.prefix}sub:g:s`)).toBe(0);
    expect(await redis.zcard(`${q.prefix}subs:g`)).toBe(0);
  });
});

describe("ordered queue with delays in a subgroup", () => {
  it("keeps the order: a ready item waits behind a delayed head", async () => {
    const q = queue({ ordered: true });
    await add(q, "later", "s", 150);
    await add(q, "ready");
    expect(await q.claim(10)).toEqual([]);
    const got: Array<string> = [];
    const deadline = Date.now() + 2000;
    while (got.length < 2 && Date.now() < deadline) {
      const items = await q.claim(10);
      for (const item of items) {
        expect(item.claimedAt).toBeGreaterThanOrEqual(item.readyAt);
        got.push(item.id);
        await q.ack(item.id, item.token);
      }
      await sleep(5);
    }
    expect(got).toEqual(["later", "ready"]);
  });

  it("holds a delayed item behind its ready head until it is due", async () => {
    const q = queue({ ordered: true });
    await add(q, "ready");
    await add(q, "later", "s", 60_000);
    const [ready] = await q.claim(10);
    expect(ready.id).toBe("ready");
    await q.ack(ready.id, ready.token);
    expect(await q.claim(10)).toEqual([]);
  });
});
