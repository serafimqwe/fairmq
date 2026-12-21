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
    expect(await redis.exists(`${q.prefix}later`, `${q.prefix}later:g:s`)).toBe(0);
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
    // Long enough that the first delayed item isn't due yet on a slow runner after 150 adds.
    for (let i = 0; i < 150; i++) {
      await add(q, `d${i}`, "s", 1000);
    }
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    await sleep(1100);
    expect(await drain(q, 150, 3000)).toHaveLength(150);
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

  it("brings a retried item back after its backoff, ahead of its subgroup's backlog", async () => {
    const q = queue();
    const backlog = 300;
    await add(q, "a");
    for (let i = 0; i < backlog; i += 100) {
      await q.addMany(
        Array.from({ length: 100 }, (_, k) => ({
          id: `b${i + k}`,
          group: "g",
          sub: "s",
          payload: "",
        })),
      );
    }
    const order: Array<string> = [];
    let failed = false;
    // Drains slowly, so the backlog outlasts the backoff many times over.
    const deadline = Date.now() + 20_000;
    while (order.length < backlog + 2 && Date.now() < deadline) {
      const items = await q.claim(2);
      if (items.length === 0) {
        await sleep(5);
        continue;
      }
      for (const item of items) {
        expect(item.claimedAt, item.id).toBeGreaterThanOrEqual(item.readyAt);
        order.push(item.id);
        if (item.id === "a" && !failed) {
          failed = true;
          await q.fail(item.id, item.token, 100, { countAttempt: true });
        } else {
          await q.ack(item.id, item.token);
        }
      }
      await sleep(10);
    }
    const first = order.indexOf("a");
    const again = order.lastIndexOf("a");
    expect(again).toBeGreaterThan(first);
    // Before the fix it came back only after the whole backlog.
    expect(again).toBeLessThan(backlog / 2);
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

describe("unordered queue during a deploy with an older version", () => {
  it("gets back deferred items whose marker an older claim dropped, on the next reap", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "later", "s", 100);
    // An older claim pops the marker as a vanished item; the list then empties and the subgroup leaves.
    expect(await redis.lrem(`${q.prefix}sub:g:s`, 1, "\0later")).toBe(1);
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    expect(await redis.zcard(`${q.prefix}subs:g`)).toBe(0);
    await sleep(150);
    expect(await q.claim(10)).toEqual([]);
    await q.reap();
    const [later] = await q.claim(10);
    expect(later.id).toBe("later");
    expect(later.claimedAt).toBeGreaterThanOrEqual(later.readyAt);
    await q.ack(later.id, later.token);
    expect(await q.claim(10)).toEqual([]);
    expect(
      await redis.exists(`${q.prefix}later`, `${q.prefix}later:g:s`, `${q.prefix}sub:g:s`),
    ).toBe(0);
  });

  it("repairs a subgroup that kept its marker but lost its score", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "later", "s", 100);
    await redis.zrem(`${q.prefix}subs:g`, "s");
    await redis.zrem(`${q.prefix}ready`, "g");
    await sleep(150);
    await q.reap();
    expect(ids(await q.claim(10))).toEqual(["later", "ready"]);
  });

  it("leaves a healthy subgroup as it is and checks it again later", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "later", "s", 60_000);
    const index = `${q.prefix}later`;
    const due = Number(await redis.zscore(index, "g\0s"));
    // Due in the index, though not yet in its zset: reap finds nothing to repair.
    await redis.zadd(index, 0, "g\0s");
    await q.reap();
    expect(Number(await redis.zscore(index, "g\0s"))).toBe(due);
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    expect(await q.claim(10)).toEqual([]);
  });

  it("drops an index entry whose deferred items are gone", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "later", "s", 60_000);
    await redis.del(`${q.prefix}later:g:s`);
    await redis.zadd(`${q.prefix}later`, 0, "g\0s");
    await q.reap();
    expect(await redis.exists(`${q.prefix}later`)).toBe(0);
  });

  it("removes a replaced schedule's run deferred in a shared subgroup", async () => {
    const q = queue();
    await add(q, "ready");
    const item = { group: "g", sub: "s", payload: "tick" };
    await q.schedule("tick", { every: { ms: 60_000 }, item });
    expect(await redis.zcard(`${q.prefix}later:g:s`)).toBe(1);
    await q.schedule("tick", { every: { ms: 120_000 }, item });
    expect(await redis.zcard(`${q.prefix}later:g:s`)).toBe(1);
    await q.unschedule("tick");
    expect(await redis.exists(`${q.prefix}later`, `${q.prefix}later:g:s`)).toBe(0);
    expect(await redis.lrange(`${q.prefix}sub:g:s`, 0, -1)).toEqual(["ready"]);
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    expect(await redis.zcard(`${q.prefix}subs:g`)).toBe(0);
  });

  it("scores the subgroup at its deferred item when an unscheduled run leaves it", async () => {
    const q = queue();
    const item = { group: "g", sub: "s", payload: "tick" };
    await q.schedule("tick", { every: { ms: 60_000 }, item });
    await add(q, "later", "s", 30_000);
    await q.unschedule("tick");
    expect(await q.groupsWaiting(10)).toEqual([]);
    const readyAt = (await q.get("later"))?.readyAt;
    expect(Number(await redis.zscore(`${q.prefix}subs:g`, "s"))).toBe(readyAt);
    expect(Number(await redis.zscore(`${q.prefix}ready`, "g"))).toBe(readyAt);
  });

  it("scores the subgroup at its deferred item when a rule change moves the run", async () => {
    const q = queue();
    const item = { group: "g", sub: "s", payload: "tick" };
    await q.schedule("tick", { every: { ms: 60_000 }, item });
    await add(q, "later", "s", 30_000);
    await q.schedule("tick", { every: { ms: 120_000 }, item });
    expect(await q.groupsWaiting(10)).toEqual([]);
    const poll = await q.poll(10);
    expect(poll.items).toEqual([]);
    expect(poll.waitMs).toBeGreaterThan(25_000);
  });

  it("checks a healthy due subgroup again only after a while, not on every reap", async () => {
    const q = queue();
    await add(q, "ready");
    await add(q, "later", "s", 50);
    // Paused, the subgroup gets no turn, so its due entry stays in the index.
    await q.pause("g");
    await sleep(100);
    await q.reap();
    const now = Number((await redis.time())[0]) * 1000;
    expect(Number(await redis.zscore(`${q.prefix}later`, "g\0s"))).toBeGreaterThan(now + 1000);
    await q.resume("g");
    expect(ids(await q.claim(10))).toEqual(["later", "ready"]);
  });

  it("removes a schedule's deferred run that was the subgroup's last entry", async () => {
    const q = queue();
    await add(q, "ready");
    const item = { group: "g", sub: "s", payload: "tick" };
    await q.schedule("tick", { every: { ms: 60_000 }, item });
    expect(ids(await q.claim(10))).toEqual(["ready"]);
    await q.unschedule("tick");
    expect(await redis.exists(`${q.prefix}sub:g:s`, `${q.prefix}later:g:s`)).toBe(0);
    expect(await redis.zcard(`${q.prefix}subs:g`)).toBe(0);
    expect(await redis.zcard(`${q.prefix}ready`)).toBe(0);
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
