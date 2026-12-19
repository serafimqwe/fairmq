import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import {
  defineGroupedCommands,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "../src/index.js";
import type {
  GroupedDropInfo,
  GroupedQueueOptions,
  GroupedRedis,
  GroupedWorkerOptions,
} from "../src/index.js";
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

async function serverNowMs(): Promise<number> {
  const [seconds, micros] = await redis.time();
  return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
}

function queue(opts: Partial<GroupedQueueOptions> = {}): GroupedQueue {
  return new GroupedQueue(redis, { name: "dl", ordered: true, leaseMs: 5000, ...opts });
}

function start(
  q: GroupedQueue,
  opts: Partial<GroupedWorkerOptions> & Pick<GroupedWorkerOptions, "handler">,
) {
  const blocking = new Redis(url, { maxRetriesPerRequest: null });
  const worker = startGroupedWorker({
    queue: q,
    blocking,
    concurrency: 1,
    maxAttempts: 3,
    backoffMs: () => 0,
    log: { warn: () => {}, error: () => {} },
    ...opts,
  });
  cleanups.push(async () => {
    await worker.stop();
    await blocking.quit();
  });
  return worker;
}

async function waitFor(check: () => void | Promise<void>, timeout = 3000): Promise<void> {
  await vi.waitFor(check, { timeout, interval: 10 });
}

/** Adds the item and drops it at once, as a worker would. */
async function drop(q: GroupedQueue, id: string, info?: GroupedDropInfo): Promise<void> {
  await q.add({ id, group: "g", sub: "s", payload: `p-${id}` });
  const [item] = await q.claim(1);
  expect(item?.id).toBe(id);
  expect(await q.ack(id, item?.token ?? "", "dropped", info)).toBe(true);
}

async function droppedIds(q: GroupedQueue): Promise<Array<string>> {
  return (await q.listDropped({ limit: 1000 })).items.map((i) => i.id);
}

class InvalidRecipientError extends Error {
  override name = "InvalidRecipientError";
}

describe("worker drops land in the dead letter set", () => {
  it("keeps an item that ran out of attempts, with its last error", async () => {
    const q = queue();
    await q.add({ id: "x", group: "g", sub: "s", payload: "p" });
    start(q, {
      maxAttempts: 2,
      handler: async (item) => {
        throw new Error(`boom ${item.attempts}`);
      },
    });
    await waitFor(async () => expect((await q.stats()).deadLetters).toBe(1));
    expect(await q.has("x")).toBe(false);
    const [dead] = (await q.listDropped()).items;
    expect(dead).toMatchObject({
      id: "x",
      payload: "p",
      group: "g",
      sub: "s",
      attempts: 1,
      reason: "attempts",
      error: "Error: boom 1",
    });
    expect(dead?.droppedAt).toBeGreaterThanOrEqual(dead?.enqueuedAt ?? Infinity);
    expect((await q.stats()).counters).toMatchObject({ retried: 1, dropped: 1 });
  });

  it("keeps an item isTerminal rejected, on the first failure", async () => {
    const q = queue();
    await q.add({ id: "x", group: "g", sub: "s", payload: "p" });
    start(q, {
      isTerminal: (err) => err instanceof InvalidRecipientError,
      handler: async () => {
        throw new InvalidRecipientError("no such number");
      },
    });
    await waitFor(async () => expect(await droppedIds(q)).toEqual(["x"]));
    expect((await q.listDropped()).items[0]).toMatchObject({
      attempts: 0,
      reason: "terminal",
      error: "InvalidRecipientError: no such number",
    });
  });

  it("keeps an item whose lease expired on its last attempt", async () => {
    const q = queue({ leaseMs: 30 });
    await q.add({ id: "x", group: "g", sub: "s", payload: "p" });
    await q.claim(1);
    await sleep(60);
    expect(await q.reap(100, 0, 1)).toBe(1);
    expect((await q.listDropped()).items[0]).toMatchObject({
      id: "x",
      payload: "p",
      reason: "reaped",
      error: "",
    });
    expect((await q.stats()).counters.dropped).toBe(1);
  });

  it("serves the next item of an ordered subgroup after a drop", async () => {
    const q = queue();
    await drop(q, "a");
    await q.add({ id: "b", group: "g", sub: "s", payload: "" });
    expect((await q.claim(1)).map((i) => i.id)).toEqual(["b"]);
  });
});

describe("the stored error", () => {
  it("keeps name and message only, cut to 200 characters", async () => {
    const q = queue();
    const err = Object.assign(new Error("x".repeat(500)), { phone: "+5511999999999" });
    await drop(q, "a", { reason: "terminal", error: err });
    await drop(q, "b", { reason: "attempts", error: "plain string" });
    await drop(q, "c");
    const [a, b, c] = (await q.listDropped()).items;
    expect(a?.error).toBe(`Error: ${"x".repeat(193)}`);
    expect(a?.error).not.toContain("5511");
    expect(b).toMatchObject({ reason: "attempts", error: "plain string" });
    expect(c).toMatchObject({ reason: "terminal", error: "" });
  });
});

describe("listDropped", () => {
  it("returns an empty last page when nothing was dropped", async () => {
    expect(await queue().listDropped()).toEqual({ items: [], cursor: null });
  });

  it("pages oldest drop first, each entry once", async () => {
    const q = queue({ ordered: false });
    const ids = Array.from({ length: 25 }, (_, i) => `id:${String(i).padStart(2, "0")}`);
    for (const id of ids) {
      await drop(q, id);
    }
    const pages: Array<Array<string>> = [];
    let cursor: string | null = null;
    do {
      const page = await q.listDropped({ cursor, limit: 10 });
      pages.push(page.items.map((i) => i.id));
      ({ cursor } = page);
    } while (cursor !== null);
    expect(pages.map((p) => p.length)).toEqual([10, 10, 5]);
    expect(pages.flat()).toEqual(ids);
  });

  it("resumes after the cursor's entry was retried", async () => {
    const q = queue({ ordered: false });
    for (const id of ["a", "b", "c", "d"]) {
      await drop(q, id);
    }
    const first = await q.listDropped({ limit: 2 });
    expect(first.items.map((i) => i.id)).toEqual(["a", "b"]);
    expect(await q.retryDropped("b")).toBe(true);
    const rest = await q.listDropped({ cursor: first.cursor });
    expect(rest.items.map((i) => i.id)).toEqual(expect.arrayContaining(["c", "d"]));
  });

  it("rejects a bad limit or cursor", async () => {
    const q = queue();
    await expect(q.listDropped({ limit: 0 })).rejects.toThrow(RangeError);
    await expect(q.listDropped({ cursor: "garbage" })).rejects.toThrow(RangeError);
  });
});

describe("retryDropped", () => {
  it("puts the item back with its payload and attempts reset", async () => {
    const q = queue();
    await q.add({ id: "x", group: "g", sub: "s", payload: "p", cost: 0 });
    const [claimed] = await q.claim(1);
    await q.fail("x", claimed?.token ?? "", 0, { countAttempt: true });
    const [again] = await q.claim(1);
    expect(again?.attempts).toBe(1);
    await q.ack("x", again?.token ?? "", "dropped", { reason: "attempts" });

    expect(await q.retryDropped("x")).toBe(true);
    expect(await q.get("x")).toMatchObject({ payload: "p", attempts: 0, state: "awaiting" });
    expect(await q.listDropped()).toEqual({ items: [], cursor: null });
    expect((await q.stats()).deadLetters).toBe(0);
    expect((await q.claim(1)).map((i) => i.id)).toEqual(["x"]);
    expect(await q.retryDropped("x")).toBe(false);
  });

  it("keeps a schedule run's schedule, and runs it again without firing a window", async () => {
    // Unordered: the retried run must not wait behind the schedule's next run.
    const q = queue({ ordered: false });
    const at = await q.schedule("tick", {
      every: { ms: 300 },
      item: { group: "g", payload: "p" },
    });
    // Due on Valkey's clock, which can be tens of ms off from the host's.
    await vi.waitFor(async () => expect(await serverNowMs()).toBeGreaterThanOrEqual(at), {
      timeout: 5000,
      interval: 10,
    });
    const [run] = await q.claim(1);
    expect(await q.startScheduledRun(run)).toBe("run");
    await q.ack(run.id, run.token, "dropped", { reason: "terminal" });
    const [dead] = (await q.listDropped()).items;
    expect(dead).toMatchObject({ id: `tick:${at}`, schedule: "tick" });

    const before = await q.listSchedules();
    expect(await q.retryDropped(run.id)).toBe(true);
    const again = (await q.claim(5)).find((i) => i.id === run.id);
    if (again === undefined) {
      throw new Error("the retried run was not claimed");
    }
    expect(again.schedule).toBe("tick");
    expect(await q.startScheduledRun(again)).toBe("run");
    expect(await q.listSchedules()).toEqual(before);
  });

  it("returns false for an unknown id", async () => {
    expect(await queue().retryDropped("nope")).toBe(false);
  });

  it("goes behind an ordered subgroup's head in flight", async () => {
    const q = queue();
    await drop(q, "x");
    await q.add({ id: "head", group: "g", sub: "s", payload: "" });
    const [head] = await q.claim(1);
    expect(await q.retryDropped("x")).toBe(true);
    expect(await q.claim(1)).toEqual([]);
    await q.ack("head", head?.token ?? "");
    expect((await q.claim(1)).map((i) => i.id)).toEqual(["x"]);
  });
});

describe("a paused group", () => {
  it("still sends an item dropped in flight to the dead letter set", async () => {
    const q = queue();
    await q.add({ id: "x", group: "g", sub: "s", payload: "p" });
    await q.add({ id: "y", group: "g", sub: "s", payload: "" });
    const [item] = await q.claim(1);
    await q.pause("g");
    expect(await q.ack("x", item?.token ?? "", "dropped", { reason: "attempts" })).toBe(true);
    expect(await droppedIds(q)).toEqual(["x"]);
    expect(await q.claim(1)).toEqual([]);
  });

  it("keeps an item retried into it out of ready until resume", async () => {
    const q = queue();
    await drop(q, "x");
    await q.pause("g");
    expect(await q.retryDropped("x")).toBe(true);
    expect(await redis.zscore(`${q.prefix}ready`, "g")).toBeNull();
    expect(await q.claim(1)).toEqual([]);
    await q.resume("g");
    expect((await q.claim(1)).map((i) => i.id)).toEqual(["x"]);
  });
});

describe("an id added again after its drop", () => {
  it("is a new item, and blocks retryDropped until it leaves", async () => {
    const q = queue();
    await drop(q, "x");
    expect(await q.add({ id: "x", group: "g", sub: "s", payload: "new" })).toBe(true);
    await expect(q.retryDropped("x")).rejects.toThrow(/in the queue again/);
    expect(await droppedIds(q)).toEqual(["x"]);
    expect((await q.get("x"))?.payload).toBe("new");

    const [item] = await q.claim(1);
    await q.ack("x", item?.token ?? "", "dropped", { reason: "terminal", error: "second" });
    const { items } = await q.listDropped();
    expect(items).toHaveLength(1);
    expect(items[0]).toMatchObject({ id: "x", payload: "new", error: "second" });
  });
});

describe("purgeDropped", () => {
  it("deletes only what was dropped at least olderThanMs ago", async () => {
    const q = queue();
    await drop(q, "old");
    await sleep(80);
    await drop(q, "new");
    expect(await q.purgeDropped({ olderThanMs: 40 })).toBe(1);
    expect(await droppedIds(q)).toEqual(["new"]);
    expect(await q.purgeDropped()).toBe(1);
    expect(await droppedIds(q)).toEqual([]);
    expect(await redis.exists(`${q.prefix}dead:new`)).toBe(0);
  });

  it("deletes more than one script's batch", async () => {
    const q = queue({ ordered: false });
    const n = 1203;
    await q.addMany(
      Array.from({ length: n }, (_, i) => ({
        id: `i${i}`,
        group: `g${i % 7}`,
        sub: "s",
        payload: "",
      })),
    );
    const claimed = [...(await q.claim(1000)), ...(await q.claim(1000))];
    expect(claimed).toHaveLength(n);
    await Promise.all(claimed.map((i) => q.ack(i.id, i.token, "dropped")));
    expect((await q.stats()).deadLetters).toBe(n);
    expect(await q.purgeDropped()).toBe(n);
    expect((await q.stats()).deadLetters).toBe(0);
  });
});

describe("the caps", () => {
  it("keeps at most maxCount, dropping the oldest", async () => {
    const q = queue({ deadLetter: { maxCount: 3 } });
    for (const id of ["d0", "d1", "d2", "d3", "d4"]) {
      await drop(q, id);
    }
    expect(await droppedIds(q)).toEqual(["d2", "d3", "d4"]);
    expect(await redis.exists(`${q.prefix}dead:d0`)).toBe(0);
  });

  it("trims a few per drop, so lowering maxCount converges", async () => {
    const wide = queue({ ordered: false });
    for (let i = 0; i < 30; i += 1) {
      await drop(wide, `d${String(i).padStart(2, "0")}`);
    }
    const narrow = queue({ ordered: false, deadLetter: { maxCount: 5 } });
    await drop(narrow, "n1");
    expect((await narrow.stats()).deadLetters).toBe(21);
    await drop(narrow, "n2");
    await drop(narrow, "n3");
    expect((await narrow.stats()).deadLetters).toBe(5);
  });

  it("drops entries older than maxAgeMs on the next drop", async () => {
    const q = queue({ deadLetter: { maxAgeMs: 50 } });
    await drop(q, "old");
    await sleep(80);
    await drop(q, "new");
    expect(await droppedIds(q)).toEqual(["new"]);
  });

  it("drops entries older than maxAgeMs on reap, without new drops", async () => {
    const q = queue({ deadLetter: { maxAgeMs: 50 } });
    await drop(q, "old");
    await sleep(80);
    expect(await q.reap()).toBe(0);
    expect(await droppedIds(q)).toEqual([]);
  });

  it("deadLetter: false deletes a dropped item, as before", async () => {
    const q = queue({ deadLetter: false });
    await drop(q, "x");
    expect(await q.has("x")).toBe(false);
    expect(await q.listDropped()).toEqual({ items: [], cursor: null });
    expect(await q.stats()).toMatchObject({ deadLetters: 0, counters: { dropped: 1 } });
    expect(await q.retryDropped("x")).toBe(false);
  });

  it("rejects caps that would keep nothing", () => {
    expect(() => queue({ deadLetter: { maxCount: 0 } })).toThrow(RangeError);
    expect(() => queue({ deadLetter: { maxCount: 1.5 } })).toThrow(RangeError);
    expect(() => queue({ deadLetter: { maxAgeMs: 0 } })).toThrow(RangeError);
  });
});
