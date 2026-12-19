import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import { diag, DiagLogLevel } from "@opentelemetry/api";
import type { Attributes, Meter } from "@opentelemetry/api";
import { DataPointType, MeterProvider, MetricReader } from "@opentelemetry/sdk-metrics";
import type { MetricData } from "@opentelemetry/sdk-metrics";
import {
  combineHooks,
  defineGroupedCommands,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "../src/index.js";
import type { GroupedItem, GroupedSettledOutcome } from "../src/index.js";
import { instrumentQueue, workerMetrics } from "../src/otel.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let url: string;
let redis: ReturnType<typeof defineGroupedCommands>;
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
  vi.restoreAllMocks();
});

class InMemoryReader extends MetricReader {
  protected async onShutdown(): Promise<void> {}
  protected async onForceFlush(): Promise<void> {}
}

interface Point {
  value: unknown;
  attributes: Attributes;
}

function metrics(): { meter: Meter; collect: () => Promise<Map<string, MetricData>> } {
  const reader = new InMemoryReader();
  const provider = new MeterProvider({ readers: [reader] });
  cleanups.push(() => provider.shutdown());
  return {
    meter: provider.getMeter("fairqueue-test"),
    collect: async () => {
      const { resourceMetrics, errors } = await reader.collect();
      expect(errors).toEqual([]);
      const byName = new Map<string, MetricData>();
      for (const scope of resourceMetrics.scopeMetrics) {
        for (const metric of scope.metrics) {
          byName.set(metric.descriptor.name, metric);
        }
      }
      return byName;
    },
  };
}

function points(all: Map<string, MetricData>, name: string): Array<Point> {
  const metric = all.get(name);
  return (metric?.dataPoints ?? []).map(({ value, attributes }) => ({ value, attributes }));
}

function valueAt(
  all: Map<string, MetricData>,
  name: string,
  attributes: Attributes,
): number | undefined {
  const value = points(all, name).find((p) => isDeepStrictEqual(p.attributes, attributes))?.value;
  return typeof value === "number" ? value : undefined;
}

function queue(opts: Partial<GroupedQueue["options"]> = {}): GroupedQueue {
  return new GroupedQueue(redis, { name: "q", ordered: false, leaseMs: 5000, ...opts });
}

async function add(q: GroupedQueue, id: string, group: string, delayMs = 0) {
  return q.add({ id, group, sub: id, payload: id, delayMs });
}

describe("instrumentQueue", () => {
  it("exports stats() as gauges and counters, with units and attributes", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await add(q, "a2", "a");
    await add(q, "b1", "b");
    await add(q, "c1", "c", 60_000);
    const [first] = await q.claim(1);
    expect(await q.ack(first.id, first.token, "done")).toBe(true);
    await q.claim(1);
    const { meter, collect } = metrics();
    instrumentQueue(q, { meter });

    const all = await collect();
    const stats = await q.stats();
    expect(stats).toMatchObject({ awaiting: 1, deferred: 1, inflight: 1 });
    expect(all.get("fairqueue.queue.items")?.descriptor).toMatchObject({ unit: "{item}" });
    expect(all.get("fairqueue.queue.items")?.dataPointType).toBe(DataPointType.GAUGE);
    expect(points(all, "fairqueue.queue.items")).toEqual([
      { value: 1, attributes: { queue: "q", state: "awaiting" } },
      { value: 1, attributes: { queue: "q", state: "deferred" } },
      { value: 1, attributes: { queue: "q", state: "inflight" } },
    ]);
    expect(all.get("fairqueue.queue.groups")?.descriptor.unit).toBe("{group}");
    expect(points(all, "fairqueue.queue.groups")).toEqual([
      { value: stats.groups, attributes: { queue: "q" } },
    ]);
    expect(all.get("fairqueue.queue.oldest_wait")?.descriptor.unit).toBe("s");
    const [oldest] = points(all, "fairqueue.queue.oldest_wait");
    expect(oldest?.attributes).toEqual({ queue: "q" });
    expect(oldest?.value).toBeGreaterThanOrEqual(0);
    expect(oldest?.value).toBeLessThan(5);

    for (const [name, unit] of [
      ["fairqueue.queue.groups.paused", "{group}"],
      ["fairqueue.queue.paused", ""],
      ["fairqueue.queue.dead_letters", "{item}"],
      ["fairqueue.queue.workers", "{worker}"],
      ["fairqueue.queue.schedules", "{schedule}"],
    ]) {
      expect(all.get(name)?.descriptor.unit).toBe(unit);
      expect(points(all, name)).toEqual([{ value: 0, attributes: { queue: "q" } }]);
    }

    const settled = all.get("fairqueue.queue.items.settled");
    expect(settled?.descriptor.unit).toBe("{item}");
    expect(settled?.dataPointType).toBe(DataPointType.SUM);
    expect(settled?.dataPointType === DataPointType.SUM && settled.isMonotonic).toBe(true);
    expect(points(all, "fairqueue.queue.items.settled")).toEqual(
      ["done", "dropped", "retried", "deferred", "reaped", "stale"].map((outcome) => ({
        value: outcome === "done" ? 1 : 0,
        attributes: { queue: "q", outcome },
      })),
    );
  });

  it("exports the live workers from stats()", async () => {
    const q = queue();
    const beat = { ttlMs: 60_000, host: "h", pid: 1, concurrency: 1, busy: 0 };
    await q.extend([], { ...beat, workerId: "w1" });
    await q.extend([], { ...beat, workerId: "w2" });
    const { meter, collect } = metrics();
    instrumentQueue(q, { meter });
    expect(points(await collect(), "fairqueue.queue.workers")).toEqual([
      { value: 2, attributes: { queue: "q" } },
    ]);
    await q.removeWorker("w1");
    expect(points(await collect(), "fairqueue.queue.workers")).toEqual([
      { value: 1, attributes: { queue: "q" } },
    ]);
  });

  it("exports the schedules from stats()", async () => {
    const q = queue();
    const item = { group: "g", payload: "" };
    await q.schedule("a", { every: { ms: 600_000 }, item });
    await q.schedule("b", { every: { ms: 600_000 }, item });
    const { meter, collect } = metrics();
    instrumentQueue(q, { meter });
    expect(points(await collect(), "fairqueue.queue.schedules")).toEqual([
      { value: 2, attributes: { queue: "q" } },
    ]);
    await q.unschedule("a");
    expect(points(await collect(), "fairqueue.queue.schedules")).toEqual([
      { value: 1, attributes: { queue: "q" } },
    ]);
  });

  it("exports paused groups, pauseAll and dead letters from stats()", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await add(q, "b1", "b");
    await q.pause("a");
    const [b] = await q.claim(1);
    expect(await q.ack(b.id, b.token, "dropped")).toBe(true);
    await q.pauseAll();

    const { meter, collect } = metrics();
    instrumentQueue(q, { meter });
    const all = await collect();
    expect(points(all, "fairqueue.queue.groups.paused")).toEqual([
      { value: 1, attributes: { queue: "q" } },
    ]);
    expect(points(all, "fairqueue.queue.paused")).toEqual([
      { value: 1, attributes: { queue: "q" } },
    ]);
    expect(points(all, "fairqueue.queue.dead_letters")).toEqual([
      { value: 1, attributes: { queue: "q" } },
    ]);
  });

  it("exports the groups waiting longest for their turn by rank, top N only, with their state", async () => {
    const q = queue({ ratePerSecond: 10, burst: 1 });
    await add(q, "a1", "a");
    await add(q, "a2", "a");
    await add(q, "b1", "b");
    await sleep(20);
    await q.claim(1);
    await q.claim(5);
    await add(q, "c1", "c");
    const waiting = await q.groupsWaiting(10);
    expect(waiting.map((w) => w.state)).toContain("rate-limited");

    const { meter, collect } = metrics();
    instrumentQueue(q, { meter });
    const all = await collect();
    expect(all.get("fairqueue.group.turn_wait")?.descriptor.unit).toBe("s");
    const turns = points(all, "fairqueue.group.turn_wait");
    const ready = waiting.filter((w) => w.state === "ready");
    const limited = waiting.filter((w) => w.state === "rate-limited");
    expect(turns.map((p) => p.attributes)).toEqual(
      expect.arrayContaining([
        ...ready.map((_, index) => ({ queue: "q", state: "ready", rank: index + 1 })),
        ...limited.map((_, index) => ({ queue: "q", state: "rate-limited", rank: index + 1 })),
      ]),
    );
    expect(turns).toHaveLength(waiting.length);
    for (const p of turns) {
      expect(p.value).toBeGreaterThanOrEqual(0);
      expect(p.value).toBeLessThan(1);
    }

    const top1 = metrics();
    instrumentQueue(q, { meter: top1.meter, groupsWaiting: 1 });
    expect(points(await top1.collect(), "fairqueue.group.turn_wait")).toHaveLength(1);
  });

  it("reads stats() and groupsWaiting() once per collection, not once per instrument", async () => {
    const q = queue();
    await add(q, "a1", "a");
    const stats = vi.spyOn(q, "stats");
    const groupsWaiting = vi.spyOn(q, "groupsWaiting");
    const { meter, collect } = metrics();
    instrumentQueue(q, { meter, groupsWaiting: 3 });
    await collect();
    expect(stats).toHaveBeenCalledOnce();
    expect(groupsWaiting).toHaveBeenCalledExactlyOnceWith(3);
  });

  it("skips groupsWaiting() when N is 0", async () => {
    const q = queue();
    await add(q, "a1", "a");
    const groupsWaiting = vi.spyOn(q, "groupsWaiting");
    const { meter, collect } = metrics();
    instrumentQueue(q, { meter, groupsWaiting: 0 });
    const all = await collect();
    expect(groupsWaiting).not.toHaveBeenCalled();
    expect(points(all, "fairqueue.group.turn_wait")).toEqual([]);
    expect(points(all, "fairqueue.queue.items")).toHaveLength(3);
  });

  it("logs a failed read and still exports what the other read returned", async () => {
    const q = queue();
    await add(q, "a1", "a");
    const warn = vi.fn();

    const statsDown = metrics();
    instrumentQueue(q, { meter: statsDown.meter, log: { warn } });
    vi.spyOn(q, "stats").mockRejectedValueOnce(new Error("stats down"));
    let all = await statsDown.collect();
    expect(points(all, "fairqueue.queue.items")).toEqual([]);
    expect(points(all, "fairqueue.group.turn_wait")).toHaveLength(1);
    expect(warn).toHaveBeenCalledExactlyOnceWith(
      { err: expect.objectContaining({ message: "stats down" }) },
      "fairqueue metrics: stats() failed",
    );

    warn.mockClear();
    const waitingDown = metrics();
    instrumentQueue(q, { meter: waitingDown.meter, log: { warn } });
    vi.spyOn(q, "groupsWaiting").mockRejectedValueOnce(new Error("zset down"));
    all = await waitingDown.collect();
    expect(points(all, "fairqueue.queue.items")).toHaveLength(3);
    expect(points(all, "fairqueue.group.turn_wait")).toEqual([]);
    expect(warn).toHaveBeenCalledExactlyOnceWith(
      { err: expect.objectContaining({ message: "zset down" }) },
      "fairqueue metrics: groupsWaiting() failed",
    );
  });

  it("names groups through groupLabel, the longest wait per label, and keeps the rank for the rest", async () => {
    const q = queue();
    await add(q, "a1", "vip-a");
    await sleep(30);
    await add(q, "b1", "vip-b");
    await sleep(5);
    await add(q, "c1", "c");
    const { meter, collect } = metrics();
    instrumentQueue(q, {
      meter,
      groupLabel: (group) => (group.startsWith("vip") ? "vip" : undefined),
    });
    const all = await collect();
    const turns = points(all, "fairqueue.group.turn_wait");
    expect(turns.map((p) => p.attributes)).toEqual([
      { queue: "q", state: "ready", group_label: "vip" },
      { queue: "q", state: "ready", rank: 3 },
    ]);
    const [vip, rest] = turns.map((p) => Number(p.value));
    expect(vip).toBeGreaterThanOrEqual(0.025);
    expect(vip).toBeGreaterThan(rest ?? 0);

    const names = metrics();
    instrumentQueue(q, { meter: names.meter, groupLabel: (group) => group });
    expect(
      points(await names.collect(), "fairqueue.group.turn_wait").map((p) => p.attributes),
    ).toEqual(
      ["vip-a", "vip-b", "c"].map((group) => ({ queue: "q", state: "ready", group_label: group })),
    );
  });

  it("ranks within each state, longest first, and leaves out a pause with no end", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await add(q, "b1", "b");
    await add(q, "c1", "c");
    await add(q, "d1", "d");
    // Pause ends on Valkey's clock: the host's may run ahead of a Docker VM's.
    const [seconds, micros] = await redis.time();
    const now = Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
    await q.pause("a", now + 30_000);
    await q.pause("b", now + 60_000);
    await q.pause("c");
    expect((await q.groupsWaiting(10)).map((w) => [w.group, w.state, w.waitingMs < 0])).toEqual([
      ["d", "ready", false],
      ["a", "paused", false],
      ["b", "paused", false],
      ["c", "paused", true],
    ]);
    const { meter, collect } = metrics();
    instrumentQueue(q, { meter });
    const all = await collect();
    expect(points(all, "fairqueue.group.turn_wait").map((p) => p.attributes)).toEqual(
      expect.arrayContaining([
        { queue: "q", state: "ready", rank: 1 },
        { queue: "q", state: "paused", rank: 1 },
        { queue: "q", state: "paused", rank: 2 },
      ]),
    );
    expect(points(all, "fairqueue.group.turn_wait")).toHaveLength(3);
    const first = valueAt(all, "fairqueue.group.turn_wait", {
      queue: "q",
      state: "paused",
      rank: 1,
    });
    const second = valueAt(all, "fairqueue.group.turn_wait", {
      queue: "q",
      state: "paused",
      rank: 2,
    });
    expect(first).toBeGreaterThan(55);
    expect(first).toBeLessThanOrEqual(60);
    expect(second).toBeGreaterThan(25);
    expect(second).toBeLessThanOrEqual(30);
  });

  it("reports 0 for a rank that left the top N, instead of its last wait", async () => {
    const q = queue();
    await add(q, "a1", "a");
    await sleep(5);
    await add(q, "b1", "b");
    const { meter, collect } = metrics();
    instrumentQueue(q, { meter, groupsWaiting: 2 });
    let all = await collect();
    expect(points(all, "fairqueue.group.turn_wait").map((p) => p.attributes)).toEqual([
      { queue: "q", state: "ready", rank: 1 },
      { queue: "q", state: "ready", rank: 2 },
    ]);

    await q.claim(1);
    all = await collect();
    expect(valueAt(all, "fairqueue.group.turn_wait", { queue: "q", state: "ready", rank: 2 })).toBe(
      0,
    );
    expect(
      valueAt(all, "fairqueue.group.turn_wait", { queue: "q", state: "ready", rank: 1 }),
    ).toBeGreaterThanOrEqual(0);
  });

  it("logs through OTel's diag when given no log", async () => {
    const q = queue();
    const logger = {
      error: vi.fn(),
      warn: vi.fn(),
      info: vi.fn(),
      debug: vi.fn(),
      verbose: vi.fn(),
    };
    diag.setLogger(logger, DiagLogLevel.WARN);
    cleanups.push(async () => diag.disable());
    const { meter, collect } = metrics();
    instrumentQueue(q, { meter });
    vi.spyOn(q, "stats").mockRejectedValueOnce(new Error("stats down"));
    await collect();
    expect(logger.warn).toHaveBeenCalledWith(
      "fairqueue metrics: stats() failed",
      expect.objectContaining({ message: "stats down" }),
    );
  });

  it("stops reading the queue after stop()", async () => {
    const q = queue();
    await add(q, "a1", "a");
    const stats = vi.spyOn(q, "stats");
    const { meter, collect } = metrics();
    const instrumentation = instrumentQueue(q, { meter });
    instrumentation.stop();
    const all = await collect();
    expect(stats).not.toHaveBeenCalled();
    expect(points(all, "fairqueue.queue.items")).toEqual([]);
  });
});

function item(group: string): GroupedItem {
  return {
    id: `id-${group}`,
    group,
    sub: "s",
    payload: "",
    attempts: 0,
    token: "t",
    enqueuedAt: 0,
    readyAt: 0,
    claimedAt: 0,
  };
}

describe("workerMetrics", () => {
  it("records wait and duration per item, by outcome and group label, from a real worker", async () => {
    const q = queue({ name: "w" });
    await add(q, "x", "vip-1");
    await add(q, "y", "other");
    const { meter, collect } = metrics();
    const settled: Array<GroupedSettledOutcome> = [];
    const blocking = new Redis(url, { maxRetriesPerRequest: null });
    const worker = startGroupedWorker({
      queue: q,
      blocking,
      concurrency: 2,
      maxAttempts: 3,
      backoffMs: () => 0,
      log: { warn: () => {}, error: () => {} },
      handler: async (it) => {
        await sleep(20);
        if (it.id === "y" && it.attempts === 0) {
          throw new Error("once");
        }
      },
      ...combineHooks(
        workerMetrics(q, {
          meter,
          concurrency: 2,
          groupLabel: (group) => (group.startsWith("vip") ? "vip" : undefined),
        }),
        { onSettled: (event) => settled.push(event.outcome) },
      ),
    });
    cleanups.push(async () => {
      await worker.stop();
      await blocking.quit();
    });
    await vi.waitFor(() => expect(settled).toHaveLength(3), { timeout: 3000, interval: 10 });

    const all = await collect();
    const wait = all.get("fairqueue.item.wait");
    expect(wait?.descriptor.unit).toBe("s");
    expect(wait?.dataPointType).toBe(DataPointType.HISTOGRAM);
    const waitCounts = (wait?.dataPoints ?? []).map((p) => ({
      attributes: p.attributes,
      count: (p.value as { count: number }).count,
    }));
    expect(waitCounts).toEqual(
      expect.arrayContaining([
        { attributes: { queue: "w", group_label: "vip" }, count: 1 },
        { attributes: { queue: "w" }, count: 2 },
      ]),
    );
    expect(waitCounts).toHaveLength(2);

    const duration = all.get("fairqueue.item.duration");
    expect(duration?.descriptor.unit).toBe("s");
    const runs = (duration?.dataPoints ?? []).map((p) => {
      const value = p.value as { count: number; min?: number };
      return { attributes: p.attributes, count: value.count, min: value.min ?? 0 };
    });
    expect(runs.map(({ attributes, count }) => ({ attributes, count }))).toEqual(
      expect.arrayContaining([
        { attributes: { queue: "w", group_label: "vip", outcome: "done" }, count: 1 },
        { attributes: { queue: "w", outcome: "done" }, count: 1 },
        { attributes: { queue: "w", outcome: "retried" }, count: 1 },
      ]),
    );
    expect(runs).toHaveLength(3);
    // Seconds, not ms: each run slept 20 ms.
    for (const run of runs) {
      expect(run.min).toBeGreaterThanOrEqual(0.015);
      expect(run.min).toBeLessThan(1);
    }
    expect(points(all, "fairqueue.worker.slots")).toEqual([
      { value: 0, attributes: { queue: "w", state: "busy" } },
      { value: 2, attributes: { queue: "w", state: "free" } },
    ]);
  });

  it("reports busy and free slots, summed over every worker of a queue on the meter", async () => {
    const { meter, collect } = metrics();
    const one = workerMetrics(queue({ name: "w" }), { meter, concurrency: 2 });
    const two = workerMetrics(queue({ name: "w" }), { meter, concurrency: 3 });
    const other = workerMetrics(queue({ name: "other" }), { meter });
    const started = { item: item("g"), waitMs: 0 };
    one.onStart?.(started);
    one.onStart?.(started);
    two.onStart?.(started);
    other.onStart?.(started);

    let all = await collect();
    expect(all.get("fairqueue.worker.slots")?.descriptor.unit).toBe("{slot}");
    expect(points(all, "fairqueue.worker.slots")).toEqual([
      { value: 3, attributes: { queue: "w", state: "busy" } },
      { value: 2, attributes: { queue: "w", state: "free" } },
      { value: 1, attributes: { queue: "other", state: "busy" } },
    ]);

    one.onSettled?.({ ...started, outcome: "done", runMs: 1 });
    all = await collect();
    expect(valueAt(all, "fairqueue.worker.slots", { queue: "w", state: "busy" })).toBe(2);
    expect(valueAt(all, "fairqueue.worker.slots", { queue: "w", state: "free" })).toBe(3);
  });

  it("stops counting a disposed worker's slots, and reports 0 once its queue has none", async () => {
    const { meter, collect } = metrics();
    const one = workerMetrics(queue({ name: "w" }), { meter, concurrency: 2 });
    const two = workerMetrics(queue({ name: "w" }), { meter, concurrency: 3 });
    const bare = workerMetrics(queue({ name: "bare" }), { meter });
    const started = { item: item("g"), waitMs: 0 };
    one.onStart(started);
    bare.onStart(started);
    await collect();

    one.dispose();
    one.onSettled({ ...started, outcome: "done", runMs: 1 });
    let all = await collect();
    expect(valueAt(all, "fairqueue.worker.slots", { queue: "w", state: "busy" })).toBe(0);
    expect(valueAt(all, "fairqueue.worker.slots", { queue: "w", state: "free" })).toBe(3);
    expect(points(all, "fairqueue.item.duration")).toEqual([]);

    two.dispose();
    bare.dispose();
    all = await collect();
    expect(points(all, "fairqueue.worker.slots")).toEqual([
      { value: 0, attributes: { queue: "w", state: "busy" } },
      { value: 0, attributes: { queue: "w", state: "free" } },
      { value: 0, attributes: { queue: "bare", state: "busy" } },
    ]);
  });

  it("counts a skipped run's slot but records no duration for it", async () => {
    const { meter, collect } = metrics();
    const hooks = workerMetrics(queue({ name: "w" }), { meter, concurrency: 1 });
    const started = { item: item("g"), waitMs: 1000 };
    hooks.onStart(started);
    hooks.onSettled({ ...started, outcome: "skipped", runMs: 0 });
    const all = await collect();
    expect(points(all, "fairqueue.item.duration")).toEqual([]);
    expect(points(all, "fairqueue.item.wait")).toEqual([
      { value: expect.objectContaining({ count: 1 }), attributes: { queue: "w" } },
    ]);
    expect(valueAt(all, "fairqueue.worker.slots", { queue: "w", state: "busy" })).toBe(0);
  });
});
