import { setTimeout as sleep } from "node:timers/promises";
import { describe, expect, it } from "vitest";
import { encodePayload } from "../drivers/payload.js";
import type { BenchItem, Producer } from "../drivers/types.js";
import { feedOpenLoop } from "../lib/feed.js";
import { memoryFromInfo, slowestOf } from "../lib/metrics.js";
import { expandVariants, fullWorkload, now, validateWorkload } from "../lib/workload.js";
import type { Workload } from "../lib/workload.js";

const base: Workload = {
  key: "w",
  title: "w",
  requires: [],
  queue: { ordered: false, leaseMs: 30_000 },
  workers: { processes: 1, concurrency: 1, workMs: 0 },
  items: { count: 10, groups: 1 },
  feed: { mode: "backlog" },
};

function item(k: number, scheduledAt: number): BenchItem {
  return { id: `i${k}`, group: "g", sub: `s${k}`, seq: 0, dueAt: scheduledAt, delayMs: 0 };
}

describe("bench workloads", () => {
  it("keeps the open loop's schedule when every add is slow", async () => {
    const calls: Array<{ at: number; items: ReadonlyArray<BenchItem> }> = [];
    const slow: Producer = {
      async produce(items) {
        calls.push({ at: now(), items });
        await sleep(300);
      },
      close: async () => undefined,
    };
    const startAt = now();
    const result = await feedOpenLoop(slow, { ratePerSecond: 200, durationMs: 500, item, startAt });
    const elapsed = now() - startAt;

    expect(result.produced).toBe(100);
    const items = calls.flatMap((c) => c.items);
    expect(items.map((i) => i.id)).toEqual(Array.from({ length: 100 }, (_, k) => `i${k}`));
    for (const [k, it] of items.entries()) {
      expect(it.dueAt).toBeCloseTo(startAt + k * 5, 2);
    }
    // A closed loop would take 300 ms per call; this one sends on time and waits once at the end.
    expect(calls.length).toBeGreaterThan(10);
    for (const c of calls) {
      expect(c.at - c.items[0].dueAt).toBeLessThan(50);
    }
    expect(result.maxLagMs).toBeLessThan(50);
    expect(elapsed).toBeLessThan(500 + 300 + 150);
  });

  it("surfaces an add that fails, after the schedule", async () => {
    let n = 0;
    const failing: Producer = {
      async produce() {
        n++;
        if (n === 1) {
          throw new Error("add failed");
        }
      },
      close: async () => undefined,
    };
    await expect(
      feedOpenLoop(failing, { ratePerSecond: 100, durationMs: 100, item }),
    ).rejects.toThrow("add failed");
  });

  it("pads the payload to the workload's size and keeps what the worker reads", () => {
    const padded = encodePayload({ ...item(3, 1_734_000_000_123.456), payloadBytes: 100 });
    expect(padded).toHaveLength(100);
    expect(JSON.parse(padded)).toMatchObject({ q: 0, d: 1_734_000_000_123.456 });
    expect(encodePayload(item(3, 1))).toBe('{"q":0,"d":1}');
  });

  it("expands a file's variants, each with its own key, feed and features", () => {
    const variants = expandVariants({
      ...base,
      key: "produce",
      variants: [
        { key: "single", title: "one by one", feed: { mode: "backlog" } },
        {
          key: "batch-100",
          title: "batched",
          requires: ["batchAdd"],
          feed: { mode: "backlog", batch: 100 },
        },
      ],
    });
    expect(variants.map((w) => [w.key, w.family, w.requires, w.feed])).toEqual([
      ["produce-single", "produce", [], { mode: "backlog" }],
      ["produce-batch-100", "produce", ["batchAdd"], { mode: "backlog", batch: 100 }],
    ]);
    expect(expandVariants(base)).toEqual([base]);
  });

  it("rejects feeds the harness can't run", () => {
    const bad: Array<[Partial<Workload>, string]> = [
      [{ feed: { mode: "backlog", batch: 100 } }, "requires batchAdd"],
      [{ workers: { processes: 0, concurrency: 1, workMs: 0 }, durationMs: 10 }, "no durationMs"],
      [{ feed: { mode: "open", ratePerSecond: 10 } }, "needs durationMs"],
      [{ feed: { mode: "open" }, durationMs: 10 }, "either ratePerSecond or share"],
      [{ feed: { mode: "open", share: 0.5 }, durationMs: 10 }, "the workload it is a share of"],
      [{ feed: { mode: "noisy", tenants: 0, perSecond: 1 }, durationMs: 10 }, "tenants ≥ 1"],
    ];
    for (const [change, message] of bad) {
      expect(() => validateWorkload({ ...base, ...change })).toThrow(message);
    }
    expect(() =>
      validateWorkload({ ...base, feed: { mode: "open", share: 0.5, of: "x" }, durationMs: 10 }),
    ).not.toThrow();
  });

  it("uses the methodology's count only with --full", () => {
    const memory = { ...base, items: { count: 100, fullCount: 1000, groups: 1 } };
    expect(fullWorkload(memory).items.count).toBe(1000);
    expect(fullWorkload(base)).toBe(base);
  });

  it("reads used_memory and the longest command", () => {
    const info = "# Memory\r\nused_memory:1048576\r\nused_memory_peak:2097152\r\n";
    expect(memoryFromInfo(info)).toEqual({ used: 1_048_576, peak: 2_097_152 });
    expect(slowestOf([150, 4200, 300])).toEqual({ maxMs: 4.2, count: 3, thresholdMs: 0.1 });
    expect(slowestOf([]).maxMs).toBeNull();
  });
});
