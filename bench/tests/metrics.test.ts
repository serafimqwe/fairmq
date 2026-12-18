import { decodeFromCompressedBase64 } from "hdr-histogram-js";
import { describe, expect, it } from "vitest";
import {
  diff,
  earlyStarts,
  largestCountIn,
  latency,
  orderViolations,
  rateAccuracy,
  snapshotFromInfo,
} from "../lib/metrics.js";
import type { ItemRecord } from "../lib/metrics.js";
import { spread } from "../lib/summary.js";
import { makeItem } from "../lib/workload.js";
import type { Workload } from "../lib/workload.js";

const INFO = [
  "# CPU",
  "used_cpu_sys:1.500000",
  "used_cpu_user:2.250000",
  "# Stats",
  "total_net_input_bytes:1000",
  "total_net_output_bytes:500",
  "# Commandstats",
  "cmdstat_evalsha:calls=10,usec=100,usec_per_call=10.00",
  "cmdstat_zadd:calls=4,usec=4,usec_per_call=1.00",
  "cmdstat_info:calls=2,usec=4,usec_per_call=2.00",
].join("\r\n");

describe("bench metrics", () => {
  it("counts every command but the harness's own INFO, with CPU and bytes", () => {
    const before = snapshotFromInfo(INFO);
    const after = snapshotFromInfo(
      INFO.replace("calls=10", "calls=25")
        .replace("cmdstat_info:calls=2", "cmdstat_info:calls=4")
        .replace("used_cpu_user:2.25", "used_cpu_user:2.5")
        .replace("total_net_input_bytes:1000", "total_net_input_bytes:1800")
        .concat("\r\ncmdstat_bzpopmin:calls=3,usec=1,usec_per_call=0.33"),
    );
    expect(diff(before, after)).toEqual({
      cpuMs: 250,
      netBytes: 800,
      commands: 18,
      calls: { evalsha: 15, bzpopmin: 3 },
    });
  });

  it("measures latency from the due time and keeps the histogram", () => {
    const records: Array<ItemRecord> = Array.from({ length: 1000 }, (_, i) => {
      const due = 1_000_000 + i;
      return ["g", `s${i}`, 0, due, due + (i + 1) / 100, due + 5];
    });
    records.push(["g", "early", 0, 2_000_000, 1_999_999, 2_000_001]);
    const l = latency(records)!;
    expect(l.count).toBe(1001);
    expect(l.p50).toBeCloseTo(5, 1);
    expect(l.p99).toBeCloseTo(9.9, 1);
    expect(l.max).toBeCloseTo(10, 1);
    const decoded = decodeFromCompressedBase64(l.hdr);
    expect(decoded.totalCount).toBe(1001);
    expect(latency([])).toBeNull();
  });

  it("counts starts before the due time apart, and leaves them out of the latency", () => {
    const records: Array<ItemRecord> = [
      ["g", "a", 0, 1000, 1010, 1011],
      ["g", "b", 0, 1000, 999.5, 1001],
      ["g", "c", 0, 1000, 997, 998],
      ["g", "d", 0, 1000, 750, 751],
    ];
    expect(earlyStarts(records)).toEqual({ count: 2, maxMs: 250 });
    const l = latency(records)!;
    expect(l.count).toBe(2);
    expect(l.max).toBeCloseTo(10, 1);
    expect(earlyStarts(records.slice(0, 2))).toEqual({ count: 0, maxMs: 0 });
    expect(latency(records.slice(2))).toBeNull();
  });

  it("finds items of a subgroup that started before the previous one ended", () => {
    const records: Array<ItemRecord> = [
      ["g", "a", 0, 0, 0, 10],
      ["g", "a", 1, 0, 10, 20],
      ["g", "a", 2, 0, 15, 30],
      ["g", "b", 1, 0, 0, 5],
      ["g", "b", 0, 0, 5, 8],
    ];
    expect(orderViolations(records)).toBe(2);
  });

  it("reports the achieved rate per group and the largest 1 s count", () => {
    const records: Array<ItemRecord> = [];
    for (let i = 0; i < 40; i++) {
      records.push(["fast", `f${i}`, 0, 0, i * 50, i * 50 + 1]);
    }
    for (let i = 0; i < 10; i++) {
      records.push(["slow", `s${i}`, 0, 0, i * 200, i * 200 + 1]);
    }
    expect(rateAccuracy(records, 20, { from: 0, to: 2000 })).toEqual({
      target: 20,
      min: 5,
      avg: 12.5,
      max: 20,
      maxIn1s: 20,
    });
    expect(largestCountIn([0, 10, 999, 1000, 1001], 1000)).toBe(4);
    expect(largestCountIn([0, 1000, 2000], 1000)).toBe(1);
  });

  it("flags a spread over 10% of the median", () => {
    expect(spread([100, 104, 96])).toEqual({ median: 100, min: 96, max: 104, flagged: false });
    expect(spread([100, 120, 95])?.flagged).toBe(true);
  });

  it("keeps a subgroup inside one group and numbers its items in order", () => {
    const w = { items: { count: 10, groups: 2, subs: 4 } } as Workload;
    const items = Array.from({ length: 10 }, (_, i) => makeItem(w, i, "x", 1000));
    expect(items.filter((it) => it.sub === "s1").map((it) => [it.group, it.seq])).toEqual([
      ["g1", 0],
      ["g1", 1],
      ["g1", 2],
    ]);
    expect(items[9]).toMatchObject({ id: "x9", dueAt: 1000, delayMs: 0 });
  });
});
