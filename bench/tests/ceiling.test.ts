import { describe, expect, it } from "vitest";
import {
  ceilingMarkdown,
  parseSweep,
  stopReason,
  sweepWorkers,
  withProcesses,
} from "../lib/ceiling.js";
import type { CeilingStep, SweepRun } from "../lib/ceiling.js";
import { loadWorkloads } from "../lib/workload.js";
import type { Workload } from "../lib/workload.js";

const drain = loadWorkloads().find((w) => w.key === "drain-unordered") as Workload;

function run(throughput: number, complete = true): SweepRun {
  return {
    supported: true,
    complete,
    items: 1000,
    throughput,
    valkey: { cpuMsPerSecond: Math.min(1000, throughput / 50) },
    client: { cpuMsPer1k: 20 },
  };
}

function step(processes: number, median: number): CeilingStep {
  return {
    processes,
    throughput: { median, min: median, max: median, flagged: false },
    valkeyCpuPercent: null,
    clientCpuMsPer1k: null,
    incomplete: 0,
  };
}

/** A fake runner whose throughput per process count comes from `curve`, 3 rounds each. */
function fakeRunner(curve: Record<number, number>, seen: Array<Workload>) {
  return async (w: Workload) => {
    seen.push(w);
    const p = w.workers.processes;
    return [run(curve[p] * 0.98), run(curve[p]), run(curve[p] * 1.01)];
  };
}

describe("bench ceiling sweep", () => {
  it("parses increasing process counts and rejects anything else", () => {
    expect(parseSweep("1, 2,4,8")).toEqual([1, 2, 4, 8]);
    for (const bad of ["4", "1,1", "2,1", "0,1", "1,x", "1,2.5"]) {
      expect(() => parseSweep(bad)).toThrow("--sweep-workers");
    }
  });

  it("runs the same workload with only the process count changed", () => {
    const w = withProcesses(drain, 8);
    expect(w.key).toBe("drain-unordered-p8");
    expect(w.workers).toEqual({ ...drain.workers, processes: 8 });
    expect(w.items).toEqual(drain.items);
    expect(w.queue).toEqual(drain.queue);
  });

  it("stops at the first step that adds under 5% to the best median", async () => {
    const seen: Array<Workload> = [];
    const ceiling = await sweepWorkers({
      workload: drain,
      driver: "fairqueue",
      processes: [1, 2, 4, 6, 8, 12],
      runStep: fakeRunner({ 1: 20_000, 2: 38_000, 4: 60_000, 6: 62_000, 8: 70_000 }, seen),
    });

    expect(seen.map((w) => w.workers.processes)).toEqual([1, 2, 4, 6]);
    expect(ceiling.stoppedBy).toBe("gain");
    expect(ceiling.best?.processes).toBe(6);
    expect(ceiling.best?.throughput?.median).toBe(62_000);
    expect(ceiling.best?.valkeyCpuPercent?.median).toBe(100);
    expect(ceilingMarkdown(ceiling)).toContain("| 6 **ceiling** | 62000 (60760–62620) | 3% |");
  });

  it("compares with the best step so far, not only the previous one", () => {
    expect(stopReason([step(1, 100)])).toBeNull();
    expect(stopReason([step(1, 100), step(2, 106)])).toBeNull();
    // A dip then a small recovery is no growth: 103 is under 5% above the best (100).
    expect(stopReason([step(1, 100), step(2, 90), step(4, 103)])).toBe("gain");
  });

  it("stops on a step that didn't finish, and says when the steps ran out first", async () => {
    const unfinished = await sweepWorkers({
      workload: drain,
      driver: "fairqueue",
      processes: [1, 2, 4],
      runStep: async (w) => (w.workers.processes === 2 ? [run(30_000, false)] : [run(20_000)]),
    });
    expect(unfinished.stoppedBy).toBe("incomplete");
    expect(unfinished.steps.map((s) => s.processes)).toEqual([1, 2]);
    expect(unfinished.best?.processes).toBe(1);

    const short = await sweepWorkers({
      workload: drain,
      driver: "fairqueue",
      processes: [1, 2],
      runStep: fakeRunner({ 1: 20_000, 2: 40_000 }, []),
    });
    expect(short.stoppedBy).toBe("steps");
    expect(ceilingMarkdown(short)).toContain("not a ceiling yet");
  });
});
