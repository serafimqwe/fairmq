import type { Redis } from "ioredis";
import { describe, expect, it } from "vitest";
import type { Driver } from "../drivers/types.js";
import { interleave, runSession } from "../lib/session.js";
import type { RunResult } from "../lib/session.js";
import { loadWorkloads } from "../lib/workload.js";

function fakeDriver(name: string, supports: Driver["supports"]): Driver {
  const unreachable = () => {
    throw new Error(`${name} must not run an unsupported workload`);
  };
  return {
    name,
    version: "0.0.0-fake",
    supports,
    docs: { ordered: `https://example.test/${name}/ordering` },
    producer: unreachable,
    work: unreachable,
  };
}

/** Any Valkey call fails the test: an unsupported run must never touch the server. */
const noValkey = new Proxy({} as Redis, {
  get: () => {
    throw new Error("an unsupported run touched Valkey");
  },
});

describe("bench session", () => {
  const workloads = loadWorkloads().filter((w) => w.requires.length > 0);

  it("records a workload a driver lacks a feature for as supported: false", async () => {
    const written: Array<RunResult> = [];
    const results = await runSession({
      drivers: [fakeDriver("plain", new Set()), fakeDriver("grouped", new Set(["groups"]))],
      workloads: workloads.filter((w) => w.key === "drain-ordered"),
      rounds: 2,
      ctx: { url: "redis://unused", admin: noValkey, scale: 1 },
      onResult: (r) => written.push(r),
    });

    expect(written).toEqual(results);
    expect(results.map((r) => [r.driver, r.round, r.position])).toEqual([
      ["plain", 1, 1],
      ["grouped", 1, 2],
      ["grouped", 2, 1],
      ["plain", 2, 2],
    ]);
    for (const r of results) {
      expect(r).toMatchObject({
        workload: "drain-ordered",
        supported: false,
        missing: ["ordered"],
        docs: { ordered: `https://example.test/${r.driver}/ordering` },
      });
    }
  });

  it("asks for nothing a workload doesn't name", () => {
    const keys = loadWorkloads().map((w) => w.key);
    expect(keys).toEqual([
      "delayed",
      "drain-ordered",
      "drain-unordered",
      "group-rate",
      "idle",
      "memory",
      "noisy-neighbor",
      "produce-single",
      "produce-batch-100",
      "produce-batch-1000",
      "steady-latency-50",
      "steady-latency-80",
    ]);
    expect(workloads.find((w) => w.key === "group-rate")?.requires).toEqual([
      "groups",
      "groupRate",
    ]);
  });

  it("reports the batched produce as not supported without batchAdd, with the docs", async () => {
    const results = await runSession({
      drivers: [fakeDriver("single-adds", new Set(["groups", "ordered"]))],
      workloads: loadWorkloads().filter((w) => w.family === "produce" && w.requires.length > 0),
      rounds: 1,
      ctx: { url: "redis://unused", admin: noValkey, scale: 1 },
      onResult: () => undefined,
    });
    expect(results.map((r) => [r.workload, r.supported])).toEqual([
      ["produce-batch-100", false],
      ["produce-batch-1000", false],
    ]);
    expect(results[0]).toMatchObject({ missing: ["batchAdd"] });
  });

  it("rotates the drivers between rounds", () => {
    expect(interleave(["A", "B", "C"], 4)).toEqual([
      ["A", "B", "C"],
      ["B", "C", "A"],
      ["C", "A", "B"],
      ["A", "B", "C"],
    ]);
  });
});
