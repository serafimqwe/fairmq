import { mkdtempSync, readFileSync, utimesSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import {
  CALIBRATION_ARGS,
  CALIBRATION_RUNS,
  calibrate,
  calibrationMarkdown,
  calibrationWarnings,
  deviationFrom,
  machineName,
  offBaselineMessage,
  parseBenchmark,
  readBaselines,
  summarizeRuns,
  writeBaseline,
} from "../lib/calibration.js";
import type { BaselineEntry, Baselines, Calibration } from "../lib/calibration.js";

// What `valkey-benchmark -q` prints: `rps=` progress ended by `\r`, then one result line per test.
function benchmarkRun(set: number, get: number): string {
  return [
    "\rSET: rps=0.0 (overall: 799999.9) avg_msec=1.320 (overall: 1.320)\r" + " ".repeat(40),
    `\rSET: ${set.toFixed(2)} requests per second, p50=0.295 msec`,
    "    \rGET: rps=560000.0 (overall: 2745098.0) avg_msec=0.231 (overall: 0.231)\r",
    `\rGET: ${get.toFixed(2)} requests per second, p50=0.239 msec`,
    "",
  ].join("\n");
}

const BASELINE: BaselineEntry = {
  set: 2_000_000,
  get: 2_500_000,
  recordedAt: "2026-12-01T00:00:00.000Z",
  version: "8.1.1",
};

const VALKEY = { name: "valkey8", benchmark: "valkey-benchmark" };

function tempDir(): string {
  return mkdtempSync(path.join(os.tmpdir(), "fq-calibration-"));
}

function measured(set: number, get: number): Extract<Calibration, { machine: string }> {
  return {
    status: "calibrated",
    machine: "m",
    server: "valkey8",
    set,
    get,
    source: "test",
    command: "valkey-benchmark",
    runs: [{ set, get }],
    baseline: null,
    deviation: null,
  };
}

describe("bench calibration", () => {
  it("parses each run's ops/s and skips the progress lines", () => {
    const parsed = parseBenchmark(
      benchmarkRun(2_173_913, 2_673_796.75) + benchmarkRun(2_314_814.75, 2_732_240.5),
    );
    expect(parsed.get("set")).toEqual([2_173_913, 2_314_814.75]);
    expect(parsed.get("get")).toEqual([2_673_796.75, 2_732_240.5]);
    expect(parsed.size).toBe(2);
  });

  it("keeps each command's median over the runs", () => {
    const output = [benchmarkRun(100, 400), benchmarkRun(300, 200), benchmarkRun(200, 300)].join(
      "",
    );
    const { median, runs } = summarizeRuns(parseBenchmark(output));
    expect(median).toEqual({ set: 200, get: 300 });
    expect(runs).toHaveLength(3);
  });

  it("fails on output without a result for every command", () => {
    expect(() =>
      summarizeRuns(parseBenchmark("Could not connect to Valkey at 127.0.0.1:6379")),
    ).toThrow("no result for set, get");
    expect(() =>
      summarizeRuns(parseBenchmark(benchmarkRun(1, 1).split("\n").slice(0, 2).join("\n"))),
    ).toThrow("no result for get");
  });

  it("flags a command more than 10% off the baseline, slower or faster", () => {
    expect(deviationFrom({ set: 1_810_000, get: 2_740_000 }, BASELINE)).toEqual({
      deviation: { set: -0.095, get: 0.096 },
      off: [],
    });
    expect(deviationFrom({ set: 1_790_000, get: 2_500_000 }, BASELINE).off).toEqual(["set"]);
    expect(deviationFrom({ set: 2_000_000, get: 2_760_000 }, BASELINE).off).toEqual(["get"]);
    expect(deviationFrom({ set: 1_000_000, get: 1_250_000 }, BASELINE)).toEqual({
      deviation: { set: -0.5, get: -0.5 },
      off: ["set", "get"],
    });
  });

  it("calibrates from a fresh file against the machine's baseline", () => {
    const file = path.join(tempDir(), "valkey-benchmark.txt");
    writeFileSync(file, benchmarkRun(1_000_000, 1_300_000).repeat(CALIBRATION_RUNS));
    const baselines = { ref: { valkey8: BASELINE } };
    const slow = calibrate({ source: { file }, machine: "ref", server: VALKEY, baselines });
    expect(slow).toMatchObject({ status: "uncalibrated", set: 1_000_000, get: 1_300_000 });
    expect(slow.deviation).toEqual({ set: -0.5, get: -0.48 });
    expect(offBaselineMessage(slow)).toContain(
      'machine "ref" on valkey8 is more than 10% off its baseline: SET 1000000 ops/s vs 2000000 (-50.0%), GET 1300000 ops/s vs 2500000 (-48.0%)',
    );

    writeFileSync(file, benchmarkRun(2_050_000, 2_450_000));
    expect(calibrate({ source: { file }, machine: "ref", server: VALKEY, baselines }).status).toBe(
      "calibrated",
    );
    const noBaseline = { status: "no-baseline", baseline: null, deviation: null };
    expect(
      calibrate({ source: { file }, machine: "other", server: VALKEY, baselines }),
    ).toMatchObject(noBaseline);
    // A Redis session on the same machine never reads Valkey's baseline.
    const redis = { name: "redis7", benchmark: "redis-benchmark" };
    expect(calibrate({ source: { file }, machine: "ref", server: redis, baselines })).toMatchObject(
      {
        ...noBaseline,
        server: "redis7",
        command: expect.stringMatching(/^redis-benchmark -h/),
      },
    );
  });

  it("refuses a file from an earlier session", () => {
    const file = path.join(tempDir(), "valkey-benchmark.txt");
    writeFileSync(file, benchmarkRun(1, 1));
    const hourAgo = new Date(Date.now() - 3_600_000);
    utimesSync(file, hourAgo, hourAgo);
    expect(() =>
      calibrate({ source: { file }, machine: "m", server: VALKEY, baselines: {} }),
    ).toThrow("60 min old");
  });

  it("writes one baseline per machine and server, keeping the others", () => {
    const file = path.join(tempDir(), "calibration-baseline.json");
    expect(readBaselines(file)).toEqual({});
    writeBaseline("vm", "valkey8", BASELINE, file);
    writeBaseline("laptop", "valkey8", { ...BASELINE, set: 1 }, file);
    writeBaseline("vm", "redis7", { ...BASELINE, set: 3 }, file);
    writeBaseline("vm", "valkey8", { ...BASELINE, get: 2 }, file);
    const written = JSON.parse(readFileSync(file, "utf8")) as Baselines;
    expect(Object.keys(written)).toEqual(["laptop", "vm"]);
    expect(Object.keys(written.vm)).toEqual(["redis7", "valkey8"]);
    expect(readBaselines(file).vm.valkey8.get).toBe(2);
    expect(readBaselines(file).vm.redis7.set).toBe(3);
    expect(readBaselines(file).laptop.valkey8.set).toBe(1);
  });

  it("reads a baseline from before servers were selectable as Valkey 8's, and migrates it", () => {
    const file = path.join(tempDir(), "calibration-baseline.json");
    const legacy = { set: 10, get: 20, recordedAt: "2026-12-01T00:00:00.000Z", valkey: "8.1.13" };
    writeFileSync(file, JSON.stringify({ "homelab-vm": legacy, laptop: legacy }));
    const { valkey, ...ops } = legacy;
    const migrated = { valkey8: { ...ops, version: valkey } };
    expect(readBaselines(file)).toEqual({ "homelab-vm": migrated, laptop: migrated });
    writeBaseline("laptop", "redis8", BASELINE, file);
    expect(JSON.parse(readFileSync(file, "utf8"))).toEqual({
      "homelab-vm": migrated,
      laptop: { ...migrated, redis8: BASELINE },
    });
  });

  it("names the machine by BENCH_MACHINE, else the hostname", () => {
    expect(machineName({ BENCH_MACHINE: "homelab-vm" })).toBe("homelab-vm");
    expect(machineName({})).toBe(os.hostname());
  });

  it("warns, in compare, when two sessions' machines measured more than 10% apart", () => {
    expect(
      calibrationWarnings(measured(2_000_000, 2_500_000), measured(2_100_000, 2_400_000)),
    ).toEqual([]);
    expect(
      calibrationWarnings(measured(1_500_000, 2_500_000), measured(2_000_000, 2_500_000)),
    ).toEqual([
      "the machines measured more than 10% apart (SET -25.0%): a change below may be the machine, not the code",
    ]);
    expect(
      calibrationWarnings(
        { ...measured(2_000_000, 2_500_000), status: "uncalibrated" },
        { status: "skipped" },
      ),
    ).toEqual([
      "the current session ran uncalibrated (--force)",
      "the baseline session has no calibration",
    ]);
    expect(calibrationWarnings(null, undefined)).toEqual([
      "the current session has no calibration",
    ]);
  });

  it("shows the calibration and its status in the summary", () => {
    const off = {
      ...measured(1_000_000, 2_500_000),
      status: "uncalibrated" as const,
      baseline: BASELINE,
      deviation: { set: -0.5, get: 0 },
    };
    const md = calibrationMarkdown(off);
    expect(md).toContain("**uncalibrated**");
    expect(md).toContain("| SET | 1000000 | 1000000 | 2000000 | -50.0% |");
    expect(md).toContain("| GET | 2500000 | 2500000 | 2500000 | +0.0% |");
    expect(calibrationMarkdown(measured(1, 1))).toContain("| SET | 1 | 1 | — | — |");
    expect(calibrationMarkdown({ status: "skipped" })).toContain("Skipped");
  });

  it("runs the same benchmark command in compose.yml as in run.ts", () => {
    const compose = readFileSync(new URL("../compose.yml", import.meta.url), "utf8");
    const command = compose.match(
      /for run in ([\d ]+); do\s+\$\{BENCH_SERVER_BENCHMARK:-valkey-benchmark\} ([^|]+?) \|\|/,
    );
    expect(command?.[2].split(/\s+/)).toEqual(CALIBRATION_ARGS);
    expect(command?.[1].trim().split(" ")).toHaveLength(CALIBRATION_RUNS);
  });
});
