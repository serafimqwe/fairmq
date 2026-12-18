/**
 * Calibration: the server's own benchmark tool (`valkey-benchmark`, `redis-benchmark`) measures its
 * raw speed on this machine before a session, and the result is checked against
 * `calibration-baseline.json` for this machine and server, so a slower machine stops the session
 * instead of passing for a code regression.
 */
import { execFileSync } from "node:child_process";
import { readFileSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import { median, round } from "./metrics.js";
import { DEFAULT_SERVER } from "./servers.js";

/** The same flags every session: 1M requests, pipeline 16, 50 clients, 3-byte values, 100k keys. */
export const CALIBRATION_ARGS: ReadonlyArray<string> = [
  "-h",
  "127.0.0.1",
  "-p",
  "6379",
  "-t",
  "set,get",
  "-n",
  "1000000",
  "-P",
  "16",
  "-c",
  "50",
  "-d",
  "3",
  "-r",
  "100000",
  "--seed",
  "1",
  "-q",
];

/** Runs per calibration; each command's median is kept, since one run moves by about 5%. */
export const CALIBRATION_RUNS = 3;

export const CALIBRATION_COMMANDS = ["set", "get"] as const;
export type CalibrationCommand = (typeof CALIBRATION_COMMANDS)[number];
export type OpsPerSecond = Record<CalibrationCommand, number>;

/** Either number more than this far from the baseline, in either direction, stops the session. */
export const CALIBRATION_TOLERANCE = 0.1;

/** A file written longer ago than this is from an earlier session, not this one. */
const MAX_FILE_AGE_MS = 15 * 60_000;

export const BASELINE_FILE = new URL("../calibration-baseline.json", import.meta.url).pathname;

export interface BaselineEntry extends OpsPerSecond {
  recordedAt: string;
  /** The server's version when the baseline was recorded. */
  version: string | null;
}

/** Machine, then server (`servers/<name>.env`): a Redis baseline is never checked against Valkey's. */
export type Baselines = Record<string, Record<string, BaselineEntry>>;

/** Which server and tool to calibrate with: a `ServerSpec`'s name and benchmark binary. */
export interface CalibrationServer {
  name: string;
  benchmark: string;
}

export type Calibration =
  | { status: "skipped" }
  | (OpsPerSecond & {
      /** `calibrated`: within tolerance; `uncalibrated`: off, but `--force`d; `no-baseline`: none for this machine and server. */
      status: "calibrated" | "uncalibrated" | "no-baseline";
      machine: string;
      /** The `servers/<name>.env` the session ran on. */
      server: string;
      /** `docker exec <container>` or `file <path>`. */
      source: string;
      command: string;
      runs: Array<OpsPerSecond>;
      baseline: BaselineEntry | null;
      /** (current − baseline) / baseline per command. */
      deviation: OpsPerSecond | null;
    });

/** The baseline's key: `BENCH_MACHINE`, else the hostname (a container's is random, so set it there). */
export function machineName(env: NodeJS.ProcessEnv = process.env): string {
  return env.BENCH_MACHINE || os.hostname();
}

/**
 * Every `<TEST>: <n> requests per second` in `valkey-benchmark -q` output, one entry per run, by
 * lowercase test name. The `rps=` progress lines (ended by `\r`) are skipped.
 */
export function parseBenchmark(output: string): Map<string, Array<number>> {
  const out = new Map<string, Array<number>>();
  for (const line of output.split(/[\r\n]+/)) {
    const m = /^\s*([A-Za-z][\w ]*?): ([\d.]+) requests per second/.exec(line);
    if (m) {
      const name = m[1].toLowerCase();
      out.set(name, [...(out.get(name) ?? []), Number(m[2])]);
    }
  }
  return out;
}

/** One `OpsPerSecond` per run, and their median per command; throws when a command is missing. */
export function summarizeRuns(parsed: Map<string, Array<number>>): {
  median: OpsPerSecond;
  runs: Array<OpsPerSecond>;
} {
  const counts = CALIBRATION_COMMANDS.map((c) => parsed.get(c)?.length ?? 0);
  const runCount = Math.min(...counts);
  if (runCount === 0) {
    const missing = CALIBRATION_COMMANDS.filter((c) => !parsed.get(c)?.length);
    throw new Error(`the benchmark printed no result for ${missing.join(", ")}`);
  }
  const runs = Array.from({ length: runCount }, (_, i) => opsFrom((c) => parsed.get(c)![i]));
  return { median: opsFrom((c) => median(runs.map((r) => r[c]))!), runs };
}

function opsFrom(read: (c: CalibrationCommand) => number, places = 2): OpsPerSecond {
  return Object.fromEntries(
    CALIBRATION_COMMANDS.map((c) => [c, round(read(c), places)]),
  ) as OpsPerSecond;
}

/** Each command's relative deviation from the baseline, and the commands beyond `tolerance`. */
export function deviationFrom(
  current: OpsPerSecond,
  baseline: OpsPerSecond,
  tolerance = CALIBRATION_TOLERANCE,
): { deviation: OpsPerSecond; off: Array<CalibrationCommand> } {
  const exact = (c: CalibrationCommand) => (current[c] - baseline[c]) / baseline[c];
  const off = CALIBRATION_COMMANDS.filter((c) => Math.abs(exact(c)) > tolerance);
  return { deviation: opsFrom(exact, 4), off };
}

interface LegacyEntry extends OpsPerSecond {
  recordedAt: string;
  valkey: string | null;
}

/** Reads the file; a machine's entry from before servers were selectable is read as Valkey 8's. */
export function readBaselines(file = BASELINE_FILE): Baselines {
  let raw: Record<string, LegacyEntry | Record<string, BaselineEntry>>;
  try {
    raw = JSON.parse(readFileSync(file, "utf8")) as typeof raw;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      return {};
    }
    throw error;
  }
  return Object.fromEntries(
    Object.entries(raw).map(([machine, value]) => {
      if (typeof value.set !== "number") {
        return [machine, value as Record<string, BaselineEntry>];
      }
      const { valkey, ...ops } = value as LegacyEntry;
      return [machine, { [DEFAULT_SERVER]: { ...ops, version: valkey } }];
    }),
  );
}

/** Writes one machine and server's baseline, keeping the others (and migrating legacy entries). */
export function writeBaseline(
  machine: string,
  server: string,
  entry: BaselineEntry,
  file = BASELINE_FILE,
): void {
  const all = readBaselines(file);
  all[machine] = sortKeys({ ...all[machine], [server]: entry });
  writeFileSync(file, `${JSON.stringify(sortKeys(all), null, 2)}\n`);
}

function sortKeys<T>(o: Record<string, T>): Record<string, T> {
  return Object.fromEntries(Object.entries(o).sort(([a], [b]) => a.localeCompare(b)));
}

function docker(args: Array<string>): string {
  return execFileSync("docker", args, {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
    timeout: 120_000,
  });
}

/** The running container that publishes the URL's port on this host, if exactly one does. */
export function findContainer(url: string): string | null {
  const { hostname, port } = new URL(url);
  if (!["127.0.0.1", "localhost", "[::1]"].includes(hostname)) {
    return null;
  }
  try {
    const names = docker(["ps", "--filter", `publish=${port || "6379"}`, "--format", "{{.Names}}"])
      .split("\n")
      .filter((n) => n !== "");
    return names.length === 1 ? names[0] : null;
  } catch {
    return null;
  }
}

/** Where the benchmark output comes from: inside the server's container, or a file the compose `calibrate` service wrote. */
export type CalibrationSource = { container: string } | { file: string };

function benchmarkOutput(source: CalibrationSource, benchmark: string, now: number): string {
  if ("file" in source) {
    const age = now - statSync(source.file).mtimeMs;
    if (age > MAX_FILE_AGE_MS) {
      throw new Error(
        `${source.file} is ${Math.round(age / 60_000)} min old; rerun the compose calibrate service`,
      );
    }
    return readFileSync(source.file, "utf8");
  }
  // `docker exec` runs inside the container's cgroup, so on the server's own cpuset.
  return Array.from({ length: CALIBRATION_RUNS }, () =>
    docker(["exec", source.container, benchmark, ...CALIBRATION_ARGS]),
  ).join("\n");
}

export function calibrate(opts: {
  source: CalibrationSource;
  machine: string;
  server: CalibrationServer;
  baselines: Baselines;
  now?: number;
}): Extract<Calibration, { machine: string }> {
  const { benchmark } = opts.server;
  const parsed = parseBenchmark(benchmarkOutput(opts.source, benchmark, opts.now ?? Date.now()));
  const { median: ops, runs } = summarizeRuns(parsed);
  const baseline = opts.baselines[opts.machine]?.[opts.server.name] ?? null;
  const check = baseline ? deviationFrom(ops, baseline) : null;
  return {
    status: check === null ? "no-baseline" : check.off.length > 0 ? "uncalibrated" : "calibrated",
    machine: opts.machine,
    server: opts.server.name,
    ...ops,
    source:
      "file" in opts.source ? `file ${opts.source.file}` : `docker exec ${opts.source.container}`,
    command: `${benchmark} ${CALIBRATION_ARGS.join(" ")}`,
    runs,
    baseline,
    deviation: check?.deviation ?? null,
  };
}

function percent(x: number): string {
  return `${x >= 0 ? "+" : ""}${(x * 100).toFixed(1)}%`;
}

/** The message that stops a session whose machine is off its baseline. */
export function offBaselineMessage(c: Extract<Calibration, { machine: string }>): string {
  const parts = CALIBRATION_COMMANDS.map(
    (cmd) =>
      `${cmd.toUpperCase()} ${Math.round(c[cmd])} ops/s vs ${Math.round(c.baseline?.[cmd] ?? 0)} (${percent(c.deviation?.[cmd] ?? 0)})`,
  );
  return [
    `Calibration: machine "${c.machine}" on ${c.server} is more than ${CALIBRATION_TOLERANCE * 100}% off its baseline: ${parts.join(", ")}.`,
    "Find what changed (CPU governor, a noisy neighbour, the server's cpuset) and rerun;",
    "--force runs anyway and marks the session uncalibrated; --update-baseline records these numbers.",
  ].join("\n");
}

/** The calibration section of `summary.md`, shown next to the environment. */
export function calibrationMarkdown(c: Calibration | null): string {
  if (c === null || c.status === "skipped") {
    return "\n## Calibration\n\nSkipped (`--skip-calibration`): numbers from this session can't be checked against the machine's baseline.\n";
  }
  const head = {
    calibrated: `within ${CALIBRATION_TOLERANCE * 100}% of the baseline`,
    uncalibrated: `**uncalibrated**: more than ${CALIBRATION_TOLERANCE * 100}% off the baseline, run with \`--force\``,
    "no-baseline": "no baseline for this machine and server yet (`--update-baseline` records one)",
  }[c.status];
  const rows = CALIBRATION_COMMANDS.map((cmd) => {
    const base = c.baseline ? String(Math.round(c.baseline[cmd])) : "—";
    const dev = c.deviation ? percent(c.deviation[cmd]) : "—";
    const runs = c.runs.map((r) => Math.round(r[cmd])).join(", ");
    return `| ${cmd.toUpperCase()} | ${Math.round(c[cmd])} | ${runs} | ${base} | ${dev} |`;
  });
  return [
    "\n## Calibration\n",
    `Machine \`${c.machine}\`, server \`${c.server}\`: ${head}.\n`,
    "| Command | ops/s (median) | runs | baseline | change |",
    "|---|---:|---|---:|---:|",
    ...rows,
    `\n\`${c.command}\` × ${c.runs.length}, via ${c.source}.\n`,
  ].join("\n");
}

/**
 * Warnings for `compare.ts`: two sessions whose machines measured more than `tolerance` apart, or a
 * session that ran uncalibrated or without calibration, so a slower machine isn't read as a regression.
 */
export function calibrationWarnings(
  current: Calibration | null | undefined,
  baseline: Calibration | null | undefined,
  tolerance = CALIBRATION_TOLERANCE,
): Array<string> {
  const warnings: Array<string> = [];
  const measured = (c: Calibration | null | undefined, which: string) => {
    if (!c || c.status === "skipped") {
      warnings.push(`the ${which} session has no calibration`);
      return null;
    }
    if (c.status === "uncalibrated") {
      warnings.push(`the ${which} session ran uncalibrated (--force)`);
    }
    return c;
  };
  const now = measured(current, "current");
  const before = baseline === undefined ? null : measured(baseline, "baseline");
  if (now && before) {
    const { deviation, off } = deviationFrom(now, before, tolerance);
    if (off.length > 0) {
      const parts = off.map((c) => `${c.toUpperCase()} ${percent(deviation[c])}`);
      warnings.push(
        `the machines measured more than ${tolerance * 100}% apart (${parts.join(", ")}): a change below may be the machine, not the code`,
      );
    }
  }
  return warnings;
}
