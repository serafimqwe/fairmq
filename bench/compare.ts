/**
 * Compares one driver's medians against a baseline session; exits 1 on a regression or any
 * correctness failure, and warns when the two sessions' calibrations differ. Sessions on different
 * servers are refused. Arguments are session directories (or run files).
 *   pnpm --filter fairmq-bench compare --current results/ci [--baseline baseline] [--driver fairmq]
 *     [--allow-cross-server]
 */
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { parseArgs } from "node:util";
import { calibrationWarnings } from "./lib/calibration.js";
import type { Calibration } from "./lib/calibration.js";
import type { SessionEnv } from "./lib/env.js";
import { median } from "./lib/metrics.js";
import { serverOfEnv } from "./lib/servers.js";
import { RESULT_SCHEMA } from "./lib/session.js";
import type { RunResult, SupportedResult } from "./lib/session.js";
import { HEADLINE } from "./lib/summary.js";

/** How much worse than the baseline's median a metric may get before CI fails. */
const TOLERANCE: Record<string, number> = {
  "items/s": 0.15,
  "Valkey CPU ms / 1k items": 0.15,
  "Valkey commands / item": 0.1,
  "scripts / item": 0.1,
  "latency p99 (ms)": 1,
  "small tenants p99 (ms)": 1,
  "adds/s": 0.15,
  "Valkey CPU ms / 1k adds": 0.15,
  "memory bytes / item": 0.05,
};

/** Latency gates only where it is the workload's point; a drain's latency is its backlog's age. */
const LATENCY_WORKLOADS = new Set(["delayed"]);

const { values } = parseArgs({
  options: {
    current: { type: "string", multiple: true, default: [] },
    baseline: { type: "string", multiple: true, default: [] },
    driver: { type: "string", default: "fairmq" },
    "allow-cross-server": { type: "boolean", default: false },
  },
});

// pnpm runs the script from bench/; relative paths mean the caller's directory.
const callerDir = process.env.INIT_CWD ?? process.cwd();

function runFiles(relative: string): Array<string> {
  const target = path.resolve(callerDir, relative);
  if (!statSync(target, { throwIfNoEntry: false })?.isDirectory()) {
    return target.endsWith(".json") ? [target] : [];
  }
  return readdirSync(target, { recursive: true, encoding: "utf8" })
    .filter((f) => f.endsWith(".json"))
    .map((f) => path.join(target, f));
}

/** Runs recorded before the rename still count as the renamed driver's. */
const FORMER_NAMES: Record<string, string> = { fairmq: "fairqueue" };

/** Supported runs of `driver` by workload; files from another layout (env.json, old runs) are skipped. */
function load(targets: Array<string>, driver: string): Map<string, Array<SupportedResult>> {
  const byWorkload = new Map<string, Array<SupportedResult>>();
  for (const file of targets.flatMap(runFiles)) {
    const r = JSON.parse(readFileSync(file, "utf8")) as RunResult;
    if (
      r.schema !== RESULT_SCHEMA ||
      (r.driver !== driver && r.driver !== FORMER_NAMES[driver]) ||
      !r.supported
    ) {
      continue;
    }
    byWorkload.set(r.workload, [...(byWorkload.get(r.workload) ?? []), r]);
  }
  return byWorkload;
}

/** The first `env.json` found among the targets; `undefined` when there is none. */
function envOf(targets: Array<string>): SessionEnv | undefined {
  for (const target of targets) {
    const file = path.join(path.resolve(callerDir, target), "env.json");
    if (existsSync(file)) {
      return JSON.parse(readFileSync(file, "utf8")) as SessionEnv;
    }
  }
  return undefined;
}

function calibrationOf(targets: Array<string>): Calibration | null | undefined {
  const env = envOf(targets);
  return env === undefined ? undefined : (env.calibration ?? null);
}

function medianOf(
  runs: Array<SupportedResult> | undefined,
  read: (r: SupportedResult) => number | null | undefined,
): number | undefined {
  return median((runs ?? []).flatMap((r) => (typeof read(r) === "number" ? [read(r)!] : [])));
}

const currentEnv = envOf(values.current);
const baselineEnv = values.baseline.length > 0 ? envOf(values.baseline) : undefined;
const servers = [currentEnv, baselineEnv].map((e) => (e ? serverOfEnv(e) : null));
if (servers[0] && servers[1] && servers[0] !== servers[1]) {
  const message = `the current session ran on ${servers[0]} and the baseline on ${servers[1]}: their numbers measure the servers, not the code`;
  if (!values["allow-cross-server"]) {
    console.log(`**⛔ Different servers**: ${message}. --allow-cross-server compares them anyway.`);
    process.exit(1);
  }
  console.log(`**⚠ DIFFERENT SERVERS** (--allow-cross-server): ${message}.\n`);
}

const current = load(values.current, values.driver);
const baseline = load(values.baseline, values.driver);
if (current.size === 0) {
  console.log(`No ${values.driver} runs in ${values.current.join(", ") || "(no --current)"}.`);
  process.exit(1);
}
const failures: Array<string> = [];
const lines = ["| Workload | Metric | Baseline | Current | Change |", "|---|---|---:|---:|---:|"];

for (const [workload, runs] of current) {
  for (const m of HEADLINE) {
    const tolerance = TOLERANCE[m.name];
    const isLatency = m.name.startsWith("latency");
    if (tolerance === undefined || (isLatency && !LATENCY_WORKLOADS.has(workload))) {
      continue;
    }
    const now = medianOf(runs, m.read);
    if (now === undefined) {
      continue;
    }
    const before = medianOf(baseline.get(workload), m.read);
    let change = "";
    if (before !== undefined && before > 0) {
      const delta = (now - before) / before;
      const regressed = m.worse === "lower" ? delta < -tolerance : delta > tolerance;
      change = `${delta >= 0 ? "+" : ""}${(delta * 100).toFixed(1)}%${regressed ? " ❌" : ""}`;
      if (regressed) {
        failures.push(`${workload}: ${m.name} ${change}`);
      }
    }
    lines.push(
      `| ${workload} | ${m.name} | ${before?.toFixed(2) ?? "—"} | ${now.toFixed(2)} | ${change} |`,
    );
  }
  for (const r of runs) {
    if (!r.complete) {
      failures.push(`${workload} round ${r.round}: ${r.items} of ${r.produced} items done`);
    }
    if ((r.earlyStarts?.count ?? 0) > 0) {
      failures.push(`${workload} round ${r.round}: ${r.earlyStarts.count} items started early`);
    }
    if ((r.orderViolations ?? 0) > 0) {
      failures.push(`${workload} round ${r.round}: ${r.orderViolations} order violations`);
    }
    if (r.rate && r.rate.avg < r.rate.target * 0.95) {
      failures.push(
        `${workload} round ${r.round}: group rate ${r.rate.avg}/s against ${r.rate.target}/s`,
      );
    }
  }
}

console.log(lines.join("\n"));
const warnings = calibrationWarnings(
  calibrationOf(values.current),
  values.baseline.length > 0 ? calibrationOf(values.baseline) : undefined,
);
if (warnings.length > 0) {
  console.log(`\n**Calibration**\n\n${warnings.map((w) => `- ⚠ ${w}`).join("\n")}`);
}
if (failures.length > 0) {
  console.log(`\n**Regressions**\n\n${failures.map((f) => `- ${f}`).join("\n")}`);
  process.exit(1);
}
console.log(baseline.size > 0 ? "\nNo regression beyond the tolerances." : "\nNo baseline yet.");
