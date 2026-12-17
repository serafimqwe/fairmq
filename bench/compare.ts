/**
 * Compares benchmark runs against a baseline and prints a Markdown table.
 * Each side can be several runs of `pnpm bench`; the median of each metric
 * is compared. Exits 1 on a regression beyond the tolerance, or on any
 * correctness failure (order violation, a group off its rate).
 *
 *   pnpm exec tsx bench/compare.ts --current run-1.json run-2.json run-3.json [--baseline base-1.json …]
 *
 * Without a baseline it only reports the current numbers.
 */
import { readFileSync } from "node:fs";

interface Result {
  key: string;
  title: string;
  items: number;
  itemsPerSecond: number;
  valkeyCpuMsPer1k: number;
  scriptsPerItem: number;
  lateness?: { p99: number };
  orderViolations?: number;
  groupRate?: { target: number; avg: number };
}

/** How each metric is read: which way is worse, and how much worse fails. */
const METRICS: Array<{
  name: string;
  read: (r: Result) => number | undefined;
  worse: "lower" | "higher";
  tolerance: number;
}> = [
  { name: "items/s", read: (r) => r.itemsPerSecond, worse: "lower", tolerance: 0.15 },
  {
    name: "Valkey CPU ms / 1k items",
    read: (r) => r.valkeyCpuMsPer1k,
    worse: "higher",
    tolerance: 0.15,
  },
  { name: "scripts / item", read: (r) => r.scriptsPerItem, worse: "higher", tolerance: 0.1 },
  {
    name: "deferred lateness p99 (ms)",
    read: (r) => r.lateness?.p99,
    worse: "higher",
    tolerance: 1,
  },
];

function parseArgs(argv: Array<string>): { current: Array<string>; baseline: Array<string> } {
  const out = { current: [] as Array<string>, baseline: [] as Array<string> };
  let side: keyof typeof out | null = null;
  for (const arg of argv) {
    if (arg === "--current" || arg === "--baseline") {
      side = arg.slice(2) as keyof typeof out;
    } else if (side) {
      out[side].push(arg);
    }
  }
  return out;
}

function load(files: Array<string>): Map<string, Array<Result>> {
  const byKey = new Map<string, Array<Result>>();
  for (const file of files) {
    for (const r of JSON.parse(readFileSync(file, "utf8")) as Array<Result>) {
      byKey.set(r.key, [...(byKey.get(r.key) ?? []), r]);
    }
  }
  return byKey;
}

function median(values: Array<number>): number | undefined {
  if (values.length === 0) {
    return undefined;
  }
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : ((sorted[mid - 1] ?? 0) + (sorted[mid] ?? 0)) / 2;
}

function medianOf(runs: Array<Result> | undefined, read: (r: Result) => number | undefined) {
  return median((runs ?? []).map(read).filter((v): v is number => v !== undefined));
}

const args = parseArgs(process.argv.slice(2));
const current = load(args.current);
const baseline = load(args.baseline);
const failures: Array<string> = [];
const lines = ["| Scenario | Metric | Baseline | Current | Change |", "|---|---|---:|---:|---:|"];

for (const [key, runs] of current) {
  // A scenario that processes nothing (the idle one) has no per-item numbers.
  const perItem = runs.some((r) => r.items > 0);
  for (const m of METRICS) {
    if (!perItem) {
      continue;
    }
    const now = medianOf(runs, m.read);
    if (now === undefined) {
      continue;
    }
    const before = medianOf(baseline.get(key), m.read);
    let change = "";
    if (before !== undefined && before > 0) {
      const delta = (now - before) / before;
      const regressed = m.worse === "lower" ? delta < -m.tolerance : delta > m.tolerance;
      change = `${delta >= 0 ? "+" : ""}${(delta * 100).toFixed(1)}%${regressed ? " ❌" : ""}`;
      if (regressed) {
        failures.push(`${key}: ${m.name} ${change}`);
      }
    }
    lines.push(
      `| ${key} | ${m.name} | ${before?.toFixed(2) ?? "—"} | ${now.toFixed(2)} | ${change} |`,
    );
  }
  // Correctness holds in every run, not just the median one.
  for (const r of runs) {
    if ((r.orderViolations ?? 0) > 0) {
      failures.push(`${key}: ${r.orderViolations} order violations`);
    }
    if (r.groupRate && r.groupRate.avg < r.groupRate.target * 0.95) {
      failures.push(`${key}: group rate ${r.groupRate.avg}/s against ${r.groupRate.target}/s`);
    }
  }
}

console.log(lines.join("\n"));
if (failures.length > 0) {
  console.log(`\n**Regressions**\n\n${failures.map((f) => `- ${f}`).join("\n")}`);
  process.exit(1);
}
console.log(baseline.size > 0 ? "\nNo regression beyond the tolerances." : "\nNo baseline yet.");
