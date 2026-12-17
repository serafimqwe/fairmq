/** Median and min–max of each headline metric over a session's rounds, for the console and CI. */
import { median, round } from "./metrics.js";
import type { RunResult, SupportedResult } from "./session.js";

export interface Metric {
  name: string;
  read: (r: SupportedResult) => number | null | undefined;
  /** Which direction is a regression. */
  worse: "lower" | "higher";
}

export const HEADLINE: ReadonlyArray<Metric> = [
  { name: "items/s", read: (r) => (r.items > 0 ? r.throughput : null), worse: "lower" },
  { name: "Valkey CPU ms / 1k items", read: (r) => r.valkey.cpuMsPer1k, worse: "higher" },
  { name: "Valkey commands / item", read: (r) => r.valkey.commandsPerItem, worse: "higher" },
  { name: "scripts / item", read: (r) => r.valkey.scriptsPerItem, worse: "higher" },
  { name: "network bytes / item", read: (r) => r.valkey.netBytesPerItem, worse: "higher" },
  { name: "client CPU ms / 1k items", read: (r) => r.client.cpuMsPer1k, worse: "higher" },
  { name: "latency p99 (ms)", read: (r) => r.latencyMs?.p99, worse: "higher" },
  {
    name: "Valkey commands / s",
    read: (r) => (r.items === 0 ? r.valkey.commandsPerSecond : null),
    worse: "higher",
  },
  {
    name: "Valkey CPU ms / s",
    read: (r) => (r.items === 0 ? r.valkey.cpuMsPerSecond : null),
    worse: "higher",
  },
];

export interface Spread {
  median: number;
  min: number;
  max: number;
  /** Fairness rule 7: a spread over 10% of the median is flagged, not hidden. */
  flagged: boolean;
}

export function spread(values: ReadonlyArray<number>): Spread | null {
  const mid = median(values);
  if (mid === undefined) {
    return null;
  }
  const min = Math.min(...values);
  const max = Math.max(...values);
  return { median: mid, min, max, flagged: mid !== 0 && (max - min) / Math.abs(mid) > 0.1 };
}

export function spreadOf(runs: ReadonlyArray<SupportedResult>, metric: Metric): Spread | null {
  return spread(
    runs.flatMap((r) => {
      const v = metric.read(r);
      return typeof v === "number" && Number.isFinite(v) ? [v] : [];
    }),
  );
}

/** Groups the runs by workload, then driver, in the order they first appear. */
export function byWorkloadAndDriver(
  results: ReadonlyArray<RunResult>,
): Map<string, Map<string, Array<RunResult>>> {
  const out = new Map<string, Map<string, Array<RunResult>>>();
  for (const r of results) {
    const drivers = out.get(r.workload) ?? new Map<string, Array<RunResult>>();
    out.set(r.workload, drivers);
    drivers.set(r.driver, [...(drivers.get(r.driver) ?? []), r]);
  }
  return out;
}

export function formatSpread(s: Spread): string {
  const range = s.min === s.max ? "" : ` (${fmt(s.min)}–${fmt(s.max)})`;
  return `${fmt(s.median)}${range}${s.flagged ? " ⚠" : ""}`;
}

function fmt(n: number): string {
  return Math.abs(n) >= 100 ? String(Math.round(n)) : String(round(n));
}

/** A Markdown table per workload: driver, then each headline metric's median (min–max). */
export function summaryMarkdown(results: ReadonlyArray<RunResult>): string {
  const lines: Array<string> = [];
  for (const [workload, drivers] of byWorkloadAndDriver(results)) {
    const title = [...drivers.values()][0]?.[0]?.title ?? "";
    lines.push(`\n### ${workload}: ${title}\n`);
    const supported = [...drivers.values()].flat().filter((r) => r.supported);
    const metrics = HEADLINE.filter((m) => supported.some((r) => typeof m.read(r) === "number"));
    lines.push(
      `| Driver | ${metrics.map((m) => m.name).join(" | ")} | Extra |`,
      `|---|${metrics.map(() => "---:").join("|")}|---|`,
    );
    for (const [driver, runs] of drivers) {
      lines.push(driverRow(driver, runs, metrics));
    }
  }
  return lines.join("\n");
}

function driverRow(driver: string, runs: ReadonlyArray<RunResult>, metrics: ReadonlyArray<Metric>) {
  const ok = runs.filter((r): r is SupportedResult => r.supported);
  if (ok.length === 0) {
    const missing = runs[0]?.supported === false ? runs[0].missing.join(", ") : "";
    return `| ${driver} | ${metrics.map(() => "not supported").join(" | ")} | missing: ${missing} |`;
  }
  const cells = metrics.map((m) => {
    const s = spreadOf(ok, m);
    return s ? formatSpread(s) : "—";
  });
  const extra: Array<string> = [];
  const violations = ok.reduce((sum, r) => sum + (r.orderViolations ?? 0), 0);
  if (ok.some((r) => r.orderViolations !== undefined)) {
    extra.push(`order violations ${violations}`);
  }
  const rate = spread(ok.flatMap((r) => (r.rate ? [r.rate.avg] : [])));
  if (rate) {
    const burst = Math.max(...ok.map((r) => r.rate?.maxIn1s ?? 0));
    extra.push(`rate avg ${formatSpread(rate)}/s, max in 1 s ${burst}`);
  }
  const incomplete = ok.filter((r) => !r.complete).length;
  if (incomplete > 0) {
    extra.push(`${incomplete} incomplete`);
  }
  return `| ${driver} | ${cells.join(" | ")} | ${extra.join("; ")} |`;
}
