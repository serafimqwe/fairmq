/** Median and min–max of each headline metric over a session's rounds, for the console and CI. */
import type { SessionEnv } from "./env.js";
import { median, round } from "./metrics.js";
import { COMPARED_SETTINGS, displayName } from "./servers.js";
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
  { name: "small tenants p99 (ms)", read: (r) => r.tenants?.small?.p99, worse: "higher" },
  {
    name: "Valkey commands / s",
    read: (r) => (r.produced === 0 ? r.valkey.commandsPerSecond : null),
    worse: "higher",
  },
  {
    name: "Valkey CPU ms / s",
    read: (r) => (r.produced === 0 ? r.valkey.cpuMsPerSecond : null),
    worse: "higher",
  },
  { name: "adds/s", read: (r) => r.adds?.perSecond, worse: "lower" },
  { name: "Valkey CPU ms / 1k adds", read: (r) => r.adds?.valkeyCpuMsPer1k, worse: "higher" },
  { name: "longest command (ms)", read: (r) => r.adds?.slowest.maxMs, worse: "higher" },
  { name: "memory bytes / item", read: (r) => r.memory?.bytesPerItem, worse: "higher" },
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
  const early = ok.reduce((sum, r) => sum + (r.earlyStarts?.count ?? 0), 0);
  if (ok.some((r) => r.items > 0)) {
    const earliest = Math.max(...ok.map((r) => r.earlyStarts?.maxMs ?? 0));
    extra.push(`early starts ${early}${early > 0 ? ` (up to ${fmt(earliest)} ms early)` : ""}`);
  }
  const rate = spread(ok.flatMap((r) => (r.rate ? [r.rate.avg] : [])));
  if (rate) {
    const burst = Math.max(...ok.map((r) => r.rate?.maxIn1s ?? 0));
    extra.push(`rate avg ${formatSpread(rate)}/s, max in 1 s ${burst}`);
  }
  const small = ok.flatMap((r) => (r.tenants?.small ? [r.tenants.small] : []));
  if (small.length > 0) {
    const p50 = spread(small.map((l) => l.p50));
    const max = Math.max(...small.map((l) => l.max));
    extra.push(`small tenants p50 ${p50 ? formatSpread(p50) : "—"} ms, max ${fmt(max)} ms`);
    const big = spread(ok.flatMap((r) => (r.tenants?.big ? [r.tenants.big.p50] : [])));
    extra.push(`big tenant p50 ${big ? formatSpread(big) : "—"} ms`);
  }
  const schedule = ok.find((r) => r.schedule)?.schedule;
  if (schedule) {
    const lag = Math.max(...ok.map((r) => r.schedule?.maxLagMs ?? 0));
    const rate = spread(ok.flatMap((r) => (r.schedule ? [r.schedule.ratePerSecond] : [])));
    extra.push(`schedule ${rate ? formatSpread(rate) : "—"}/s, producer lag max ${fmt(lag)} ms`);
  }
  const peak = Math.max(...ok.map((r) => r.memory?.peak ?? 0));
  if (peak > 0) {
    extra.push(`used_memory_peak ${fmt(peak / 2 ** 20)} MiB`);
  }
  if (ok.some((r) => r.adds && r.adds.slowest.maxMs === null)) {
    extra.push(`a round had no command over ${ok[0].adds?.slowest.thresholdMs} ms`);
  }
  const incomplete = ok.filter((r) => !r.complete).length;
  if (incomplete > 0) {
    extra.push(`${incomplete} incomplete`);
  }
  return `| ${driver} | ${cells.join(" | ")} | ${extra.join("; ")} |`;
}

/** One session of a multi-server run: its `env.json` (null when missing) and its runs. */
export interface ServerSession {
  server: string;
  env: SessionEnv | null;
  results: ReadonlyArray<RunResult>;
}

/** The servers side by side: per workload and driver, one row per metric and one column per server. */
export function serversMarkdown(sessions: ReadonlyArray<ServerSession>): string {
  const lines = [
    "| Server | Version | Image | Calibration |",
    "|---|---|---|---|",
    ...sessions.map(({ server, env }) => {
      if (!env) {
        return `| ${server} | no env.json | | |`;
      }
      const c = env.calibration;
      const cal =
        c.status === "skipped"
          ? "skipped"
          : `${c.status}: SET ${Math.round(c.set)}, GET ${Math.round(c.get)} ops/s`;
      return `| ${server} | ${displayName(env.server)} | \`${env.server.image}\` | ${cal} |`;
    }),
    "",
    ...settingsCheck(sessions),
  ];
  const workloads = new Map<string, string>();
  const drivers = new Set<string>();
  for (const r of sessions.flatMap((s) => s.results)) {
    workloads.set(r.workload, r.title);
    drivers.add(r.driver);
  }
  const head = sessions.map((s) => s.server);
  for (const [workload, title] of workloads) {
    lines.push(
      `\n### ${workload}: ${title}\n`,
      `| Driver | Metric | ${head.join(" | ")} |`,
      `|---|---|${head.map(() => "---:").join("|")}|`,
    );
    for (const driver of drivers) {
      const runs = sessions.map((s) =>
        s.results.filter((r) => r.workload === workload && r.driver === driver),
      );
      if (runs.every((r) => r.length === 0)) {
        continue;
      }
      const ok = runs.map((r) => r.filter((x): x is SupportedResult => x.supported));
      if (ok.every((r) => r.length === 0)) {
        lines.push(`| ${driver} | — | ${head.map(() => "not supported").join(" | ")} |`);
        continue;
      }
      const cell = (i: number, value: (runs: Array<SupportedResult>) => string) =>
        runs[i].length === 0 ? "—" : ok[i].length === 0 ? "not supported" : value(ok[i]);
      for (const m of HEADLINE) {
        if (!ok.some((r) => r.some((x) => typeof m.read(x) === "number"))) {
          continue;
        }
        const cells = head.map((_, i) =>
          cell(i, (r) => {
            const s = spreadOf(r, m);
            return s ? formatSpread(s) : "—";
          }),
        );
        lines.push(`| ${driver} | ${m.name} | ${cells.join(" | ")} |`);
      }
      lines.push(
        `| ${driver} | correctness | ${head.map((_, i) => cell(i, failures)).join(" | ")} |`,
      );
    }
  }
  return lines.join("\n");
}

function failures(runs: ReadonlyArray<SupportedResult>): string {
  const count = (pick: (r: SupportedResult) => number) => runs.reduce((n, r) => n + pick(r), 0);
  const parts = [
    [count((r) => (r.complete ? 0 : 1)), "incomplete"],
    [count((r) => r.orderViolations ?? 0), "out of order"],
    [count((r) => r.earlyStarts?.count ?? 0), "early"],
  ] as const;
  const found = parts.flatMap(([n, what]) => (n > 0 ? [`${n} ${what}`] : []));
  return found.length > 0 ? `${found.join(", ")} ❌` : "ok";
}

/** Fairness rule 1 across servers: the settings must match, or the table says which differ. */
function settingsCheck(sessions: ReadonlyArray<ServerSession>): Array<string> {
  const envs = sessions.flatMap((s) => (s.env ? [s.env.server] : []));
  if (envs.length === 0) {
    return [];
  }
  const differ = COMPARED_SETTINGS.filter((k) => new Set(envs.map((e) => e[k])).size > 1);
  const listed = COMPARED_SETTINGS.map((k) => `${k} \`${envs[0][k]}\``).join(", ");
  if (differ.length === 0) {
    return [`Same settings on every server: ${listed}.`];
  }
  const rows = differ.map(
    (k) =>
      `- ${k}: ${sessions.map((s) => `${s.server} \`${s.env?.server[k] ?? "?"}\``).join(", ")}`,
  );
  return ["⚠ **The servers' settings differ**, so their numbers are not comparable:", "", ...rows];
}
