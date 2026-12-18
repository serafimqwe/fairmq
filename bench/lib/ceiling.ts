/**
 * One queue's throughput ceiling (#29): the same workload with more and more worker processes,
 * until a step no longer raises the median throughput by `minGain`.
 */
import type { SupportedResult } from "./session.js";
import { formatSpread, spread } from "./summary.js";
import type { Spread } from "./summary.js";
import type { Workload } from "./workload.js";

/** A step that adds less than this to the best median so far ends the sweep. */
export const MIN_GAIN = 0.05;

/** The fields of a run the sweep reads; any `RunResult` is one. */
export type SweepRun =
  | { supported: false }
  | (Pick<SupportedResult, "supported" | "complete" | "items" | "throughput"> & {
      valkey: Pick<SupportedResult["valkey"], "cpuMsPerSecond">;
      client: Pick<SupportedResult["client"], "cpuMsPer1k">;
    });

export interface CeilingStep {
  processes: number;
  /** Items/s over the step's complete rounds; null when none completed. */
  throughput: Spread | null;
  /** Valkey CPU over the run's wall time, as % of one core (100 = one core busy). */
  valkeyCpuPercent: Spread | null;
  clientCpuMsPer1k: Spread | null;
  incomplete: number;
}

export interface Ceiling {
  workload: string;
  driver: string;
  minGain: number;
  steps: Array<CeilingStep>;
  /** The step with the best median throughput. */
  best: CeilingStep | null;
  /** Why the sweep ended: the gain fell under `minGain`, a step didn't finish, or no steps left. */
  stoppedBy: "gain" | "incomplete" | "steps";
}

/** `"1,2,4"` → `[1, 2, 4]`: positive integers, strictly increasing. */
export function parseSweep(text: string): Array<number> {
  const steps = text.split(",").map((s) => Number(s.trim()));
  const valid = steps.every(
    (n, i) => Number.isInteger(n) && n > 0 && (i === 0 || n > steps[i - 1]),
  );
  if (steps.length < 2 || !valid) {
    throw new Error(
      `--sweep-workers needs 2+ increasing process counts, e.g. 1,2,4,8; got ${text}`,
    );
  }
  return steps;
}

export function withProcesses(w: Workload, processes: number): Workload {
  const { concurrency } = w.workers;
  return {
    ...w,
    key: `${w.key}-p${processes}`,
    title: `Ceiling sweep of ${w.key}: ${processes} processes × ${concurrency}`,
    workers: { ...w.workers, processes },
  };
}

export function stepOf(processes: number, runs: ReadonlyArray<SweepRun>): CeilingStep {
  const ok = runs.filter((r) => r.supported);
  const done = ok.filter((r) => r.complete && r.items > 0);
  return {
    processes,
    throughput: spread(done.map((r) => r.throughput)),
    valkeyCpuPercent: spread(done.map((r) => r.valkey.cpuMsPerSecond / 10)),
    clientCpuMsPer1k: spread(done.flatMap((r) => r.client.cpuMsPer1k ?? [])),
    incomplete: ok.length - done.length,
  };
}

/** Null while the sweep should go on; otherwise why it stops after the last step. */
export function stopReason(
  steps: ReadonlyArray<CeilingStep>,
  minGain = MIN_GAIN,
): "gain" | "incomplete" | null {
  const last = steps.at(-1);
  if (last === undefined) {
    return null;
  }
  if (last.throughput === null || last.incomplete > 0) {
    return "incomplete";
  }
  const before = bestOf(steps.slice(0, -1));
  if (before?.throughput && last.throughput.median < before.throughput.median * (1 + minGain)) {
    return "gain";
  }
  return null;
}

export function bestOf(steps: ReadonlyArray<CeilingStep>): CeilingStep | null {
  let best: CeilingStep | null = null;
  for (const s of steps) {
    if (s.throughput && (!best?.throughput || s.throughput.median > best.throughput.median)) {
      best = s;
    }
  }
  return best;
}

export async function sweepWorkers(opts: {
  workload: Workload;
  driver: string;
  processes: ReadonlyArray<number>;
  minGain?: number;
  runStep: (w: Workload) => Promise<ReadonlyArray<SweepRun>>;
}): Promise<Ceiling> {
  const minGain = opts.minGain ?? MIN_GAIN;
  const steps: Array<CeilingStep> = [];
  let stoppedBy: Ceiling["stoppedBy"] = "steps";
  for (const processes of opts.processes) {
    steps.push(stepOf(processes, await opts.runStep(withProcesses(opts.workload, processes))));
    const reason = stopReason(steps, minGain);
    if (reason !== null) {
      stoppedBy = reason;
      break;
    }
  }
  return {
    workload: opts.workload.key,
    driver: opts.driver,
    minGain,
    steps,
    best: bestOf(steps),
    stoppedBy,
  };
}

const cell = (s: Spread | null) => (s ? formatSpread(s) : "—");

export function ceilingMarkdown(c: Ceiling): string {
  const rows = c.steps.map((s) => {
    const prev = c.steps[c.steps.indexOf(s) - 1];
    const gain =
      prev?.throughput && s.throughput
        ? `${Math.round((s.throughput.median / prev.throughput.median - 1) * 100)}%`
        : "—";
    const mark = s === c.best ? " **ceiling**" : "";
    const incomplete = s.incomplete > 0 ? ` (${s.incomplete} incomplete)` : "";
    return `| ${s.processes}${mark} | ${cell(s.throughput)} | ${gain} | ${cell(s.valkeyCpuPercent)} | ${cell(s.clientCpuMsPer1k)}${incomplete} |`;
  });
  const why = {
    gain: `the last step added under ${c.minGain * 100}% to the best median`,
    incomplete: "the last step did not finish every round",
    steps: "it ran out of steps before the gain fell under the threshold: not a ceiling yet",
  }[c.stoppedBy];
  return [
    `\n### Ceiling: ${c.workload}, ${c.driver}\n`,
    `Sweep stopped because ${why}.\n`,
    "| Processes | items/s | Gain | Valkey CPU, % of a core | Client CPU ms / 1k items |",
    "|---:|---:|---:|---:|---:|",
    ...rows,
  ].join("\n");
}
