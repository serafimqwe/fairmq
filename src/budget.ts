import type { GroupRate } from "./queue.js";

/**
 * One external per-group limit shared by several queues: Σrate ≤ limit − headroom and
 * Σ(rate + burst) ≤ limit. A burst below `rate × wakeSlackSeconds + 1` runs below its rate.
 */
export interface BudgetOptions {
  limitPerSecond: number;
  headroomPerSecond?: number;
  /** The slack between the token and the `claim`, in seconds (default 0.01). */
  wakeSlackSeconds?: number;
}

/** A named slice of the limit: who spends it and how much it weighs in the split. */
export interface BudgetShare {
  name: string;
  weight: number;
}

/** A slice with its rate set, as `checkBudget` checks it. */
export interface BudgetSlice extends GroupRate {
  name: string;
}

export interface BudgetReport {
  steadyPerSecond: number;
  worstSecond: number;
  limitPerSecond: number;
  /** Slices with a burst below the floor: they run slower than their rate. */
  slowSlices: Array<string>;
}

export class BudgetExceededError extends Error {
  constructor(readonly report: BudgetReport) {
    super(
      `rates ${report.steadyPerSecond}/s (worst second ${report.worstSecond}) exceed the limit of ${report.limitPerSecond}/s`,
    );
  }
}

/** Checks an already chosen split; throws if it does not add up. */
export function checkBudget(slices: ReadonlyArray<BudgetSlice>, opts: BudgetOptions): BudgetReport {
  const slack = opts.wakeSlackSeconds ?? 0.01;
  const steadyPerSecond = round(slices.reduce((sum, s) => sum + s.ratePerSecond, 0));
  const worstSecond = round(slices.reduce((sum, s) => sum + s.ratePerSecond + s.burst, 0));
  const slowSlices = slices.flatMap((s) => (s.burst < s.ratePerSecond * slack + 1 ? [s.name] : []));
  const report = { steadyPerSecond, worstSecond, limitPerSecond: opts.limitPerSecond, slowSlices };
  if (
    steadyPerSecond > opts.limitPerSecond - (opts.headroomPerSecond ?? 0) ||
    worstSecond > opts.limitPerSecond
  ) {
    throw new BudgetExceededError(report);
  }
  return report;
}

/**
 * Splits the limit by `weight` (a proportion, not a rate); each share comes back with
 * `ratePerSecond` and its minimum `burst`.
 */
export function splitBudget<S extends BudgetShare>(
  shares: ReadonlyArray<S>,
  opts: BudgetOptions,
): Array<S & GroupRate> {
  const slack = opts.wakeSlackSeconds ?? 0.01;
  const total = shares.reduce((sum, s) => sum + s.weight, 0);
  if (shares.length === 0 || !(total > 0)) {
    throw new RangeError("splitBudget needs positive weights");
  }
  const steady = opts.limitPerSecond - (opts.headroomPerSecond ?? 0);
  // A slice's worst second is its rate plus its burst, and burst <= rate * slack + 2.
  const fitsWorstSecond = (opts.limitPerSecond - 2 * shares.length) / (1 + slack);
  const available = Math.min(steady, fitsWorstSecond);
  if (!(available > 0)) {
    throw new RangeError(`limit ${opts.limitPerSecond}/s leaves nothing to split`);
  }

  return shares.map((share) => {
    const ratePerSecond = floor2((available * share.weight) / total);
    return { ...share, ratePerSecond, burst: Math.ceil(ratePerSecond * slack) + 1 };
  });
}

function round(n: number): number {
  return Math.round(n * 100) / 100;
}

function floor2(n: number): number {
  return Math.floor(n * 100) / 100;
}
