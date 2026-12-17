import type { GroupRate } from "./queue.js";

/**
 * Splitting a group's limit (the WhatsApp number, for example) among queues
 * that spend from the same external limit. Each queue has its own bucket per
 * group, and the sum of the buckets is what the group lets out. There are TWO
 * rules:
 *
 * - the steady state: the sum of rates fits in the limit minus the headroom
 *   (`headroomPerSecond`, what goes out outside the queues);
 * - the worst second: a full bucket lets out `burst` at once plus `rate`
 *   in the same second, so the sum of rates and bursts fits in the limit.
 *
 * And the burst has a floor: the worker waits for the next token with
 * millisecond precision, but a few pass between the token existing and the
 * `claim` arriving (timer, `CLIENT UNBLOCK`, round trip). The bucket must hold
 * what comes in during that interval PLUS the fraction left over from the last
 * `claim` (up to 1 token); what does not fit is lost and the queue runs below
 * its rate. Floor: `rate × wakeSlackSeconds + 1`, with 10 ms of slack.
 * Measured with burst 1: 300/s ran at 194/s; with the floor (4), at 300/s.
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
 * Splits the limit by weight, with each slice's minimum burst already set. The
 * weights are proportions (`[{ name: "response", weight: 4 }, { name: "campaign", weight: 3 }]`),
 * not rates; each slice comes back with its own fields plus `ratePerSecond` and `burst`.
 *
 * The math that guarantees both rules: with `burst = ceil(rate × slack) + 1`,
 * each burst is at most `rate × slack + 2`, so the worst second is at most
 * `R × (1 + slack) + 2n` for `R` = sum of rates and `n` slices. `R` is the
 * smaller of the allowed steady state and what fits in the worst second.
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
  const fitsWorst = (opts.limitPerSecond - 2 * shares.length) / (1 + slack);
  const available = Math.min(steady, fitsWorst);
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
