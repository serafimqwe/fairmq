/** The opt-in per-minute history: its option, its range check and the parsing of its reply. */

/** Keeps a bucket of the counters per minute in Valkey, for charts without a metrics stack. */
export interface GroupedHistoryOptions {
  /** How many minutes to keep, each bucket expiring on its own (default and most: 10080, 7 days). */
  retentionMinutes?: number;
}

/** One minute of the counters, as `history()` returns it; a minute with no settle is all zeros. */
export interface GroupedHistoryBucket {
  /** The minute's start, in epoch ms on Valkey's clock. */
  minuteMs: number;
  done: number;
  dropped: number;
  retried: number;
  deferred: number;
  reaped: number;
  stale: number;
}

/** The minutes `history()` covers, in epoch ms; absent = from the oldest kept minute, or to now. */
export interface GroupedHistoryRange {
  from?: number;
  to?: number;
}

// A read walks every minute of the range in one script: all 7 days take ~18 ms of Valkey.
export const HISTORY_MAX_MINUTES = 7 * 24 * 60;
const MINUTE_MS = 60_000;
const COUNTERS_PER_MINUTE = 6;

/** The minutes to keep, as the settling scripts receive them; 0 = off. */
export function historyMinutesOf(opts: GroupedHistoryOptions | false | undefined): number {
  if (opts === undefined || opts === false) {
    return 0;
  }
  const minutes = opts.retentionMinutes ?? HISTORY_MAX_MINUTES;
  if (!Number.isInteger(minutes) || minutes < 1 || minutes > HISTORY_MAX_MINUTES) {
    throw new RangeError(
      `history needs an integer retentionMinutes from 1 to ${HISTORY_MAX_MINUTES} (got ${minutes}); false turns it off`,
    );
  }
  return minutes;
}

export function rangeArg(ms: number | undefined, name: string): string {
  if (ms === undefined) {
    return "";
  }
  if (!Number.isFinite(ms)) {
    throw new RangeError(`history needs a finite ${name} in epoch ms (got ${ms})`);
  }
  return String(Math.floor(ms));
}

export function toHistory(flat: ReadonlyArray<number>): Array<GroupedHistoryBucket> {
  const [first = 0, ...counts] = flat;
  const buckets: Array<GroupedHistoryBucket> = [];
  for (let i = 0; i + COUNTERS_PER_MINUTE - 1 < counts.length; i += COUNTERS_PER_MINUTE) {
    const at = (k: number) => Number(counts[i + k] ?? 0);
    buckets.push({
      minuteMs: (Number(first) + i / COUNTERS_PER_MINUTE) * MINUTE_MS,
      done: at(0),
      dropped: at(1),
      retried: at(2),
      deferred: at(3),
      reaped: at(4),
      stale: at(5),
    });
  }
  return buckets;
}
