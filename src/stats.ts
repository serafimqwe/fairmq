/** What `stats()` returns, and its parsing from the `stats` script's flat reply. */

/** Counters that only grow, to export as metrics (rate = derivative). */
export interface GroupedCounters {
  done: number;
  dropped: number;
  /** Failures that went back with an attempt counted. */
  retried: number;
  /** Deferrals (`GroupedDefer` without `countAttempt`). */
  deferred: number;
  /** Expired leases returned by `reap`. */
  reaped: number;
  /** `ack`/`fail` with a stale token: the worker had lost the lease. */
  stale: number;
}

export interface GroupedQueueStats {
  awaiting: number;
  deferred: number;
  inflight: number;
  oldestAwaitingMs: number;
  groups: number;
  counters: GroupedCounters;
  /** Items in the dead letter set now (not a counter: retry, purge and the caps remove them). */
  deadLetters: number;
  /** Groups paused now by `pause`, with or without work. */
  paused: number;
  /** `pauseAll` is in effect: `claim` hands out nothing. */
  pausedAll: boolean;
  /** Workers with a heartbeat within their staleness window, as `workers()` lists them. */
  workers: number;
  /** Schedules set with `schedule`. */
  schedules: number;
}

export function toStats(flat: ReadonlyArray<number>): GroupedQueueStats {
  const at = (i: number) => Number(flat[i] ?? 0);
  return {
    awaiting: at(0),
    deferred: at(1),
    inflight: at(2),
    oldestAwaitingMs: at(3),
    groups: at(4),
    counters: {
      done: at(5),
      dropped: at(6),
      retried: at(7),
      deferred: at(8),
      reaped: at(9),
      stale: at(10),
    },
    deadLetters: at(11),
    paused: at(12),
    pausedAll: at(13) === 1,
    workers: at(14),
    schedules: at(15),
  };
}
