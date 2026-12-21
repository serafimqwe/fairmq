/** The public types of `groupStats` and `groupsWaiting`, and the helpers `GroupedQueue` uses for them. */

/** Ready subgroups `groupStats` reads per call, at most: the bound on how long its script holds Valkey. */
export const GROUP_STATS_BUDGET = 1000;

/**
 * One group's backlog, from `groupStats`. Counts what the group's subgroups hold, so in ordered
 * mode the items queued behind an in-flight head are not in `awaiting` until that head is acked.
 */
export interface GroupStats {
  /** How long the group's longest-ready subgroup has been waiting for a worker; 0 = none is ready. */
  oldestAwaitingMs: number;
  /** Items in the group's ready subgroups; a lower bound when `exact` is `false`. */
  awaiting: number;
  /** `false` when the group has more ready subgroups than the budget and `awaiting` stopped there. */
  exact: boolean;
  /** Held by `pause(group)` now; `claim` skips it until the pause ends. */
  paused: boolean;
  /** The whole queue is held by `pauseAll` now. */
  pausedAll: boolean;
}

/**
 * A group waiting for its turn, as `groupsWaiting` reports it. `ready`: due and waiting for a
 * worker, for `waitingMs`; `rate-limited`: waiting for its bucket's next token, in `waitingMs`;
 * `paused`: held by `pause`, resuming in `waitingMs` (`-1` = until `resume`).
 */
export interface GroupWaiting {
  group: string;
  waitingMs: number;
  state: GroupWaitingState;
}

/** Why a group in `groupsWaiting` has not been served yet. */
export type GroupWaitingState = "ready" | "rate-limited" | "paused";

export function toGroupStats(flat: Array<number>): GroupStats {
  const [oldestAwaitingMs = 0, awaiting = 0, exact = 1, paused = 0, pausedAll = 0] = flat;
  return {
    oldestAwaitingMs,
    awaiting,
    exact: exact === 1,
    paused: paused === 1,
    pausedAll: pausedAll === 1,
  };
}

const WAITING_STATES: ReadonlySet<string> = new Set(["ready", "rate-limited", "paused"]);

function toWaitingState(value: unknown): GroupWaitingState {
  const state = String(value);
  // SAFETY: checked against the set of state names just above.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see SAFETY above
  return WAITING_STATES.has(state) ? (state as GroupWaitingState) : "ready";
}

export function toGroupsWaiting(flat: Array<string | number>): Array<GroupWaiting> {
  const out: Array<GroupWaiting> = [];
  for (let i = 0; i + 2 < flat.length; i += 3) {
    out.push({
      group: String(flat[i]),
      waitingMs: Number(flat[i + 1]),
      state: toWaitingState(flat[i + 2]),
    });
  }
  return out;
}
