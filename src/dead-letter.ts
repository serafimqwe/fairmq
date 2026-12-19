/** The dead letter set's public types and the helpers `GroupedQueue` uses for it. */

/** The caps of the dead letter set, so a failure storm can't fill a `noeviction` Valkey. */
export interface GroupedDeadLetterOptions {
  /** Most dead letters kept; the oldest go first (default 10000). */
  maxCount?: number;
  /** How long a dead letter is kept (default 7 days). */
  maxAgeMs?: number;
}

/** Why an item was dropped: out of attempts, `isTerminal` (or a direct `ack`), or its lease expired on the last attempt. */
export type GroupedDropReason = "attempts" | "terminal" | "reaped";

/** How `ack` with outcome `dropped` describes the drop to the dead letter set. */
export interface GroupedDropInfo {
  reason: GroupedDropReason;
  /** Stored as `name: message`, cut to 200 characters; never the whole object. */
  error?: unknown;
}

/** A dropped item, as `listDropped` returns it. */
export interface GroupedDroppedItem {
  id: string;
  payload: string;
  group: string;
  sub: string;
  /** Attempts that failed before the one that dropped it. */
  attempts: number;
  enqueuedAt: number;
  droppedAt: number;
  reason: GroupedDropReason;
  /** `name: message` of the last error, cut to 200 characters; `""` when there was none. */
  error: string;
  /** The W3C `traceparent` given to `add`; absent when none was. */
  trace?: string;
  /**
   * The key of the schedule this item was a run of; absent for a plain item. `retryDropped` queues
   * it again as a plain item that keeps this key but fires no window: the schedule has moved on.
   */
  schedule?: string;
}

/** A page of `listDropped`: `cursor` is `null` when there are no more. */
export interface GroupedDroppedPage {
  items: Array<GroupedDroppedItem>;
  cursor: string | null;
}

const DEAD_DEFAULT_MAX_COUNT = 10_000;
const DEAD_DEFAULT_MAX_AGE_MS = 7 * 24 * 3600 * 1000;
export const PURGE_BATCH = 1000;
const ERROR_MAX_LENGTH = 200;

export function deadCapsOf(opts: GroupedDeadLetterOptions | false | undefined) {
  if (opts === false) {
    return { deadMax: 0, deadMaxAgeMs: 0 };
  }
  const deadMax = opts?.maxCount ?? DEAD_DEFAULT_MAX_COUNT;
  const deadMaxAgeMs = opts?.maxAgeMs ?? DEAD_DEFAULT_MAX_AGE_MS;
  if (!Number.isInteger(deadMax) || deadMax < 1 || !(deadMaxAgeMs > 0)) {
    throw new RangeError(
      `deadLetter needs an integer maxCount >= 1 and maxAgeMs > 0 (got ${deadMax}, ${deadMaxAgeMs}); false turns it off`,
    );
  }
  return { deadMax, deadMaxAgeMs: Math.round(deadMaxAgeMs) };
}

// Name and message only: the rest of an error (cause, stack, fields) may carry personal data.
export function describeError(error: unknown): string {
  const text = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
  return text.length > ERROR_MAX_LENGTH ? text.slice(0, ERROR_MAX_LENGTH) : text;
}

function isDropReason(value: string): value is GroupedDropReason {
  return value === "attempts" || value === "terminal" || value === "reaped";
}

const FIELDS_PER_DROPPED = 11;

export function toDroppedItems(flat: Array<string>): Array<GroupedDroppedItem> {
  const items: Array<GroupedDroppedItem> = [];
  for (let i = 0; i + FIELDS_PER_DROPPED - 1 < flat.length; i += FIELDS_PER_DROPPED) {
    const reason = flat[i + 7] ?? "";
    const trace = flat[i + 9] ?? "";
    const schedule = flat[i + 10] ?? "";
    const item: GroupedDroppedItem = {
      id: String(flat[i]),
      payload: String(flat[i + 1]),
      group: String(flat[i + 2]),
      sub: String(flat[i + 3]),
      attempts: Number(flat[i + 4]),
      enqueuedAt: Number(flat[i + 5]),
      droppedAt: Number(flat[i + 6]),
      reason: isDropReason(reason) ? reason : "terminal",
      error: String(flat[i + 8]),
    };
    if (trace !== "") {
      item.trace = trace;
    }
    if (schedule !== "") {
      item.schedule = schedule;
    }
    items.push(item);
  }
  return items;
}
