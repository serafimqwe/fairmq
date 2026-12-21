/** The public types of `get` and `list`, and the helpers `GroupedQueue` uses for them. */
import type { GroupedItem } from "./queue.js";

/** `awaiting`: ready to claim; `deferred`: ready at `readyAt`, later; `inflight`: claimed, under a lease. */
export type GroupedItemState = "awaiting" | "deferred" | "inflight";

/** An item as `get` and `list` see it; without the owner token, which would let the caller `ack` it. */
export interface GroupedItemInfo extends Omit<GroupedItem, "token" | "claimedAt"> {
  state: GroupedItemState;
  /** When the lease of an in-flight item ends and `reap` may return it; `null` otherwise. */
  leaseEndsAt: number | null;
}

export interface GroupedListOptions {
  /** The `cursor` of the previous page; absent = from the start. */
  cursor?: string | null;
  /** Items per page: default 100, at most 1000. */
  limit?: number;
}

/** A page of `list`: `cursor` is `null` when there are no more items. */
export interface GroupedItemPage {
  items: Array<GroupedItemInfo>;
  cursor: string | null;
}

export const ITEM_STATES: ReadonlySet<string> = new Set(["awaiting", "deferred", "inflight"]);
const LIST_DEFAULT_LIMIT = 100;
const LIST_MAX_LIMIT = 1000;
const FIELDS_PER_INFO = 10;

export function checkedLimit(value: number | undefined, method: string): number {
  const limit = value ?? LIST_DEFAULT_LIMIT;
  if (!Number.isInteger(limit) || limit < 1) {
    throw new RangeError(`${method} needs an integer limit >= 1 (got ${limit})`);
  }
  return Math.min(limit, LIST_MAX_LIMIT);
}

// The cursor is `<score>:<id>`; the id may hold `:` itself, the score never does.
export function parseCursor(cursor: string | null): { score: string; id: string } | null {
  if (cursor === null) {
    return null;
  }
  const colon = cursor.indexOf(":");
  const score = cursor.slice(0, colon);
  if (colon < 1 || !Number.isFinite(Number(score))) {
    throw new RangeError(`not a list cursor: ${cursor}`);
  }
  return { score, id: cursor.slice(colon + 1) };
}

export function toItemInfos(flat: Array<string>): Array<GroupedItemInfo> {
  const items: Array<GroupedItemInfo> = [];
  for (let i = 0; i + FIELDS_PER_INFO - 1 < flat.length; i += FIELDS_PER_INFO) {
    const lease = flat[i + 8];
    const trace = flat[i + 9] ?? "";
    const item: GroupedItemInfo = {
      id: String(flat[i]),
      payload: String(flat[i + 1]),
      group: String(flat[i + 2]),
      sub: String(flat[i + 3]),
      attempts: Number(flat[i + 4]),
      enqueuedAt: Number(flat[i + 5]),
      readyAt: Number(flat[i + 6]),
      // SAFETY: the script only returns the three state names.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see SAFETY above
      state: flat[i + 7] as GroupedItemState,
      leaseEndsAt: lease === undefined || lease === "" ? null : Number(lease),
    };
    if (trace !== "") {
      item.trace = trace;
    }
    items.push(item);
  }
  return items;
}
