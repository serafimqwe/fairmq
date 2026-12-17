import type { Redis } from "ioredis";
import { deadCapsOf, describeError, PURGE_BATCH, toDroppedItems } from "./dead-letter.js";
import type {
  GroupedDeadLetterOptions,
  GroupedDropInfo,
  GroupedDroppedPage,
} from "./dead-letter.js";
import { SCRIPTS } from "./generated/scripts.js";

/**
 * A grouped queue: group › subgroup › item. `claim` serves the group waiting longest, only
 * when its bucket has a token, so a claimed item is already admitted.
 */
export interface GroupedQueueOptions {
  name: string;
  /** One at a time per subgroup, in arrival order (the messages of a conversation, for example). */
  ordered: boolean;
  /** Tokens per second for each group; absent, the group has no bucket. */
  ratePerSecond?: number;
  /** Bucket size; the default is one second of rate. */
  burst?: number;
  /** How long an in-flight item holds its turn before `reap` returns it. */
  leaseMs: number;
  /**
   * Where dropped items go: kept in the dead letter set, trimmed oldest first past `maxCount`
   * or `maxAgeMs` (defaults 10000 and 7 days). `false` deletes a dropped item, payload included.
   */
  deadLetter?: GroupedDeadLetterOptions | false;
}

export interface GroupedItem {
  id: string;
  payload: string;
  group: string;
  sub: string;
  /** Attempts that FAILED before this one (deferral does not count). */
  attempts: number;
  enqueuedAt: number;
  readyAt: number;
  /** When this `claim` took the item, on Valkey's clock like `readyAt`. */
  claimedAt: number;
  /** The owner token of this `claim`: `ack`, `fail` and `extend` require it. */
  token: string;
}

/** What a `poll` returns: the items and how long to wait for the next ready one. */
export interface GroupedPoll {
  items: Array<GroupedItem>;
  /** Ms until the next group is ready; `-1` = nothing in the queue, or the queue paused with no end. */
  waitMs: number;
}

/** An in-flight item, as `extend` renews it. */
export interface GroupedLease {
  id: string;
  token: string;
}

/** `done`: finished; `dropped`: gave up, kept in the dead letter set unless `deadLetter: false`. */
export type GroupedOutcome = "done" | "dropped";

export interface GroupedAddInput {
  id: string;
  group: string;
  sub: string;
  payload: string;
  delayMs?: number;
  /** Tokens the item spends from the group's bucket (default 1; 0 = already admitted). */
  cost?: number;
}

/** A bucket's throughput: tokens per second and how many it holds. */
export interface GroupRate {
  ratePerSecond: number;
  burst: number;
}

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
}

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

type ScriptList = Array<string | number>;

export interface GroupedRedis extends Redis {
  gqAdd(prefix: string, ...args: Array<string>): Promise<number>;
  gqAddMany(prefix: string, ...args: Array<string>): Promise<Array<number>>;
  gqClaim(prefix: string, ...args: Array<string>): Promise<ScriptList>;
  gqAck(prefix: string, ...args: Array<string>): Promise<number>;
  gqAckClaim(prefix: string, ...args: Array<string>): Promise<ScriptList>;
  gqFail(prefix: string, ...args: Array<string>): Promise<number>;
  gqExtend(prefix: string, ...args: Array<string>): Promise<Array<string>>;
  gqReap(prefix: string, ...args: Array<string>): Promise<number>;
  gqSetRate(prefix: string, ...args: Array<string>): Promise<number>;
  gqStats(prefix: string): Promise<Array<number>>;
  gqGetItem(prefix: string, ...args: Array<string>): Promise<Array<string>>;
  gqListItems(prefix: string, ...args: Array<string>): Promise<Array<string>>;
  gqGroupsWaiting(prefix: string, ...args: Array<string>): Promise<ScriptList>;
  gqListDropped(prefix: string, ...args: Array<string>): Promise<Array<string>>;
  gqRetryDropped(prefix: string, ...args: Array<string>): Promise<number>;
  gqPurgeDropped(prefix: string, ...args: Array<string>): Promise<Array<number>>;
  gqPause(prefix: string, ...args: Array<string>): Promise<number>;
  gqResume(prefix: string, ...args: Array<string>): Promise<number>;
  gqPauseAll(prefix: string, ...args: Array<string>): Promise<number>;
  gqResumeAll(prefix: string): Promise<number>;
}

type ScriptName = keyof typeof SCRIPTS;

type ArgsOf<N extends ScriptName> = Record<(typeof SCRIPTS)[N]["args"][number], string | number>;

function scriptArgv<N extends ScriptName>(
  name: N,
  values: ArgsOf<N>,
  rest: ReadonlyArray<string> = [],
): Array<string> {
  const names: ReadonlyArray<keyof ArgsOf<N>> = SCRIPTS[name].args;
  return [...names.map((key) => String(values[key])), ...rest];
}

// Past 500 items a chunk saves no CPU per add and only blocks Valkey longer (README, Performance).
const ADD_MANY_CHUNK = 500;

/** The scripts registered on a client; one client serves every queue. */
export function defineGroupedCommands(client: Redis): GroupedRedis {
  for (const script of Object.values(SCRIPTS)) {
    client.defineCommand(script.command, { numberOfKeys: 1, lua: script.lua });
  }
  // SAFETY: ioredis cannot type defineCommand; `GroupedRedis` names the same commands (tested).
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see SAFETY above
  return client as GroupedRedis;
}

/** Optional `SCRIPT LOAD` of every script, so a script the server rejects fails at startup, not on the first item. */
export async function loadGroupedScripts(client: Redis): Promise<void> {
  await Promise.all(Object.values(SCRIPTS).map((script) => client.script("LOAD", script.lua)));
}

export class GroupedQueue {
  readonly prefix: string;
  private readonly orderedFlag: string;
  private readonly deadCaps: { deadMax: number; deadMaxAgeMs: number };

  constructor(
    private readonly redis: GroupedRedis,
    readonly options: GroupedQueueOptions,
  ) {
    this.prefix = `gq:{${options.name}}:`;
    this.orderedFlag = options.ordered ? "1" : "0";
    this.deadCaps = deadCapsOf(options.deadLetter);
  }

  /** Idempotent by id: an item that already exists is not added again. */
  async add(input: GroupedAddInput): Promise<boolean> {
    const added = await this.redis.gqAdd(
      this.prefix,
      ...scriptArgv("add", { ...itemArgs(input), ordered: this.orderedFlag }),
    );
    return added === 1;
  }

  /**
   * `add` for many items, one script run per chunk of 500; the results come back in input
   * order. Not all-or-nothing: if it fails midway, the items already written stay, and calling
   * it again with the same list is safe, since each item is idempotent by id.
   */
  async addMany(inputs: ReadonlyArray<GroupedAddInput>): Promise<Array<boolean>> {
    const added: Array<boolean> = [];
    // One chunk at a time: two items of a subgroup in different chunks keep their order.
    for (let start = 0; start < inputs.length; start += ADD_MANY_CHUNK) {
      const items = inputs.slice(start, start + ADD_MANY_CHUNK).flatMap((input) => {
        const a = itemArgs(input);
        return [a.id, a.group, a.sub, a.payload, String(a.delayMs), String(a.cost)];
      });
      const flags = await this.redis.gqAddMany(
        this.prefix,
        ...scriptArgv("addMany", { ordered: this.orderedFlag }, items),
      );
      added.push(...flags.map((flag) => flag === 1));
    }
    return added;
  }

  async claim(max: number): Promise<Array<GroupedItem>> {
    return (await this.poll(max)).items;
  }

  /** `claim` plus how long to wait when fewer than `max` came; `waiter` names the worker that will wait. */
  async poll(max: number, waiter = ""): Promise<GroupedPoll> {
    return toPoll(
      await this.redis.gqClaim(
        this.prefix,
        ...scriptArgv("claim", { want: max, waiter, ...this.claimArgs() }),
      ),
    );
  }

  /**
   * Removes the item; `dropped` moves it to the dead letter set, described by `drop` (default
   * reason `terminal`). `false` = stale token: another worker owns the item; nothing changed.
   */
  async ack(
    id: string,
    token: string,
    outcome: GroupedOutcome = "done",
    drop?: GroupedDropInfo,
  ): Promise<boolean> {
    const args = scriptArgv("ack", {
      id,
      token,
      ordered: this.orderedFlag,
      outcome,
      ...this.dropArgs(drop),
    });
    return (await this.redis.gqAck(this.prefix, ...args)) === 1;
  }

  /** The `ack` and the `claim` of `max` items in a single round trip. */
  async ackAndPoll(
    id: string,
    token: string,
    max: number,
    outcome: GroupedOutcome = "done",
    drop?: GroupedDropInfo,
  ): Promise<GroupedPoll & { acked: boolean }> {
    const [acked, ...rest] = await this.redis.gqAckClaim(
      this.prefix,
      ...scriptArgv("ackClaim", {
        id,
        token,
        outcome,
        want: max,
        ...this.claimArgs(),
        ...this.dropArgs(drop),
      }),
    );
    return { acked: Number(acked) === 1, ...toPoll(rest) };
  }

  /**
   * Requeues the item `delayMs` from now; `countAttempt: false` defers without spending an
   * attempt. `false` = stale token, nothing changed.
   */
  async fail(
    id: string,
    token: string,
    delayMs: number,
    opts: { countAttempt: boolean; payload?: string },
  ): Promise<boolean> {
    const moved = await this.redis.gqFail(
      this.prefix,
      ...scriptArgv("fail", {
        id,
        token,
        ordered: this.orderedFlag,
        delayMs: Math.max(0, Math.round(delayMs)),
        countAttempt: opts.countAttempt ? "1" : "0",
        payload: opts.payload ?? "",
      }),
    );
    return moved === 1;
  }

  /** Renews every lease at once; returns the ids whose lease was lost. */
  async extend(leases: ReadonlyArray<GroupedLease>): Promise<Array<string>> {
    if (leases.length === 0) {
      return [];
    }
    const pairs = leases.flatMap((l) => [l.id, l.token]);
    return this.redis.gqExtend(
      this.prefix,
      ...scriptArgv("extend", { lease: this.options.leaseMs }, pairs),
    );
  }

  /**
   * Requeues expired leases. `guardMs`: one reap per interval across workers (`-1` = skipped).
   * `maxAttempts`: a lease that expires on the last attempt drops the item (reason `reaped`).
   * Also trims a few dead letters past the caps, so `maxAgeMs` holds without new drops.
   */
  async reap(max = 100, guardMs = 0, maxAttempts = 0): Promise<number> {
    return this.redis.gqReap(
      this.prefix,
      ...scriptArgv("reap", {
        ordered: this.orderedFlag,
        max,
        guardMs,
        maxAttempts,
        ...this.deadCaps,
      }),
    );
  }

  /** Interrupts another connection's blocking wait (the `CLIENT UNBLOCK`). */
  async unblock(clientId: number): Promise<boolean> {
    return (await this.redis.client("UNBLOCK", clientId, "TIMEOUT")) === 1;
  }

  private dropArgs(drop: GroupedDropInfo | undefined) {
    return {
      dropReason: drop?.reason ?? "terminal",
      dropError: drop?.error === undefined ? "" : describeError(drop.error),
      ...this.deadCaps,
    };
  }

  private claimArgs() {
    const rate = this.options.ratePerSecond ?? 0;
    return {
      lease: this.options.leaseMs,
      ordered: this.orderedFlag,
      rate,
      burst: this.options.burst ?? Math.max(1, rate),
    };
  }

  async has(id: string): Promise<boolean> {
    return (await this.redis.exists(`${this.prefix}item:${id}`)) === 1;
  }

  /** Points each key at `itemId`, so `hasAlias(key)` says whether that item is still queued. */
  async alias(keys: Array<string>, itemId: string, ttlMs: number): Promise<void> {
    if (keys.length === 0) {
      return;
    }
    const batch = this.redis.multi();
    for (const key of keys) {
      batch.set(`${this.prefix}alias:${key}`, itemId, "PX", ttlMs);
    }
    await batch.exec();
  }

  async hasAlias(key: string): Promise<boolean> {
    const itemId = await this.redis.get(`${this.prefix}alias:${key}`);
    return itemId !== null && (await this.has(itemId));
  }

  /** Overrides the queue's rate for one group; every worker applies it on its next `claim`. */
  async setGroupRate(group: string, rate: GroupRate): Promise<void> {
    if (!(rate.ratePerSecond > 0) || !(rate.burst >= 1)) {
      throw new RangeError(
        `group rate needs ratePerSecond > 0 and burst >= 1 (got ${rate.ratePerSecond}, ${rate.burst})`,
      );
    }
    await this.redis.gqSetRate(
      this.prefix,
      ...scriptArgv("setRate", { group, rate: rate.ratePerSecond, burst: rate.burst }),
    );
  }

  /** The group goes back to the queue's rate. */
  async clearGroupRate(group: string): Promise<void> {
    await this.redis.gqSetRate(
      this.prefix,
      ...scriptArgv("setRate", { group, rate: "", burst: "" }),
    );
  }

  /** The rate `claim` applies to the group now; `null` = no bucket. */
  async groupRate(group: string): Promise<GroupRate | null> {
    const [r, b] = await this.redis.hmget(`${this.prefix}rate:${group}`, "r", "b");
    if (r !== null && b !== null) {
      return { ratePerSecond: Number(r), burst: Number(b) };
    }
    const ratePerSecond = this.options.ratePerSecond ?? 0;
    if (ratePerSecond <= 0) {
      return null;
    }
    return { ratePerSecond, burst: this.options.burst ?? Math.max(1, ratePerSecond) };
  }

  async stats(): Promise<GroupedQueueStats> {
    const [
      awaiting = 0,
      deferred = 0,
      inflight = 0,
      oldest = 0,
      groups = 0,
      done = 0,
      dropped = 0,
      retried = 0,
      deferrals = 0,
      reaped = 0,
      stale = 0,
      deadLetters = 0,
      paused = 0,
      pausedAll = 0,
    ] = await this.redis.gqStats(this.prefix);
    return {
      awaiting,
      deferred,
      inflight,
      oldestAwaitingMs: oldest,
      groups,
      counters: { done, dropped, retried, deferred: deferrals, reaped, stale },
      deadLetters,
      paused,
      pausedAll: pausedAll === 1,
    };
  }

  /**
   * One page of the dead letter set, oldest drop first, read-only and at most 1000 per call.
   * Like `list`, an entry retried or purged between pages may be missed or repeated.
   */
  async listDropped(opts: GroupedListOptions = {}): Promise<GroupedDroppedPage> {
    const limit = checkedLimit(opts.limit, "listDropped");
    const after = parseCursor(opts.cursor ?? null);
    const [nextScore = "", nextId = "", ...fields] = await this.redis.gqListDropped(
      this.prefix,
      ...scriptArgv("listDropped", {
        afterScore: after?.score ?? "",
        afterId: after?.id ?? "",
        limit,
      }),
    );
    return {
      items: toDroppedItems(fields),
      cursor: nextScore === "" ? null : `${nextScore}:${nextId}`,
    };
  }

  /**
   * Puts a dead letter back in the queue as a new arrival, with its payload and attempts reset
   * to 0. `false` = no dead letter with that id. Throws if the id is queued again meanwhile:
   * `add` is idempotent by id, so the two can't both be in the queue.
   */
  async retryDropped(id: string): Promise<boolean> {
    const result = await this.redis.gqRetryDropped(
      this.prefix,
      ...scriptArgv("retryDropped", { id, ordered: this.orderedFlag }),
    );
    if (result === -1) {
      throw new Error(
        `cannot retry dropped item ${JSON.stringify(id)}: an item with that id is in the queue again`,
      );
    }
    return result === 1;
  }

  /**
   * Deletes the dead letters dropped at least `olderThanMs` ago (default 0: all of them), in
   * scripts of at most 1000 each, so Valkey is never blocked long. Returns how many it deleted.
   */
  async purgeDropped(opts: { olderThanMs?: number } = {}): Promise<number> {
    const olderThanMs = Math.max(0, Math.round(opts.olderThanMs ?? 0));
    let before = "";
    let total = 0;
    for (;;) {
      const [deleted = 0, cutoff = 0] = await this.redis.gqPurgeDropped(
        this.prefix,
        ...scriptArgv("purgeDropped", { olderThanMs, before, max: PURGE_BATCH }),
      );
      total += deleted;
      // The first call fixes the cutoff, so drops that land meanwhile don't keep the loop going.
      before = String(cutoff);
      if (deleted < PURGE_BATCH) {
        return total;
      }
    }
  }

  /**
   * `claim` skips the group until `untilMs` (epoch ms, on Valkey's clock) or, without it, until
   * `resume`; its bucket keeps its tokens. Items in flight finish normally and `add` still
   * queues. Pausing again replaces the end; a time already past resumes the group.
   */
  async pause(group: string, untilMs?: number): Promise<void> {
    await this.redis.gqPause(
      this.prefix,
      ...scriptArgv("pause", { group, untilMs: untilArg(untilMs) }),
    );
  }

  /** Ends the group's pause and wakes an idle worker at once. `false` = the group was not paused. */
  async resume(group: string): Promise<boolean> {
    return (await this.redis.gqResume(this.prefix, ...scriptArgv("resume", { group }))) === 1;
  }

  /**
   * `claim` hands out nothing, in any group, until `untilMs` (epoch ms, on Valkey's clock) or,
   * without it, until `resumeAll`. Items in flight finish normally; per-group pauses stay as they are.
   */
  async pauseAll(untilMs?: number): Promise<void> {
    await this.redis.gqPauseAll(
      this.prefix,
      ...scriptArgv("pauseAll", { untilMs: untilArg(untilMs) }),
    );
  }

  /** Ends `pauseAll` and wakes an idle worker at once. `false` = the queue was not paused. */
  async resumeAll(): Promise<boolean> {
    return (await this.redis.gqResumeAll(this.prefix)) === 1;
  }

  /** The item and its state, read in one script against the server's clock; `null` = not in the queue. */
  async get(id: string): Promise<GroupedItemInfo | null> {
    const fields = await this.redis.gqGetItem(this.prefix, ...scriptArgv("getItem", { id }));
    return toItemInfos(fields)[0] ?? null;
  }

  /**
   * One page of the items in `state`, in score order (ready at, or lease end when in flight).
   * Read-only and bounded by `limit`; an item that moves between pages may be missed or repeated.
   */
  async list(state: GroupedItemState, opts: GroupedListOptions = {}): Promise<GroupedItemPage> {
    if (!ITEM_STATES.has(state)) {
      throw new TypeError(
        `unknown state ${JSON.stringify(state)}; expected awaiting, deferred or inflight`,
      );
    }
    const limit = checkedLimit(opts.limit, "list");
    const after = parseCursor(opts.cursor ?? null);
    const [nextScore = "", nextId = "", ...fields] = await this.redis.gqListItems(
      this.prefix,
      ...scriptArgv("listItems", {
        state,
        afterScore: after?.score ?? "",
        afterId: after?.id ?? "",
        limit,
      }),
    );
    return {
      items: toItemInfos(fields),
      cursor: nextScore === "" ? null : `${nextScore}:${nextId}`,
    };
  }

  /**
   * Up to `n` groups that have waited longest for their turn, longest first: ready groups, then
   * rate-limited ones by their next token. Measures the wait for a turn, not the age of the
   * oldest item; groups with everything in flight or only deferred items are absent.
   * O(log G + n), on Valkey's clock.
   */
  async groupsWaiting(n: number): Promise<Array<GroupWaiting>> {
    const want = Math.floor(n);
    if (!(want >= 1)) {
      return [];
    }
    const flat = await this.redis.gqGroupsWaiting(
      this.prefix,
      ...scriptArgv("groupsWaiting", { n: want }),
    );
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

  /** The zset that wakes this queue's idle workers (`BZPOPMIN`). */
  get wakeKey(): string {
    return `${this.prefix}wake`;
  }
}

function untilArg(untilMs: number | undefined): string {
  if (untilMs === undefined) {
    return "";
  }
  if (!Number.isFinite(untilMs)) {
    throw new RangeError(`pause needs a finite untilMs in epoch ms (got ${untilMs})`);
  }
  return String(Math.ceil(untilMs));
}

const WAITING_STATES: ReadonlySet<string> = new Set(["ready", "rate-limited", "paused"]);

function toWaitingState(value: unknown): GroupWaitingState {
  const state = String(value);
  // SAFETY: checked against the set of state names just above.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see SAFETY above
  return WAITING_STATES.has(state) ? (state as GroupWaitingState) : "ready";
}

function itemArgs(input: GroupedAddInput) {
  return {
    id: input.id,
    group: input.group,
    sub: input.sub,
    payload: input.payload,
    delayMs: Math.max(0, Math.round(input.delayMs ?? 0)),
    cost: input.cost ?? 1,
  };
}

const FIELDS_PER_ITEM = 8;

function toPoll(flat: ScriptList): GroupedPoll {
  const [waitMs = -1, now = 0, ...fields] = flat;
  const items: Array<GroupedItem> = [];
  for (let i = 0; i + FIELDS_PER_ITEM - 1 < fields.length; i += FIELDS_PER_ITEM) {
    items.push({
      id: String(fields[i]),
      payload: String(fields[i + 1]),
      group: String(fields[i + 2]),
      sub: String(fields[i + 3]),
      attempts: Number(fields[i + 4]),
      enqueuedAt: Number(fields[i + 5]),
      readyAt: Number(fields[i + 6]),
      claimedAt: Number(now),
      token: String(fields[i + 7]),
    });
  }
  return { items, waitMs: Number(waitMs) };
}

const ITEM_STATES: ReadonlySet<string> = new Set(["awaiting", "deferred", "inflight"]);
const LIST_DEFAULT_LIMIT = 100;
const LIST_MAX_LIMIT = 1000;
const FIELDS_PER_INFO = 9;

function checkedLimit(value: number | undefined, method: string): number {
  const limit = value ?? LIST_DEFAULT_LIMIT;
  if (!Number.isInteger(limit) || limit < 1) {
    throw new RangeError(`${method} needs an integer limit >= 1 (got ${limit})`);
  }
  return Math.min(limit, LIST_MAX_LIMIT);
}

// The cursor is `<score>:<id>`; the id may hold `:` itself, the score never does.
function parseCursor(cursor: string | null): { score: string; id: string } | null {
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

function toItemInfos(flat: Array<string>): Array<GroupedItemInfo> {
  const items: Array<GroupedItemInfo> = [];
  for (let i = 0; i + FIELDS_PER_INFO - 1 < flat.length; i += FIELDS_PER_INFO) {
    const lease = flat[i + 8];
    items.push({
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
    });
  }
  return items;
}
