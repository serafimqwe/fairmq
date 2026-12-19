import type { Cluster, Redis } from "ioredis";
import { deadCapsOf, describeError, PURGE_BATCH, toDroppedItems } from "./dead-letter.js";
import type {
  GroupedDeadLetterOptions,
  GroupedDropInfo,
  GroupedDroppedPage,
} from "./dead-letter.js";
import { SCRIPTS } from "./generated/scripts.js";
import { checkedLimit, ITEM_STATES, parseCursor, toItemInfos } from "./inspect.js";
import type {
  GroupedItemInfo,
  GroupedItemPage,
  GroupedItemState,
  GroupedListOptions,
} from "./inspect.js";
import { connectionTo, loadEverywhere } from "./cluster.js";
import { GROUP_STATS_BUDGET, toGroupStats, toGroupsWaiting } from "./groups.js";
import { HISTORY_MAX_MINUTES, historyMinutesOf, rangeArg, toHistory } from "./history.js";
import type {
  GroupedHistoryBucket,
  GroupedHistoryOptions,
  GroupedHistoryRange,
} from "./history.js";
import type { GroupStats, GroupWaiting } from "./groups.js";
import { itemArgs, scriptArgv, toPoll, untilArg } from "./script-io.js";
import { GroupedSchedules } from "./schedules.js";
import type { GroupedRunStart, GroupedScheduleInfo, GroupedScheduleInput } from "./schedules.js";
import { heartbeatArgs, toWorkerInfos, WORKERS_LIMIT } from "./liveness.js";
import { toStats } from "./stats.js";
import type { GroupedQueueStats } from "./stats.js";
import type { GroupedHeartbeat, GroupedWorkerInfo } from "./liveness.js";

export type { GroupedCounters, GroupedQueueStats } from "./stats.js";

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
  /**
   * Off by default. On, every settle also counts in a per-minute bucket in Valkey, read by
   * `history()`: one more write per settle, in the same script.
   */
  history?: GroupedHistoryOptions | false;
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
  /** The key of the schedule this item is a run of, if any. */
  schedule?: string;
  /** The W3C `traceparent` given to `add`, the same on every attempt; absent when none was. */
  trace?: string;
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
  /**
   * A W3C `traceparent` (`00-<trace id>-<span id>-<flags>`), handed to the worker as `item.trace`;
   * `withTrace` from `@jacksonserafim/fairqueue/otel` fills it from the active span.
   */
  trace?: string;
}

/** A bucket's throughput: tokens per second and how many it holds. */
export interface GroupRate {
  ratePerSecond: number;
  burst: number;
}

export type ScriptList = Array<string | number>;

/** The queue's scripts, as `defineGroupedCommands` registers them on a client. */
export interface GroupedCommands {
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
  gqGroupStats(prefix: string, ...args: Array<string>): Promise<Array<number>>;
  gqWorkers(prefix: string, ...args: Array<string>): Promise<ScriptList>;
  gqRemoveWorker(prefix: string, ...args: Array<string>): Promise<number>;
  gqSchedule(prefix: string, ...args: Array<string>): Promise<ScriptList>;
  gqUnschedule(prefix: string, ...args: Array<string>): Promise<number>;
  gqStartRun(prefix: string, ...args: Array<string>): Promise<number>;
  gqListSchedules(prefix: string, ...args: Array<string>): Promise<Array<string>>;
  gqHistory(prefix: string, ...args: Array<string>): Promise<Array<number>>;
}

export interface GroupedRedis extends Redis, GroupedCommands {}

/** A cluster client with the scripts: each queue's keys share one hash tag, so one slot. */
export interface GroupedCluster extends Cluster, GroupedCommands {}

// Past 500 items a chunk saves no CPU per add and only blocks Valkey longer (README, Performance).
const ADD_MANY_CHUNK = 500;

/** The scripts registered on a client; one client serves every queue. */
export function defineGroupedCommands(client: Redis): GroupedRedis;
export function defineGroupedCommands(client: Cluster): GroupedCluster;
export function defineGroupedCommands(client: Redis | Cluster): GroupedRedis | GroupedCluster;
export function defineGroupedCommands(client: Redis | Cluster): GroupedRedis | GroupedCluster {
  for (const script of Object.values(SCRIPTS)) {
    client.defineCommand(script.command, { numberOfKeys: 1, lua: script.lua });
  }
  // SAFETY: ioredis cannot type defineCommand; `GroupedCommands` names the same commands (tested).
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see SAFETY above
  return client as GroupedRedis | GroupedCluster;
}

/**
 * Optional `SCRIPT LOAD` of every script, so a script the server rejects fails at startup, not on
 * the first item. On a `Cluster`, on every master; a node that lacks one later still runs it.
 */
export async function loadGroupedScripts(client: Redis | Cluster): Promise<void> {
  const sources = Object.values(SCRIPTS).map((script) => script.lua);
  await loadEverywhere(client, sources);
}

export class GroupedQueue {
  readonly prefix: string;
  private readonly orderedFlag: string;
  private readonly deadCaps: { deadMax: number; deadMaxAgeMs: number };
  private readonly schedules: GroupedSchedules;
  private readonly historyMinutes: number;

  constructor(
    private readonly redis: GroupedRedis | GroupedCluster,
    readonly options: GroupedQueueOptions,
  ) {
    this.prefix = `gq:{${options.name}}:`;
    this.orderedFlag = options.ordered ? "1" : "0";
    this.deadCaps = deadCapsOf(options.deadLetter);
    this.historyMinutes = historyMinutesOf(options.history);
    this.schedules = new GroupedSchedules(redis, this.prefix, this.orderedFlag);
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
    // Validated up front, so a bad item fails the call before any chunk is written.
    const all = inputs.map((input) => {
      const a = itemArgs(input);
      return [a.id, a.group, a.sub, a.payload, String(a.delayMs), String(a.cost), a.trace];
    });
    // One chunk at a time: two items of a subgroup in different chunks keep their order.
    for (let start = 0; start < all.length; start += ADD_MANY_CHUNK) {
      const items = all.slice(start, start + ADD_MANY_CHUNK).flat();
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
      historyMinutes: this.historyMinutes,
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
        historyMinutes: this.historyMinutes,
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
        historyMinutes: this.historyMinutes,
      }),
    );
    return moved === 1;
  }

  /**
   * Renews every lease at once; returns the ids whose lease was lost.
   * @param beat @internal The worker's heartbeat, sent by `startGroupedWorker`.
   */
  async extend(
    leases: ReadonlyArray<GroupedLease>,
    beat?: GroupedHeartbeat,
  ): Promise<Array<string>> {
    if (leases.length === 0 && beat === undefined) {
      return [];
    }
    const pairs = leases.flatMap((l) => [l.id, l.token]);
    const args = { lease: this.options.leaseMs, ...heartbeatArgs(beat) };
    return this.redis.gqExtend(this.prefix, ...scriptArgv("extend", args, pairs));
  }

  /**
   * The workers whose last heartbeat is within their staleness window (3 renewals, at least 3 s),
   * oldest first, at most 1000 (no cursor). Trims the ones past it, so a killed worker leaves on
   * its own. `startedAt` restarts if a worker was cut off for longer than the window.
   */
  async workers(): Promise<Array<GroupedWorkerInfo>> {
    const args = scriptArgv("workers", { limit: WORKERS_LIMIT });
    return toWorkerInfos(await this.redis.gqWorkers(this.prefix, ...args));
  }

  /** Unlists a worker at once, as `stop` does; `false` = it was not listed. */
  async removeWorker(id: string): Promise<boolean> {
    const args = scriptArgv("removeWorker", { worker: id });
    return (await this.redis.gqRemoveWorker(this.prefix, ...args)) === 1;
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
        historyMinutes: this.historyMinutes,
        ...this.deadCaps,
      }),
    );
  }

  /**
   * Interrupts another connection's blocking wait (the `CLIENT UNBLOCK`). On a `Cluster`, client
   * ids are per node: `node` (`host:port`) names it, else the master serving this queue.
   */
  async unblock(clientId: number, node?: string): Promise<boolean> {
    const target = connectionTo(this.redis, this.wakeKey, node);
    return target !== undefined && (await target.client("UNBLOCK", clientId, "TIMEOUT")) === 1;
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
    return toStats(await this.redis.gqStats(this.prefix));
  }

  /**
   * The per-minute buckets of the counters from `from` to `to` (epoch ms, both minutes included),
   * oldest first, a minute without settles as zeros. Without `from`, the last `retentionMinutes`
   * (7 days without the option); never more than 7 days back nor past now. A reader needs no
   * `history` option: the processes that settle items write the buckets.
   */
  async history(range: GroupedHistoryRange = {}): Promise<Array<GroupedHistoryBucket>> {
    const args = scriptArgv("history", {
      fromMs: rangeArg(range.from, "from"),
      toMs: rangeArg(range.to, "to"),
      span: this.historyMinutes || HISTORY_MAX_MINUTES,
      maxSpan: HISTORY_MAX_MINUTES,
    });
    return toHistory(await this.redis.gqHistory(this.prefix, ...args));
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
   * `add` is idempotent by id, so the two can't both be in the queue. A schedule's run comes back
   * with its `schedule` key, but runs as a plain item: it fires no window.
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

  /**
   * Keeps one run of `item` queued for the next window of `every`; a worker that claims it
   * queues the following one, once per window, so missed windows fire once. The same key and rule
   * keep the pending run (safe to call on every start); another rule replaces it. Returns its time.
   */
  async schedule(key: string, input: GroupedScheduleInput): Promise<number> {
    return this.schedules.schedule(key, input);
  }

  /** Removes the schedule and its pending run; a run whose handler started finishes. `false` = no such schedule. */
  async unschedule(key: string): Promise<boolean> {
    return this.schedules.unschedule(key);
  }

  /** Every schedule, next run first. */
  async listSchedules(): Promise<Array<GroupedScheduleInfo>> {
    return this.schedules.list();
  }

  /**
   * Fires a claimed run's window (sets the schedule's next run) before its handler runs; for a
   * plain item, `run`. `startGroupedWorker` calls it; a consumer of its own must too.
   */
  async startScheduledRun(item: GroupedItem): Promise<GroupedRunStart> {
    return this.schedules.start(item);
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
   * One group's backlog and pause state, against Valkey's clock. Reads at most
   * {@link GROUP_STATS_BUDGET} subgroups, so the cost is bounded however big the group is:
   * measured worst case (50,000 ready subgroups) is ~0.26 ms median and 0.45 ms p99 on
   * Valkey 8 (Docker, Apple M5 Pro). Meant for drilling into a tenant on demand.
   */
  async groupStats(group: string): Promise<GroupStats> {
    return toGroupStats(
      await this.redis.gqGroupStats(
        this.prefix,
        ...scriptArgv("groupStats", { group, budget: GROUP_STATS_BUDGET }),
      ),
    );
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
    return toGroupsWaiting(
      await this.redis.gqGroupsWaiting(this.prefix, ...scriptArgv("groupsWaiting", { n: want })),
    );
  }

  /** The zset that wakes this queue's idle workers (`BZPOPMIN`). */
  get wakeKey(): string {
    return `${this.prefix}wake`;
  }
}
