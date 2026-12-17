import type { Redis } from "ioredis";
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
  /** The owner token of this `claim`: `ack`, `fail` and `extend` require it. */
  token: string;
}

/** What a `poll` returns: the items and how long to wait for the next ready one. */
export interface GroupedPoll {
  items: Array<GroupedItem>;
  /** Ms until the next group is ready; `-1` = nothing in the queue. */
  waitMs: number;
}

/** An in-flight item, as `extend` renews it. */
export interface GroupedLease {
  id: string;
  token: string;
}

/** `done`: finished; `dropped`: gave up for good. Both leave the queue. */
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
}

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

  constructor(
    private readonly redis: GroupedRedis,
    readonly options: GroupedQueueOptions,
  ) {
    this.prefix = `gq:{${options.name}}:`;
    this.orderedFlag = options.ordered ? "1" : "0";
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

  /** Removes the item. `false` = stale token: another worker owns the item; nothing changed. */
  async ack(id: string, token: string, outcome: GroupedOutcome = "done"): Promise<boolean> {
    const args = scriptArgv("ack", { id, token, ordered: this.orderedFlag, outcome });
    return (await this.redis.gqAck(this.prefix, ...args)) === 1;
  }

  /** The `ack` and the `claim` of `max` items in a single round trip. */
  async ackAndPoll(
    id: string,
    token: string,
    max: number,
    outcome: GroupedOutcome = "done",
  ): Promise<GroupedPoll & { acked: boolean }> {
    const [acked, ...rest] = await this.redis.gqAckClaim(
      this.prefix,
      ...scriptArgv("ackClaim", { id, token, outcome, want: max, ...this.claimArgs() }),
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
   * `maxAttempts`: a lease that expires on the last attempt drops the item.
   */
  async reap(max = 100, guardMs = 0, maxAttempts = 0): Promise<number> {
    return this.redis.gqReap(
      this.prefix,
      ...scriptArgv("reap", { ordered: this.orderedFlag, max, guardMs, maxAttempts }),
    );
  }

  /** Interrupts another connection's blocking wait (the `CLIENT UNBLOCK`). */
  async unblock(clientId: number): Promise<boolean> {
    return (await this.redis.client("UNBLOCK", clientId, "TIMEOUT")) === 1;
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
    ] = await this.redis.gqStats(this.prefix);
    return {
      awaiting,
      deferred,
      inflight,
      oldestAwaitingMs: oldest,
      groups,
      counters: { done, dropped, retried, deferred: deferrals, reaped, stale },
    };
  }

  /** The zset that wakes this queue's idle workers (`BZPOPMIN`). */
  get wakeKey(): string {
    return `${this.prefix}wake`;
  }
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
  const [waitMs = -1, ...fields] = flat;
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
      token: String(fields[i + 7]),
    });
  }
  return { items, waitMs: Number(waitMs) };
}
