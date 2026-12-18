import { setTimeout as sleep } from "node:timers/promises";
import { randomUUID } from "node:crypto";
import { hostname } from "node:os";
import { performance } from "node:perf_hooks";
import type { Cluster, Redis } from "ioredis";
import type { GroupedDropInfo } from "./dead-letter.js";
import { isCluster, nodeKey, nodeServing } from "./cluster.js";
import { HEARTBEATS_MISSED } from "./liveness.js";
import type { GroupedItem, GroupedOutcome, GroupedPoll, GroupedQueue } from "./queue.js";

/** What the worker puts in a log line. */
export interface GroupedLogFields {
  /** What the handler or Valkey threw, as it came. */
  err: unknown;
  itemId?: string;
  /** The item's `group`, on every line about an item, to find a failing tenant by query. */
  group?: string;
  attempts?: number;
}

/** The slice of a logger the worker uses; a `pino` fits as is. */
export interface GroupedLogger {
  warn(fields: GroupedLogFields, message: string): void;
  error(fields: GroupedLogFields, message: string): void;
}

/** What `onStart` receives, right before the handler runs. */
export interface GroupedStartEvent {
  item: GroupedItem;
  /** Ms from `readyAt` to the claim, both on Valkey's clock. */
  waitMs: number;
}

/**
 * How an item left the handler: `done` left the queue; `dropped` went to the dead letter set;
 * `retried` (attempt counted) and `deferred` went back; `lost`: another worker or the reaper has it;
 * `skipped`: a schedule's run whose schedule was removed or replaced; the handler did not run.
 */
export type GroupedSettledOutcome =
  | "done"
  | "retried"
  | "deferred"
  | "dropped"
  | "lost"
  | "skipped";

/** What `onSettled` receives, once per handler run, after the item's bookkeeping. */
export interface GroupedSettledEvent {
  item: GroupedItem;
  outcome: GroupedSettledOutcome;
  /** Ms from `readyAt` to the claim, both on Valkey's clock. */
  waitMs: number;
  /** The handler's duration, on the worker's clock. */
  runMs: number;
  /** What the handler threw; else, on `lost`, what Valkey threw, if anything. */
  error?: unknown;
}

/**
 * Synchronous observers of each item. A hook that throws is logged and never changes the
 * item's outcome; `combineHooks` runs several sets.
 */
export interface GroupedWorkerHooks {
  onStart?: (event: GroupedStartEvent) => void;
  onSettled?: (event: GroupedSettledEvent) => void;
}

/** One set of hooks that runs every set in order; one set throwing does not skip the rest. */
export function combineHooks(...sets: Array<GroupedWorkerHooks>): Required<GroupedWorkerHooks> {
  function runAll<E>(call: (set: GroupedWorkerHooks, event: E) => void): (event: E) => void {
    return (event) => {
      const errors: Array<unknown> = [];
      for (const set of sets) {
        try {
          call(set, event);
        } catch (error) {
          errors.push(error);
        }
      }
      if (errors.length === 1) {
        throw errors[0];
      }
      if (errors.length > 1) {
        throw new AggregateError(errors, "several hooks failed");
      }
    };
  }
  return {
    onStart: runAll((set, event) => set.onStart?.(event)),
    onSettled: runAll((set, event) => set.onSettled?.(event)),
  };
}

/**
 * Idle workers wait on `BZPOPMIN` and a local timer cuts the wait with `CLIENT UNBLOCK`:
 * Valkey's blocking timeout moves in ~100 ms steps (`hz 10`).
 */
export interface GroupedWorkerOptions extends GroupedWorkerHooks {
  queue: GroupedQueue;
  /**
   * A dedicated connection with `maxRetriesPerRequest: null`: `BZPOPMIN` holds all of it. A
   * dedicated `Cluster` works too: the worker waits on its link to the queue's node.
   */
  blocking: Redis | Cluster;
  concurrency: number;
  maxAttempts: number;
  backoffMs: (attempts: number) => number;
  handler: (item: GroupedItem) => Promise<void>;
  log: GroupedLogger;
  /** `true` drops the item now, to the dead letter set, without spending the remaining attempts. */
  isTerminal?: (err: Error) => boolean;
  /** Maximum idle wait, in seconds, with nothing marked (default 5). */
  idleWaitSeconds?: number;
  /**
   * Ms past its timeout before a blocking wait counts as stuck and reconnects (default 2000):
   * ioredis resends the command after a drop, and the promise may never settle.
   */
  blockingGraceMs?: number;
  /**
   * How long `stop` waits for in-flight items (default 25000); keep it below the SIGKILL grace.
   * Unfinished items return via `reap` when their lease expires, counting an attempt.
   */
  drainTimeoutMs?: number;
}

const DEFER_BRAND = Symbol.for("fairqueue.GroupedDefer");

/**
 * Thrown by a handler to requeue the item `delayMs` from now without spending an attempt
 * (unless `countAttempt`). `payload` replaces the item's payload, e.g. a multi-step item's step.
 */
export class GroupedDefer extends Error {
  readonly [DEFER_BRAND] = true;

  constructor(
    readonly delayMs: number,
    readonly opts: { countAttempt?: boolean; payload?: string } = {},
  ) {
    super(`deferred ${delayMs}ms`);
  }

  /** Whether `value` is a `GroupedDefer`, from this copy of fairqueue or another. */
  static is(value: unknown): value is GroupedDefer {
    return typeof value === "object" && value !== null && DEFER_BRAND in value;
  }
}

export interface GroupedWorker {
  /** Drains the items in flight, then unlists the worker from `queue.workers()`. */
  stop(): Promise<void>;
  readonly active: number;
  /** The worker's id in `queue.workers()`. */
  readonly id: string;
}

// How long `stop` waits to unlist the worker; past it, the entry ages out on its own.
const UNLIST_TIMEOUT_MS = 2000;

const CLUSTER_RETRY_MS = 100;
const SCHEDULE_RETRY_MS = 5000;

export function startGroupedWorker(opts: GroupedWorkerOptions): GroupedWorker {
  const { queue, log, blocking } = opts;
  let running = true;
  const inFlight = new Map<string, GroupedItem>();
  let slotsPromisedToPoll = 0;
  let slotFreed: (() => void) | null = null;
  const maxIdleMs = (opts.idleWaitSeconds ?? 5) * 1000;
  const graceMs = opts.blockingGraceMs ?? 2000;
  const leaseMs = queue.options.leaseMs;
  const workerId = randomUUID();

  let blockingId: number | null = null;
  let canUnblock = true;
  let waiting = false;
  let latestWaitId = 0;
  // On a cluster, the link to the node serving the queue's slot; it changes on a failover.
  let node: Redis | null = null;
  const refreshId = () => {
    const target = node ?? blocking;
    target
      .client("ID")
      .then((id) => {
        if ((node ?? blocking) === target) {
          blockingId = id;
        }
      })
      .catch(() => {
        blockingId = null;
      });
  };
  const cluster = isCluster(blocking) ? blocking : null;
  if (cluster === null) {
    blocking.on("ready", refreshId);
    if (blocking.status === "ready") {
      refreshId();
    }
  }

  function waitConnection(): Redis | Cluster | undefined {
    if (cluster === null) {
      return blocking;
    }
    const serving = nodeServing(cluster, queue.wakeKey);
    if (serving !== node) {
      node = serving ?? null;
      blockingId = null;
      if (node !== null) {
        refreshId();
      }
    }
    return serving;
  }

  // `CLIENT UNBLOCK` can land before the `BZPOPMIN` it targets and return 0, so retry while the wait stands.
  function interrupt(waitId: number, tries = 0): void {
    if (!waiting || waitId !== latestWaitId || blockingId === null || !canUnblock) {
      return;
    }
    queue
      .unblock(blockingId, node === null ? undefined : nodeKey(node))
      .then((done) => {
        if (!done && tries < 100) {
          setTimeout(() => interrupt(waitId, tries + 1), 2);
        }
      })
      .catch((error: unknown) => {
        // Only the server's refusal is for good; a link dropped in a failover is not.
        if (!(error instanceof Error && /^(ERR|NOPERM) /.test(error.message))) {
          return;
        }
        canUnblock = false;
        log.warn(
          { err: error },
          "CLIENT UNBLOCK refused; idle waits fall back to the server timeout",
        );
      });
  }

  const reapEvery = Math.max(500, Math.floor(leaseMs / 2));
  const reaper = setInterval(() => {
    void (async () => {
      try {
        let reaped: number;
        do {
          reaped = await queue.reap(100, reapEvery, opts.maxAttempts);
        } while (reaped >= 100);
      } catch (error) {
        log.warn({ err: error }, "grouped queue reap failed");
      }
    })();
  }, reapEvery);

  const renewEvery = Math.max(1000, Math.floor(leaseMs / 3));
  const host = hostname();
  // The heartbeat rides on the lease renewal, so a busy worker pays no extra round trip for it.
  function renew(): Promise<void> {
    const beat = {
      workerId,
      ttlMs: renewEvery * HEARTBEATS_MISSED,
      host,
      pid: process.pid,
      concurrency: opts.concurrency,
      busy: inFlight.size,
    };
    return queue
      .extend([...inFlight.values()], beat)
      .then((lostIds) => {
        for (const id of lostIds) {
          log.warn({ err: null, itemId: id, group: inFlight.get(id)?.group }, "grouped lease lost");
        }
      })
      .catch((error: unknown) => log.warn({ err: error }, "grouped lease renewal failed"));
  }
  let renewal = renew();
  const keepAlive = setInterval(() => {
    renewal = renew();
  }, renewEvery);

  function freeSlots(): number {
    return opts.concurrency - inFlight.size - slotsPromisedToPoll;
  }

  function notifySlot(): void {
    const wake = slotFreed;
    slotFreed = null;
    wake?.();
  }

  interface Settled {
    outcome: GroupedSettledOutcome;
    error?: unknown;
    next: Array<GroupedItem>;
  }

  async function settleFailure(item: GroupedItem, error: unknown): Promise<Settled> {
    const tries = item.attempts + 1;
    if (GroupedDefer.is(error)) {
      const countAttempt = error.opts.countAttempt === true;
      if (countAttempt && tries >= opts.maxAttempts) {
        log.error(
          { err: error, itemId: item.id, group: item.group, attempts: tries },
          "grouped item dropped",
        );
        return finish(item, "dropped", error, { reason: "attempts", error });
      }
      const { payload } = error.opts;
      const moved = await queue.fail(
        item.id,
        item.token,
        error.delayMs,
        payload === undefined ? { countAttempt } : { countAttempt, payload },
      );
      if (!moved) {
        log.warn(
          { err: null, itemId: item.id, group: item.group },
          "grouped lease lost before defer",
        );
        return { outcome: "lost", error, next: [] };
      }
      // Matches the counters: a defer that spends an attempt counts as `retried`.
      return { outcome: countAttempt ? "retried" : "deferred", error, next: [] };
    }
    const terminal = error instanceof Error && opts.isTerminal?.(error) === true;
    if (terminal || tries >= opts.maxAttempts) {
      log.error(
        { err: error, itemId: item.id, group: item.group, attempts: tries },
        "grouped item dropped",
      );
      return finish(item, "dropped", error, { reason: terminal ? "terminal" : "attempts", error });
    }
    log.warn(
      { err: error, itemId: item.id, group: item.group, attempts: tries },
      "grouped item will retry",
    );
    const moved = await queue.fail(item.id, item.token, opts.backoffMs(tries), {
      countAttempt: true,
    });
    if (!moved) {
      log.warn(
        { err: null, itemId: item.id, group: item.group },
        "grouped lease lost before retry",
      );
      return { outcome: "lost", error, next: [] };
    }
    return { outcome: "retried", error, next: [] };
  }

  async function finish(
    item: GroupedItem,
    outcome: GroupedOutcome,
    error?: unknown,
    drop?: GroupedDropInfo,
  ): Promise<Settled> {
    const settled = (acked: boolean, next: Array<GroupedItem>): Settled => {
      if (!acked) {
        lost(item);
      }
      return { outcome: acked ? outcome : "lost", error, next };
    };
    if (!running) {
      return settled(await queue.ack(item.id, item.token, outcome, drop), []);
    }
    const extraSlots = Math.max(0, freeSlots());
    slotsPromisedToPoll += extraSlots;
    try {
      const poll = await queue.ackAndPoll(item.id, item.token, extraSlots + 1, outcome, drop);
      return settled(poll.acked, poll.items);
    } finally {
      slotsPromisedToPoll -= extraSlots;
    }
  }

  function lost(item: GroupedItem): void {
    log.warn(
      { err: null, itemId: item.id, group: item.group },
      "grouped lease lost; another worker owns the item",
    );
  }

  function callHook(name: keyof GroupedWorkerHooks, item: GroupedItem, call: () => void): void {
    try {
      // An async hook would leave a rejection unhandled; catch it the same way.
      Promise.resolve<unknown>(call()).catch((error: unknown) => hookFailed(name, item, error));
    } catch (error) {
      hookFailed(name, item, error);
    }
  }

  function hookFailed(name: keyof GroupedWorkerHooks, item: GroupedItem, error: unknown): void {
    log.warn({ err: error, itemId: item.id, group: item.group }, `grouped ${name} hook failed`);
  }

  // A run fires its window before the handler; until then `reap` keeps it, so a failure here only defers.
  async function startScheduled(item: GroupedItem): Promise<Settled | null> {
    try {
      const start = await queue.startScheduledRun(item);
      if (start === "run") {
        return null;
      }
      if (start === "lost") {
        lost(item);
      }
      return { outcome: start, next: [] };
    } catch (error) {
      log.error(
        { err: error, itemId: item.id, group: item.group },
        "grouped schedule run could not start; deferred",
      );
      return settleFailure(item, new GroupedDefer(SCHEDULE_RETRY_MS));
    }
  }

  async function run(item: GroupedItem): Promise<{ error: unknown } | null> {
    try {
      await opts.handler(item);
      return null;
    } catch (error) {
      return { error };
    }
  }

  function launch(item: GroupedItem): void {
    inFlight.set(item.id, item);
    const waitMs = Math.max(0, item.claimedAt - item.readyAt);
    callHook("onStart", item, () => opts.onStart?.({ item, waitMs }));
    const startedAt = performance.now();
    void (async () => {
      let runMs = 0;
      let failure: { error: unknown } | null = null;
      let settled: Settled = { outcome: "lost", next: [] };
      try {
        const unstarted = item.schedule === undefined ? null : await startScheduled(item);
        if (unstarted !== null) {
          settled = unstarted;
        } else {
          failure = await run(item);
          runMs = performance.now() - startedAt;
          settled = failure ? await settleFailure(item, failure.error) : await finish(item, "done");
        }
      } catch (error) {
        log.error(
          { err: error, itemId: item.id, group: item.group },
          "grouped item bookkeeping failed",
        );
        settled = { outcome: "lost", error: failure ? failure.error : error, next: [] };
      } finally {
        // A run whose lease was reaped can end after this worker claimed the item again.
        if (inFlight.get(item.id) === item) {
          inFlight.delete(item.id);
        }
        const { outcome, error, next } = settled;
        callHook("onSettled", item, () =>
          opts.onSettled?.({ item, outcome, waitMs, runMs, error }),
        );
        for (const n of next) {
          launch(n);
        }
        notifySlot();
      }
    })();
  }

  async function idle(ms: number): Promise<void> {
    if (ms <= 0 || !running) {
      return;
    }
    const connection = waitConnection();
    if (connection === undefined) {
      // The slot map names a node that is gone; nothing else would make an idle client refresh it.
      forgetNode();
      await sleep(Math.min(ms, CLUSTER_RETRY_MS));
      return;
    }
    const precise = canUnblock && blockingId !== null;
    const fallbackTimeoutSeconds = precise ? ms / 1000 + 1 : Math.max(ms / 1000, 0.01);
    waiting = true;
    const waitId = ++latestWaitId;
    const pop = connection.bzpopmin(queue.wakeKey, fallbackTimeoutSeconds).catch(async () => {
      // A node that died or lost the slot (MOVED, UNBLOCKED): learn the new owner, then retry.
      if (cluster !== null) {
        forgetNode();
        await sleep(Math.min(ms, CLUSTER_RETRY_MS));
      }
      return null;
    });
    const timer = precise ? setTimeout(() => interrupt(waitId), ms) : undefined;
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    const stuck = new Promise<"stuck">((resolve) => {
      watchdog = setTimeout(() => resolve("stuck"), fallbackTimeoutSeconds * 1000 + graceMs);
    });
    try {
      if ((await Promise.race([pop, stuck])) === "stuck") {
        reconnectBlocking();
      }
    } finally {
      waiting = false;
      clearTimeout(timer);
      clearTimeout(watchdog);
    }
  }

  function forgetNode(): void {
    node = null;
    blockingId = null;
    cluster?.refreshSlotsCache();
  }

  function reconnectBlocking(): void {
    log.warn({ err: null }, "grouped blocking connection stuck; reconnecting");
    blockingId = null;
    if (cluster !== null) {
      // The node link has no retry of its own: closed, it leaves the pool and a slot refresh opens a new one.
      node?.disconnect();
      forgetNode();
      return;
    }
    // Valkey is down and ioredis is already retrying; a `disconnect()` now would stop it for good.
    if (blocking.status === "reconnecting") {
      return;
    }
    // ioredis: `disconnect()` rejects the hung command instead of resending it, and a
    // `connect()` before the close lands is refused, leaving the connection closed for good.
    blocking.once("end", () => {
      // Not awaited: `connect()` never settles while the server is silent.
      blocking.connect().catch((error: unknown) => {
        log.warn({ err: error }, "grouped blocking reconnect failed");
      });
    });
    blocking.disconnect();
  }

  // After the last heartbeat lands: one still on its way would list the worker again.
  async function unlist(lastBeat: Promise<void>): Promise<void> {
    const removal = lastBeat
      .then(() => queue.removeWorker(workerId))
      .catch((error: unknown) => {
        log.warn({ err: error }, "grouped worker unlist failed");
      });
    // Unref'd: a removal stuck on a dead Valkey must not keep the process alive.
    await Promise.race([removal, sleep(UNLIST_TIMEOUT_MS, undefined, { ref: false })]);
  }

  const loop = (async () => {
    while (running) {
      const free = freeSlots();
      if (free <= 0) {
        await new Promise<void>((resolve) => {
          slotFreed = resolve;
        });
        continue;
      }
      let poll: GroupedPoll;
      slotsPromisedToPoll += free;
      try {
        poll = await queue.poll(free, workerId);
      } catch (error) {
        log.warn({ err: error }, "grouped queue claim failed");
        await sleep(500);
        continue;
      } finally {
        slotsPromisedToPoll -= free;
      }
      for (const item of poll.items) {
        launch(item);
      }
      if (poll.items.length < free) {
        await idle(poll.waitMs < 0 ? maxIdleMs : Math.min(poll.waitMs, maxIdleMs));
      }
    }
  })();

  return {
    get active() {
      return inFlight.size;
    },
    id: workerId,
    async stop() {
      running = false;
      clearInterval(reaper);
      blocking.off("ready", refreshId);
      interrupt(latestWaitId);
      notifySlot();
      await loop;
      const deadline = Date.now() + (opts.drainTimeoutMs ?? 25_000);
      while (inFlight.size > 0 && Date.now() < deadline) {
        await sleep(50);
      }
      clearInterval(keepAlive);
      await unlist(renewal);
    },
  };
}
