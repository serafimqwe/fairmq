import { setTimeout as sleep } from "node:timers/promises";
import { randomUUID } from "node:crypto";
import type { Redis } from "ioredis";
import type { GroupedItem, GroupedOutcome, GroupedPoll, GroupedQueue } from "./queue.js";

/** What the worker puts in a log line. */
export interface GroupedLogFields {
  /** What the handler or Valkey threw, as it came. */
  err: unknown;
  itemId?: string;
  attempts?: number;
}

/** The slice of a logger the worker uses; a `pino` fits as is. */
export interface GroupedLogger {
  warn(fields: GroupedLogFields, message: string): void;
  error(fields: GroupedLogFields, message: string): void;
}

/**
 * The worker loop of a grouped queue: logical slots per process, pull `claim`
 * of as many as are free, lease renewed while the item runs.
 *
 * When idle, it waits on `BZPOPMIN` of the queue's `wake` zset, which `add`,
 * `ack` and `reap` mark when there is work. The wait time comes from the
 * empty `claim` itself (ms until the next group is ready: deferred item,
 * bucket token), and a LOCAL timer enforces it by interrupting the wait with
 * `CLIENT UNBLOCK`: Valkey's blocking timeout moves in steps of ~100 ms
 * (`hz 10`), so a 10 ms timeout would wait 100.
 *
 * An item that finishes gives back its slot and takes the next one in the
 * same round trip (`ackAndPoll`). The leases of all in-flight items are
 * renewed together, by a single timer.
 */
export interface GroupedWorkerOptions {
  queue: GroupedQueue;
  /**
   * A dedicated BLOCKING connection, with `maxRetriesPerRequest: null`: the
   * `BZPOPMIN` holds the whole connection. The worker reconnects it if it hangs.
   */
  blocking: Redis;
  concurrency: number;
  maxAttempts: number;
  backoffMs: (attempts: number) => number;
  handler: (item: GroupedItem) => Promise<void>;
  log: GroupedLogger;
  /**
   * The error with which the handler gives up for good, without spending the
   * remaining attempts. Whoever already has a type for this (bullmq's
   * `UnrecoverableError`) recognizes it here, and the handler stays the same
   * on both transports.
   */
  isTerminal?: (err: Error) => boolean;
  /** Maximum idle wait, in seconds, with nothing marked (default 5). */
  idleWaitSeconds?: number;
  /**
   * How far past its timeout the blocking wait may run before the worker
   * deems the connection stuck and reconnects it (default 2000). ioredis, with
   * `maxRetriesPerRequest: null`, resends the command after a drop and the
   * promise may never settle — the same hole BullMQ guards against.
   */
  blockingGraceMs?: number;
  /**
   * How long `stop` waits for in-flight items to finish (default 25000). Keep
   * it below the grace the orchestrator gives between SIGTERM and SIGKILL (30 s
   * on Kubernetes): what does not finish in time goes back to the queue via
   * `reap` when the lease expires, counting an attempt.
   */
  drainTimeoutMs?: number;
}

const DEFER_BRAND = Symbol.for("fairqueue.GroupedDefer");

/**
 * Return the item to the queue `delayMs` from now: the handler throws this.
 * Without `countAttempt` it is a deferral (spends no attempt); with it, a retry
 * the handler itself decided on. `payload` replaces what the item carries — it
 * is how a multi-step item keeps the step where it stopped.
 */
export class GroupedDefer extends Error {
  /** A global symbol, so the check holds across two installed copies of fairqueue. */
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
  stop(): Promise<void>;
  readonly active: number;
}

export function startGroupedWorker(opts: GroupedWorkerOptions): GroupedWorker {
  const { queue, log, blocking } = opts;
  let running = true;
  /** Items running now, by id: the lease timer renews them all. */
  const held = new Map<string, GroupedItem>();
  /** Slots promised to a `poll` that has not returned yet. */
  let reserved = 0;
  let slotFreed: (() => void) | null = null;
  const maxIdleMs = (opts.idleWaitSeconds ?? 5) * 1000;
  const graceMs = opts.blockingGraceMs ?? 2000;
  const leaseMs = queue.options.leaseMs;
  const workerId = randomUUID();

  // The blocking connection's id, for `CLIENT UNBLOCK`; changes on each reconnect.
  let blockingId: number | null = null;
  let canUnblock = true;
  let waiting = false;
  /** Counts the waits, so a late `UNBLOCK` does not cut the next one. */
  let waitSeq = 0;
  const refreshId = () => {
    blocking
      .client("ID")
      .then((id) => {
        blockingId = id;
      })
      .catch(() => {
        blockingId = null;
      });
  };
  blocking.on("ready", refreshId);
  if (blocking.status === "ready") {
    refreshId();
  }

  /**
   * Cuts wait `seq`. The `UNBLOCK` goes over another connection and may arrive
   * before the `BZPOPMIN` it should cut: then it returns 0, and the worker
   * would sleep until the safety net. So it repeats, every 2 ms, while that
   * same wait is still standing.
   */
  function interrupt(seq: number, tries = 0): void {
    if (!waiting || seq !== waitSeq || blockingId === null || !canUnblock) {
      return;
    }
    queue
      .unblock(blockingId)
      .then((done) => {
        if (!done && tries < 100) {
          setTimeout(() => interrupt(seq, tries + 1), 2);
        }
      })
      .catch((error: unknown) => {
        canUnblock = false;
        log.warn(
          { err: error },
          "CLIENT UNBLOCK refused; idle waits fall back to the server timeout",
        );
      });
  }

  // One `reap` per interval across all workers: the lock lives in Valkey.
  // It drops the item whose lease expires on the last attempt (`maxAttempts`).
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

  // One renewal for all in-flight items, in a single round trip.
  const keepAlive = setInterval(
    () => {
      if (held.size === 0) {
        return;
      }
      queue
        .extend([...held.values()])
        .then((lostIds) => {
          for (const id of lostIds) {
            log.warn({ err: null, itemId: id }, "grouped lease lost");
          }
        })
        .catch((error: unknown) => log.warn({ err: error }, "grouped lease renewal failed"));
    },
    Math.max(1000, Math.floor(leaseMs / 3)),
  );

  function freeSlots(): number {
    return opts.concurrency - held.size - reserved;
  }

  function notifySlot(): void {
    const wake = slotFreed;
    slotFreed = null;
    wake?.();
  }

  /** Runs the handler and says how the item leaves: `done`, `dropped` or back to the queue. */
  async function settle(item: GroupedItem): Promise<GroupedOutcome | null> {
    try {
      await opts.handler(item);
      return "done";
    } catch (error) {
      const tries = item.attempts + 1;
      if (GroupedDefer.is(error)) {
        const countAttempt = error.opts.countAttempt === true;
        if (countAttempt && tries >= opts.maxAttempts) {
          log.error({ err: error, itemId: item.id, attempts: tries }, "grouped item dropped");
          return "dropped";
        }
        const { payload } = error.opts;
        const moved = await queue.fail(
          item.id,
          item.token,
          error.delayMs,
          payload === undefined ? { countAttempt } : { countAttempt, payload },
        );
        if (!moved) {
          log.warn({ err: null, itemId: item.id }, "grouped lease lost before defer");
        }
        return null;
      }
      const terminal = error instanceof Error && opts.isTerminal?.(error) === true;
      if (terminal || tries >= opts.maxAttempts) {
        log.error({ err: error, itemId: item.id, attempts: tries }, "grouped item dropped");
        return "dropped";
      }
      log.warn({ err: error, itemId: item.id, attempts: tries }, "grouped item will retry");
      const moved = await queue.fail(item.id, item.token, opts.backoffMs(tries), {
        countAttempt: true,
      });
      if (!moved) {
        log.warn({ err: null, itemId: item.id }, "grouped lease lost before retry");
      }
      return null;
    }
  }

  /** Finishes the item; if still running, takes what fits in the slot in the same round trip. */
  async function finish(item: GroupedItem, outcome: GroupedOutcome): Promise<Array<GroupedItem>> {
    if (!running) {
      if (!(await queue.ack(item.id, item.token, outcome))) {
        lost(item);
      }
      return [];
    }
    // This item's slot plus the ones free now, promised until the reply returns.
    const extra = Math.max(0, freeSlots());
    reserved += extra;
    try {
      const poll = await queue.ackAndPoll(item.id, item.token, extra + 1, outcome);
      if (!poll.acked) {
        lost(item);
      }
      return poll.items;
    } finally {
      reserved -= extra;
    }
  }

  function lost(item: GroupedItem): void {
    log.warn({ err: null, itemId: item.id }, "grouped lease lost; another worker owns the item");
  }

  function launch(item: GroupedItem): void {
    held.set(item.id, item);
    void (async () => {
      let next: Array<GroupedItem> = [];
      try {
        const outcome = await settle(item);
        if (outcome !== null) {
          next = await finish(item, outcome);
        }
      } catch (error) {
        log.error({ err: error, itemId: item.id }, "grouped item bookkeeping failed");
      } finally {
        held.delete(item.id);
        for (const n of next) {
          launch(n);
        }
        notifySlot();
      }
    })();
  }

  /** Waits up to `ms`, or until someone marks `wake`, or until `stop`. */
  async function idle(ms: number): Promise<void> {
    if (ms <= 0 || !running) {
      return;
    }
    const precise = canUnblock && blockingId !== null;
    // With the local timer, the server timeout is only the safety net.
    const serverSeconds = precise ? ms / 1000 + 1 : Math.max(ms / 1000, 0.01);
    waiting = true;
    const seq = ++waitSeq;
    const pop = blocking.bzpopmin(queue.wakeKey, serverSeconds).catch(() => null);
    const timer = precise ? setTimeout(() => interrupt(seq), ms) : undefined;
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    const stuck = new Promise<"stuck">((resolve) => {
      watchdog = setTimeout(() => resolve("stuck"), serverSeconds * 1000 + graceMs);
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

  function reconnectBlocking(): void {
    log.warn({ err: null }, "grouped blocking connection stuck; reconnecting");
    blockingId = null;
    // `disconnect()` without reconnect rejects the hanging command instead of
    // resending it; `connect()` starts a clean connection. No `await`: if the
    // server stays silent, `connect()` does not return either, and the loop
    // must not get stuck on it — the next wait falls to the watchdog again.
    blocking.disconnect();
    blocking.connect().catch((error: unknown) => {
      log.warn({ err: error }, "grouped blocking reconnect failed");
    });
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
      reserved += free;
      try {
        poll = await queue.poll(free, workerId);
      } catch (error) {
        log.warn({ err: error }, "grouped queue claim failed");
        await sleep(500);
        continue;
      } finally {
        reserved -= free;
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
      return held.size;
    },
    async stop() {
      running = false;
      clearInterval(reaper);
      blocking.off("ready", refreshId);
      interrupt(waitSeq);
      notifySlot();
      await loop;
      const deadline = Date.now() + (opts.drainTimeoutMs ?? 25_000);
      while (held.size > 0 && Date.now() < deadline) {
        await sleep(50);
      }
      clearInterval(keepAlive);
    },
  };
}
