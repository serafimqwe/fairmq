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
 * Idle workers wait on `BZPOPMIN` and a local timer cuts the wait with `CLIENT UNBLOCK`:
 * Valkey's blocking timeout moves in ~100 ms steps (`hz 10`).
 */
export interface GroupedWorkerOptions {
  queue: GroupedQueue;
  /** A dedicated connection with `maxRetriesPerRequest: null`: `BZPOPMIN` holds all of it. */
  blocking: Redis;
  concurrency: number;
  maxAttempts: number;
  backoffMs: (attempts: number) => number;
  handler: (item: GroupedItem) => Promise<void>;
  log: GroupedLogger;
  /** `true` drops the item now, without spending the remaining attempts. */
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
  stop(): Promise<void>;
  readonly active: number;
}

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

  // `CLIENT UNBLOCK` can land before the `BZPOPMIN` it targets and return 0, so retry while the wait stands.
  function interrupt(waitId: number, tries = 0): void {
    if (!waiting || waitId !== latestWaitId || blockingId === null || !canUnblock) {
      return;
    }
    queue
      .unblock(blockingId)
      .then((done) => {
        if (!done && tries < 100) {
          setTimeout(() => interrupt(waitId, tries + 1), 2);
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

  const keepAlive = setInterval(
    () => {
      if (inFlight.size === 0) {
        return;
      }
      queue
        .extend([...inFlight.values()])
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
    return opts.concurrency - inFlight.size - slotsPromisedToPoll;
  }

  function notifySlot(): void {
    const wake = slotFreed;
    slotFreed = null;
    wake?.();
  }

  async function settle(item: GroupedItem): Promise<GroupedOutcome | "requeued"> {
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
        return "requeued";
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
      return "requeued";
    }
  }

  async function finish(item: GroupedItem, outcome: GroupedOutcome): Promise<Array<GroupedItem>> {
    if (!running) {
      if (!(await queue.ack(item.id, item.token, outcome))) {
        lost(item);
      }
      return [];
    }
    const extraSlots = Math.max(0, freeSlots());
    slotsPromisedToPoll += extraSlots;
    try {
      const poll = await queue.ackAndPoll(item.id, item.token, extraSlots + 1, outcome);
      if (!poll.acked) {
        lost(item);
      }
      return poll.items;
    } finally {
      slotsPromisedToPoll -= extraSlots;
    }
  }

  function lost(item: GroupedItem): void {
    log.warn({ err: null, itemId: item.id }, "grouped lease lost; another worker owns the item");
  }

  function launch(item: GroupedItem): void {
    inFlight.set(item.id, item);
    void (async () => {
      let next: Array<GroupedItem> = [];
      try {
        const outcome = await settle(item);
        if (outcome !== "requeued") {
          next = await finish(item, outcome);
        }
      } catch (error) {
        log.error({ err: error, itemId: item.id }, "grouped item bookkeeping failed");
      } finally {
        inFlight.delete(item.id);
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
    const precise = canUnblock && blockingId !== null;
    const fallbackTimeoutSeconds = precise ? ms / 1000 + 1 : Math.max(ms / 1000, 0.01);
    waiting = true;
    const waitId = ++latestWaitId;
    const pop = blocking.bzpopmin(queue.wakeKey, fallbackTimeoutSeconds).catch(() => null);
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

  function reconnectBlocking(): void {
    log.warn({ err: null }, "grouped blocking connection stuck; reconnecting");
    blockingId = null;
    // ioredis: `disconnect()` rejects the hung command instead of resending it, and
    // `connect()` is not awaited because it never settles while the server is silent.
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
    },
  };
}
