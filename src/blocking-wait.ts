import { setTimeout as sleep } from "node:timers/promises";
import { performance } from "node:perf_hooks";
import type { Cluster, Redis } from "ioredis";
import { isCluster, nodeKey, nodeServing } from "./cluster.js";
import type { GroupedQueue } from "./queue.js";
import type { GroupedLogger } from "./worker.js";

const CLUSTER_RETRY_MS = 100;

export interface BlockingWaitOptions {
  queue: GroupedQueue;
  blocking: Redis | Cluster;
  log: GroupedLogger;
  /** Ms past its timeout before a wait counts as stuck and the connection reconnects. */
  graceMs: number;
}

/** An idle worker's wait on the queue's wake key, cut short by an add or by `stop`. */
export interface BlockingWait {
  /** Waits up to `ms`, or less when the queue wakes it. */
  wait(ms: number): Promise<void>;
  /** Ends the wait in progress at once; later waits return right away. */
  stop(): void;
}

/**
 * `BZPOPMIN` on the wake key, cut by a local timer with `CLIENT UNBLOCK`: Valkey's blocking
 * timeout moves in ~100 ms steps (`hz 10`).
 */
export function createBlockingWait(opts: BlockingWaitOptions): BlockingWait {
  const { queue, blocking, log, graceMs } = opts;
  let stopped = false;
  const { promise: stopping, resolve: markStopping } = Promise.withResolvers<void>();
  let blockingId: number | null = null;
  let canUnblock = true;
  let waiting = false;
  let latestWaitId = 0;
  // On a cluster, the link to the node serving the queue's slot; it changes on a failover.
  let node: Redis | null = null;
  let idRequest: Promise<void> | null = null;

  function refreshId(): Promise<void> {
    const target = node ?? blocking;
    const request = target
      .client("ID")
      .then((id) => {
        if ((node ?? blocking) === target) {
          blockingId = id;
        }
      })
      .catch(() => {
        blockingId = null;
      })
      .finally(() => {
        if (idRequest === request) {
          idRequest = null;
        }
      });
    idRequest = request;
    return request;
  }
  const onReady = () => void refreshId();
  const cluster = isCluster(blocking) ? blocking : null;
  if (cluster === null) {
    blocking.on("ready", onReady);
    if (blocking.status === "ready") {
      onReady();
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
        onReady();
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

  // A `BZPOPMIN` sent before the id is known can't be cut short; ioredis sends `ready`'s `CLIENT ID` after it.
  async function waitBlockingId(ms: number): Promise<number> {
    if (!canUnblock || blockingId !== null) {
      return ms;
    }
    const startedAt = performance.now();
    const timeout = new AbortController();
    const elapsed = sleep(ms, undefined, { signal: timeout.signal }).catch(() => {});
    await Promise.race([idRequest ?? refreshId(), stopping, elapsed]);
    timeout.abort();
    return ms - (performance.now() - startedAt);
  }

  async function wait(ms: number): Promise<void> {
    if (ms <= 0 || stopped) {
      return;
    }
    const connection = waitConnection();
    if (connection === undefined) {
      // The slot map names a node that is gone; nothing else would make an idle client refresh it.
      forgetNode();
      await sleep(Math.min(ms, CLUSTER_RETRY_MS));
      return;
    }
    const waitMs = await waitBlockingId(ms);
    if (waitMs <= 0 || stopped) {
      return;
    }
    const precise = canUnblock && blockingId !== null;
    const fallbackTimeoutSeconds = precise ? waitMs / 1000 + 1 : Math.max(waitMs / 1000, 0.01);
    waiting = true;
    const waitId = ++latestWaitId;
    const pop = connection.bzpopmin(queue.wakeKey, fallbackTimeoutSeconds).catch(async () => {
      // A node that died or lost the slot (MOVED, UNBLOCKED): learn the new owner, then retry.
      if (cluster !== null) {
        forgetNode();
        await sleep(Math.min(waitMs, CLUSTER_RETRY_MS));
      }
      return null;
    });
    const timer = precise ? setTimeout(() => interrupt(waitId), waitMs) : undefined;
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

  return {
    wait,
    stop() {
      stopped = true;
      markStopping();
      blocking.off("ready", onReady);
      interrupt(latestWaitId);
    },
  };
}
