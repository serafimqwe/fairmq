import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import type { RedisOptions } from "ioredis";
import {
  defineGroupedCommands,
  loadGroupedScripts,
  GroupedQueue,
  startGroupedWorker,
} from "../src/index.js";
import type {
  GroupedItem,
  GroupedLogFields,
  GroupedLogger,
  GroupedRedis,
  GroupedWorkerOptions,
} from "../src/index.js";
import { startTestRedis } from "./redis-container.js";
import type { TestRedis } from "./redis-container.js";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  await Promise.all(cleanups.splice(0).map((cleanup) => cleanup()));
  vi.restoreAllMocks();
});

interface LogLine {
  level: "warn" | "error";
  message: string;
  fields: GroupedLogFields;
}

function recordingLog(): GroupedLogger & { lines: Array<LogLine>; messages(): Array<string> } {
  const lines: Array<LogLine> = [];
  return {
    lines,
    warn: (fields, message) => lines.push({ level: "warn", message, fields }),
    error: (fields, message) => lines.push({ level: "error", message, fields }),
    messages: () => lines.map((l) => l.message),
  };
}

// The outage makes every client emit `error`; unheard, ioredis prints each one.
function client(url: string, opts: RedisOptions = {}): Redis {
  const connection = new Redis(url, opts);
  connection.on("error", () => {});
  return connection;
}

async function waitFor(check: () => void | Promise<void>, timeout = 10_000): Promise<void> {
  await vi.waitFor(check, { timeout, interval: 20 });
}

/** One server per `describe`, with the given flags, and the helpers bound to it. */
function useServer(args: Array<string>) {
  const env = {} as {
    server: TestRedis;
    redis: GroupedRedis;
    queue: (opts?: Partial<GroupedQueue["options"]>) => GroupedQueue;
    start: (
      q: GroupedQueue,
      opts: Partial<GroupedWorkerOptions> & Pick<GroupedWorkerOptions, "handler">,
    ) => {
      worker: ReturnType<typeof startGroupedWorker>;
      log: ReturnType<typeof recordingLog>;
      blocking: Redis;
    };
  };

  beforeAll(async () => {
    env.server = await startTestRedis({ args });
    env.redis = defineGroupedCommands(client(env.server.url));
    await loadGroupedScripts(env.redis);
  }, 120_000);

  afterAll(async () => {
    await env.redis.quit();
    await env.server.stop();
  });

  beforeEach(async () => {
    await env.redis.flushall();
  });

  env.queue = (opts = {}) =>
    new GroupedQueue(env.redis, { name: "o", ordered: true, leaseMs: 2000, ...opts });

  env.start = (q, opts) => {
    const log = recordingLog();
    const blocking = client(env.server.url, { maxRetriesPerRequest: null });
    const worker = startGroupedWorker({
      queue: q,
      blocking,
      concurrency: 1,
      maxAttempts: 5,
      backoffMs: () => 0,
      idleWaitSeconds: 0.5,
      blockingGraceMs: 500,
      log,
      ...opts,
    });
    cleanups.push(async () => {
      await worker.stop();
      await blocking.quit();
    });
    return { worker, log, blocking };
  };

  return env;
}

async function add(q: GroupedQueue, id: string, sub: string) {
  return q.add({ id, group: "g", sub, payload: id });
}

/** Records each run and fails the test if an item starts while a run of it is still going. */
function runLedger() {
  const runs: Array<string> = [];
  const running = new Set<string>();
  const overlaps: Array<string> = [];
  return {
    runs,
    overlaps,
    async track(item: GroupedItem, body: () => Promise<void>): Promise<void> {
      runs.push(`${item.id}#${item.attempts}`);
      if (running.has(item.id)) {
        overlaps.push(item.id);
      }
      running.add(item.id);
      try {
        await body();
      } finally {
        running.delete(item.id);
      }
    },
  };
}

describe("Valkey restart with AOF on", { timeout: 30_000 }, () => {
  const env = useServer(["--appendonly", "yes", "--appendfsync", "everysec", "--save", ""]);

  it("loses nothing: in-flight items finish and an orphan lease comes back through the reap", async () => {
    const q = env.queue();
    await add(q, "orphan", "s0");
    // Claimed by a worker that died: only the reap can return it.
    expect(await env.queue({ leaseMs: 3000 }).claim(1)).toMatchObject([{ id: "orphan" }]);
    for (const [id, sub] of [
      ["a", "s1"],
      ["b", "s2"],
      ["c", "s1"],
      ["d", "s2"],
    ]) {
      await add(q, id, sub);
    }
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const returned: Array<string> = [];
    const ledger = runLedger();
    const { worker, log } = env.start(q, {
      concurrency: 2,
      handler: (item) =>
        ledger.track(item, async () => {
          if (item.attempts === 0 && (item.id === "a" || item.id === "b")) {
            await gate;
            returned.push(item.id);
          }
        }),
    });
    await waitFor(() => expect(worker.active).toBe(2));

    await env.server.restart(async () => {
      release();
      await waitFor(() => expect(returned).toHaveLength(2));
    });

    await waitFor(async () =>
      expect(await q.stats()).toMatchObject({ awaiting: 0, deferred: 0, inflight: 0 }),
    );
    expect(ledger.runs.toSorted()).toEqual(["a#0", "b#0", "c#0", "d#0", "orphan#1"]);
    expect(ledger.overlaps).toEqual([]);
    expect((await q.stats()).counters).toMatchObject({ done: 5, reaped: 1, stale: 0 });
    expect(log.lines.filter((l) => l.level === "error")).toEqual([]);
  });
});

describe("Valkey restart without persistence", { timeout: 30_000 }, () => {
  const env = useServer(["--appendonly", "no", "--save", ""]);

  it("loses every item, and the worker carries on", async () => {
    const q = env.queue();
    await add(q, "running", "s1");
    // Ordered behind "running", and deferred: neither is claimed before the restart.
    await add(q, "waiting", "s1");
    await q.add({ id: "later", group: "g", sub: "s2", payload: "later", delayMs: 60_000 });
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    let returned = false;
    const ledger = runLedger();
    const { worker, log, blocking } = env.start(q, {
      concurrency: 2,
      handler: (item) =>
        ledger.track(item, async () => {
          if (item.id === "running") {
            await gate;
            returned = true;
          }
        }),
    });
    await waitFor(() => expect(worker.active).toBe(1));

    await env.server.restart(async () => {
      release();
      await waitFor(() => expect(returned).toBe(true));
      // The free slot's idle wait outlives its deadline while ioredis is still retrying.
      await waitFor(() =>
        expect(log.messages()).toContain("grouped blocking connection stuck; reconnecting"),
      );
    });

    // The handler that ran through the restart finds its item gone: the ack is stale.
    await waitFor(() =>
      expect(log.messages()).toContain("grouped lease lost; another worker owns the item"),
    );
    expect(await q.has("waiting")).toBe(false);
    expect(await q.has("later")).toBe(false);
    expect(await q.stats()).toMatchObject({ awaiting: 0, deferred: 0, inflight: 0, groups: 0 });

    await waitFor(() => expect(blocking.status).toBe("ready"));
    await add(q, "after", "s1");
    await waitFor(() => expect(ledger.runs).toContain("after#0"));
    expect(ledger.runs).toEqual(["running#0", "after#0"]);
    expect(log.lines.filter((l) => l.level === "error")).toEqual([]);
  });
});

describe("Valkey paused", { timeout: 30_000 }, () => {
  const env = useServer(["--appendonly", "yes", "--appendfsync", "everysec", "--save", ""]);

  /** Runs `x` with its first run held on `gate`, then freezes Valkey for longer than the lease. */
  async function freezeWithXInFlight(concurrency: number) {
    const q = env.queue({ leaseMs: 2000 });
    await add(q, "x", "s1");
    const renew = q.extend.bind(q);
    const extend = vi.spyOn(q, "extend");
    const gates = new Map<number, PromiseWithResolvers<void>>(
      [0, 1].map((attempt) => [attempt, Promise.withResolvers<void>()]),
    );
    const ledger = runLedger();
    const started = env.start(q, {
      concurrency,
      handler: (item) =>
        ledger.track(item, async () => {
          if (item.id === "x") {
            await gates.get(item.attempts)?.promise;
          }
        }),
    });
    await waitFor(() => expect(started.worker.active).toBe(1));
    // Freeze right after a renewal lands, so no renewal sits unanswered across the pause.
    const renewals = extend.mock.settledResults.length;
    await waitFor(() => expect(extend.mock.settledResults.length).toBeGreaterThan(renewals));
    // A renewal that reaches Valkey before the reap revives the expired lease; hold renewals so the reap goes first.
    const reapLanded = Promise.withResolvers<void>();
    extend.mockImplementation(async (leases) => {
      await reapLanded.promise;
      return renew(leases);
    });
    if (concurrency > 1) {
      // Freeze as the free slot's idle wait begins, well before its 500 ms interrupt, so that wait hangs.
      const pop = vi.spyOn(started.blocking, "bzpopmin");
      const waits = pop.mock.calls.length;
      await waitFor(() => expect(pop.mock.calls.length).toBeGreaterThan(waits));
    }
    await env.server.pause();
    try {
      await sleep(q.options.leaseMs + 500);
    } finally {
      await env.server.unpause();
    }
    await waitFor(async () => expect((await q.stats()).counters.reaped).toBe(1));
    reapLanded.resolve();
    const release = (attempt: number) => gates.get(attempt)?.resolve();
    return { q, ledger, release, ...started };
  }

  it("outlives a freeze longer than leaseMs: the lease is reaped and the item runs again", async () => {
    const { q, ledger, release, log } = await freezeWithXInFlight(1);
    await waitFor(() =>
      expect(log.lines).toContainEqual({
        level: "warn",
        message: "grouped lease lost",
        fields: { err: null, itemId: "x", group: "g" },
      }),
    );
    release(0);
    release(1);
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    expect(ledger.runs).toEqual(["x#0", "x#1"]);
    expect(ledger.overlaps).toEqual([]);
    expect((await q.stats()).counters).toMatchObject({ reaped: 1, stale: 1, done: 1 });
    expect(log.lines.filter((l) => l.level === "error")).toEqual([]);
  });

  it("reconnects the idle wait that hung through the freeze", async () => {
    const { q, ledger, release, log, blocking } = await freezeWithXInFlight(2);
    expect(log.messages()).toContain("grouped blocking connection stuck; reconnecting");
    release(0);
    release(1);
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    await waitFor(() => expect(blocking.status).toBe("ready"));
    // Without its blocking connection, every idle wait returns at once and the loop spins.
    const polls = vi.spyOn(q, "poll");
    await sleep(500);
    expect(polls.mock.calls.length).toBeLessThan(10);
    await add(q, "after", "s2");
    await waitFor(() => expect(ledger.runs).toContain("after#0"));
  });

  it("keeps renewing the new lease once the reaped run ends", async () => {
    const { q, ledger, release, worker } = await freezeWithXInFlight(2);
    release(0);
    await waitFor(() => expect(ledger.runs).toEqual(["x#0", "x#1"]));
    expect((await q.stats()).counters.stale).toBe(1);
    expect(worker.active).toBe(1);
    // Past a whole lease: a run whose renewals stopped would be reaped a second time.
    await sleep(q.options.leaseMs + 500);
    expect((await q.stats()).counters.reaped).toBe(1);
    release(1);
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    expect((await q.stats()).counters).toMatchObject({ reaped: 1, stale: 1, done: 1 });
  });

  it("never runs an item twice at once in the same worker", async () => {
    const { q, ledger, release, worker } = await freezeWithXInFlight(2);
    // The free slot claims the reaped item and sends it back while the first run goes on.
    await waitFor(async () => expect((await q.stats()).counters.deferred).toBeGreaterThan(0));
    expect(ledger.runs).toEqual(["x#0"]);
    expect(worker.active).toBe(1);
    release(0);
    release(1);
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    expect(ledger.runs).toEqual(["x#0", "x#1"]);
    expect(ledger.overlaps).toEqual([]);
    expect((await q.stats()).counters).toMatchObject({ reaped: 1, stale: 1, done: 1, retried: 0 });
  });

  // A worker knows only its own runs; across workers, handlers must be idempotent.
  it("still lets another worker run the reaped item alongside the first run", async () => {
    const { q, ledger, release } = await freezeWithXInFlight(1);
    env.start(q, { handler: (item) => ledger.track(item, async () => {}) });
    await waitFor(() => expect(ledger.runs).toEqual(["x#0", "x#1"]));
    expect(ledger.overlaps).toEqual(["x"]);
    release(0);
    await waitFor(async () => expect((await q.stats()).counters.stale).toBe(1));
  });
});

describe("producer while Valkey is down", { timeout: 30_000 }, () => {
  const env = useServer([]);

  it("fails fast with enableOfflineQueue off, and works again once Valkey is back", async () => {
    const producer = defineGroupedCommands(
      client(env.server.url, { enableOfflineQueue: false, maxRetriesPerRequest: 1 }),
    );
    cleanups.push(async () => {
      producer.disconnect();
    });
    const q = new GroupedQueue(producer, { name: "o", ordered: true, leaseMs: 2000 });
    await waitFor(() => expect(producer.status).toBe("ready"));

    await env.server.restart(async () => {
      await waitFor(() => expect(producer.status).not.toBe("ready"));
      const started = Date.now();
      await expect(add(q, "x", "s1")).rejects.toThrow(/enableOfflineQueue/);
      expect(Date.now() - started).toBeLessThan(100);
    });

    await waitFor(() => expect(producer.status).toBe("ready"));
    expect(await add(q, "x", "s1")).toBe(true);
    expect(await q.has("x")).toBe(true);
  });
});
