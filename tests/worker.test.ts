import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import {
  combineHooks,
  defineGroupedCommands,
  loadGroupedScripts,
  GroupedDefer,
  GroupedQueue,
  startGroupedWorker,
} from "../src/index.js";
import type {
  GroupedItem,
  GroupedLogFields,
  GroupedLogger,
  GroupedSettledEvent,
  GroupedStartEvent,
  GroupedWorkerOptions,
} from "../src/index.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let url: string;
let redis: ReturnType<typeof defineGroupedCommands>;
const cleanups: Array<() => Promise<void>> = [];

beforeAll(async () => {
  ({ url, stop } = await startTestRedis());
  redis = defineGroupedCommands(new Redis(url));
  await loadGroupedScripts(redis);
}, 120_000);

afterAll(async () => {
  await redis.quit();
  await stop();
});

beforeEach(async () => {
  await redis.flushall();
});

afterEach(async () => {
  await Promise.all(cleanups.splice(0).map((cleanup) => cleanup()));
  vi.restoreAllMocks();
});

function queue(opts: Partial<GroupedQueue["options"]> = {}): GroupedQueue {
  return new GroupedQueue(redis, { name: "w", ordered: true, leaseMs: 5000, ...opts });
}

async function add(q: GroupedQueue, id: string, delayMs = 0) {
  return q.add({ id, group: "g", sub: "s", payload: id, delayMs });
}

interface LogLine {
  level: "warn" | "error";
  message: string;
  fields: GroupedLogFields;
}

function recordingLog(): GroupedLogger & {
  lines: Array<LogLine>;
  messages(): Array<string>;
  fieldsOf(message: string): GroupedLogFields | undefined;
  debugs: Array<string>;
} {
  const lines: Array<LogLine> = [];
  const debugs: Array<string> = [];
  return {
    lines,
    debugs,
    debug: (_fields, message) => debugs.push(message),
    warn: (fields, message) => lines.push({ level: "warn", message, fields }),
    error: (fields, message) => lines.push({ level: "error", message, fields }),
    messages: () => lines.map((l) => l.message),
    fieldsOf: (message) => lines.find((l) => l.message === message)?.fields,
  };
}

function start(
  q: GroupedQueue,
  opts: Partial<GroupedWorkerOptions> & Pick<GroupedWorkerOptions, "handler">,
) {
  const log = recordingLog();
  const blocking = new Redis(url, { maxRetriesPerRequest: null });
  const worker = startGroupedWorker({
    queue: q,
    blocking,
    concurrency: 1,
    maxAttempts: 3,
    backoffMs: () => 0,
    log,
    ...opts,
  });
  let stopped = false;
  const stopWorker = async () => {
    if (stopped) {
      return;
    }
    stopped = true;
    await worker.stop();
    await blocking.quit();
  };
  cleanups.push(stopWorker);
  return { worker, log, stop: stopWorker };
}

async function waitFor(check: () => void | Promise<void>, timeout = 3000): Promise<void> {
  await vi.waitFor(check, { timeout, interval: 10 });
}

// The thief's long lease keeps the worker's own reaper from handing the item back.
async function steal(q: GroupedQueue): Promise<GroupedItem> {
  await sleep(q.options.leaseMs + 30);
  expect(await q.reap()).toBe(1);
  const [stolen] = await queue({ leaseMs: 60_000 }).claim(1);
  expect(stolen?.id).toBe("x");
  return stolen;
}

describe("worker retry and drop", () => {
  it("retries a thrown error after backoffMs, counting the attempt", async () => {
    const q = queue();
    await add(q, "x");
    const backoffMs = vi.fn(() => 0);
    const attempts: Array<number> = [];
    const { log } = start(q, {
      backoffMs,
      handler: async (item) => {
        attempts.push(item.attempts);
        if (item.attempts === 0) {
          throw new Error("boom");
        }
      },
    });
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    expect(attempts).toEqual([0, 1]);
    expect(backoffMs).toHaveBeenCalledExactlyOnceWith(1);
    expect(log.lines).toContainEqual({
      level: "warn",
      message: "grouped item will retry",
      fields: expect.objectContaining({ itemId: "x", group: "g", attempts: 1 }),
    });
    expect((await q.stats()).counters).toMatchObject({ retried: 1, done: 1, dropped: 0 });
  });

  it("drops a terminal error on the first failure", async () => {
    const invalidRecipient = new Error("no such number");
    const q = queue();
    await add(q, "x");
    let runs = 0;
    const { log } = start(q, {
      isTerminal: (err) => err === invalidRecipient,
      handler: async () => {
        runs += 1;
        throw invalidRecipient;
      },
    });
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    expect(runs).toBe(1);
    expect(log.messages()).toEqual(["grouped item dropped"]);
    expect(log.fieldsOf("grouped item dropped")).toMatchObject({ itemId: "x", group: "g" });
    expect((await q.stats()).counters).toMatchObject({ retried: 0, dropped: 1 });
  });

  it("drops the item once maxAttempts is spent", async () => {
    const q = queue();
    await add(q, "x");
    const attempts: Array<number> = [];
    const { log } = start(q, {
      maxAttempts: 2,
      handler: async (item) => {
        attempts.push(item.attempts);
        throw new Error("boom");
      },
    });
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    expect(attempts).toEqual([0, 1]);
    expect(log.messages()).toEqual(["grouped item will retry", "grouped item dropped"]);
    expect(log.fieldsOf("grouped item dropped")).toMatchObject({ itemId: "x", group: "g" });
    expect((await q.stats()).counters).toMatchObject({ retried: 1, dropped: 1 });
  });

  it("drops a defer that counts its attempt once maxAttempts is spent", async () => {
    const q = queue();
    await add(q, "x");
    const attempts: Array<number> = [];
    const { log } = start(q, {
      maxAttempts: 2,
      handler: async (item) => {
        attempts.push(item.attempts);
        throw new GroupedDefer(0, { countAttempt: true });
      },
    });
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    expect(attempts).toEqual([0, 1]);
    expect(log.messages()).toEqual(["grouped item dropped"]);
    expect(log.fieldsOf("grouped item dropped")).toMatchObject({ itemId: "x", group: "g" });
    expect((await q.stats()).counters).toMatchObject({ retried: 1, dropped: 1 });
  });
});

describe("worker that loses its lease mid-flight", () => {
  it("does not ack an item another worker owns", async () => {
    const q = queue({ leaseMs: 50 });
    await add(q, "x");
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const { worker, log } = start(q, { handler: () => gate });
    await waitFor(() => expect(worker.active).toBe(1));
    const stolen = await steal(q);

    await waitFor(() =>
      expect(log.lines).toContainEqual({
        level: "warn",
        message: "grouped lease lost",
        fields: { err: null, itemId: "x", group: "g" },
      }),
    );
    release();
    await waitFor(() =>
      expect(log.fieldsOf("grouped lease lost; another worker owns the item")).toMatchObject({
        itemId: "x",
        group: "g",
      }),
    );
    expect(await q.ack(stolen.id, stolen.token)).toBe(true);
    expect((await q.stats()).counters).toMatchObject({ done: 1, reaped: 1 });
  });

  it("does not ack an item another worker owns while stopping", async () => {
    const q = queue({ leaseMs: 50 });
    await add(q, "x");
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const { worker, log, stop: stopWorker } = start(q, { handler: () => gate });
    await waitFor(() => expect(worker.active).toBe(1));
    const stopped = stopWorker();
    const stolen = await steal(q);
    release();
    await stopped;
    expect(log.messages()).toContain("grouped lease lost; another worker owns the item");
    expect(await q.ack(stolen.id, stolen.token)).toBe(true);
  });

  it.each([
    ["retry", new Error("boom"), "grouped lease lost before retry"],
    ["defer", new GroupedDefer(0), "grouped lease lost before defer"],
  ])("leaves the item to its new owner on %s", async (_, thrown, message) => {
    const q = queue({ leaseMs: 50 });
    await add(q, "x");
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const { worker, log } = start(q, {
      handler: async () => {
        await gate;
        throw thrown;
      },
    });
    await waitFor(() => expect(worker.active).toBe(1));
    const stolen = await steal(q);
    release();
    await waitFor(() => expect(log.fieldsOf(message)).toMatchObject({ itemId: "x", group: "g" }));
    expect(await q.ack(stolen.id, stolen.token)).toBe(true);
    expect((await q.stats()).counters).toMatchObject({ retried: 0, deferred: 0, done: 1 });
  });
});

describe("worker stop", () => {
  // Without the fix the first idle wait can't be cut short and runs its full 30 s.
  it("returns promptly when called right after start", { timeout: 60_000 }, async () => {
    const q = queue({ ordered: false });
    const waits: Array<() => Promise<void>> = [
      ...[0, 1, 2, 5, 10, 20, 50].map((ms) => async () => {
        await sleep(ms);
      }),
      () => waitFor(async () => expect(await q.workers()).toHaveLength(1)),
    ];
    for (const wait of [...waits, ...waits]) {
      const { stop: stopWorker } = start(q, { idleWaitSeconds: 30, handler: async () => {} });
      await wait();
      const startedAt = Date.now();
      await stopWorker();
      expect(Date.now() - startedAt).toBeLessThan(5000);
    }
  });
});

/** Starts `x` (plain, or a schedule's run) held on a gate, then expires and reaps its lease. */
async function reapWhileRunning(q: GroupedQueue, scheduled: boolean, beforeReap = () => {}) {
  let id = "x";
  if (scheduled) {
    // Later windows run too; only the first run is tracked.
    const at = await q.schedule("tick", {
      every: { ms: 1000 },
      item: { group: "g", payload: "" },
    });
    id = `tick:${at}`;
  } else {
    await add(q, id);
  }
  // No renewals: the test expires the lease by hand.
  vi.spyOn(q, "extend").mockResolvedValue([]);
  const windows = vi.spyOn(q, "startScheduledRun");
  const { promise: gate, resolve: release } = Promise.withResolvers<void>();
  const running = new Set<string>();
  const runs: Array<number> = [];
  const runAt: Array<number> = [];
  const overlaps: Array<string> = [];
  const settled: Array<GroupedSettledEvent["outcome"]> = [];
  const started: Array<number> = [];
  const w = start(q, {
    concurrency: 2,
    idleWaitSeconds: 0.2,
    // A failed test leaves the first run held; don't wait 25 s for it.
    drainTimeoutMs: 1000,
    onStart: ({ item }) => {
      if (item.id === id) {
        started.push(item.attempts);
      }
    },
    onSettled: ({ item, outcome }) => {
      if (item.id === id) {
        settled.push(outcome);
      }
    },
    handler: async (item) => {
      if (item.id !== id) {
        return;
      }
      runs.push(item.attempts);
      runAt.push(performance.now());
      if (running.has(item.id)) {
        overlaps.push(item.id);
      }
      running.add(item.id);
      try {
        await (item.attempts === 0 ? gate : undefined);
      } finally {
        running.delete(item.id);
      }
    },
  });
  await waitFor(() => expect(running.size).toBe(1));
  beforeReap();
  await redis.zadd(`${q.prefix}inflight`, 0, id);
  // The worker's own reaper may get there first.
  await waitFor(async () => {
    await q.reap();
    expect((await q.stats()).counters.reaped).toBeGreaterThan(0);
  });
  const windowsOf = () => windows.mock.calls.filter(([item]) => item.id === id).length;
  return { ...w, id, release, runs, runAt, overlaps, settled, started, windowsOf };
}

describe("worker whose run outlives its lease", () => {
  it.each([
    ["an item", false],
    ["a schedule's run", true],
  ])("sends %s claimed again back until its first run ends", async (_, scheduled) => {
    const q = queue({ leaseMs: 2000 });
    const r = await reapWhileRunning(q, scheduled);
    await waitFor(async () => expect((await q.stats()).counters.deferred).toBeGreaterThan(1));
    // The deferred claims fire no hook, run no handler and open no schedule window.
    expect(r.runs).toEqual([0]);
    expect(r.started).toEqual([0]);
    expect(r.settled).toEqual([]);
    expect(r.windowsOf()).toBe(scheduled ? 1 : 0);
    expect(r.worker.active).toBe(1);
    expect(r.log.debugs).toEqual([
      "grouped item claimed while still running here; putting it back until that run ends",
    ]);

    r.release();
    // One onStart and one onSettled per handler run; the stale first run ends `lost`.
    await waitFor(() => expect(r.settled).toEqual(["lost", "done"]));
    expect(r.runs).toEqual([0, 1]);
    expect(r.started).toEqual([0, 1]);
    expect(r.overlaps).toEqual([]);
    expect(r.windowsOf()).toBe(scheduled ? 2 : 0);
    expect(await q.has(r.id)).toBe(false);
    expect((await q.stats()).counters).toMatchObject({ reaped: 1, retried: 0 });
  });

  it.each([
    ["fails", "grouped duplicate defer failed"],
    ["finds its lease lost", "grouped lease lost; another worker owns the item"],
  ])("logs a put-back that %s and still runs the item once", async (how, message) => {
    const q = queue({ leaseMs: 1000 });
    const r = await reapWhileRunning(q, false, () => {
      const fail = vi.spyOn(q, "fail");
      if (how === "fails") {
        fail.mockRejectedValueOnce(new Error("connection lost"));
      } else {
        fail.mockResolvedValueOnce(false);
      }
    });
    await waitFor(() => expect(r.log.fieldsOf(message)).toMatchObject({ itemId: "x", group: "g" }));
    expect(r.runs).toEqual([0]);
    r.release();
    await waitFor(() => expect(r.settled).toEqual(["lost", "done"]), 10_000);
    expect(r.overlaps).toEqual([]);
  });

  it("runs it again once the first run has lasted 5 leases, with a warning", async () => {
    const q = queue({ leaseMs: 300 });
    const r = await reapWhileRunning(q, false);
    await waitFor(() => expect(r.runs).toEqual([0, 1]), 5000);
    expect(r.runAt[1] - r.runAt[0]).toBeGreaterThanOrEqual(5 * 300);
    expect(r.overlaps).toEqual([r.id]);
    expect(r.log.fieldsOf("grouped item still running after 5 leases; running it again")).toEqual({
      err: null,
      itemId: r.id,
      group: "g",
      attempts: 1,
    });
    await waitFor(() => expect(r.settled).toEqual(["done"]));
    r.release();
    await waitFor(() => expect(r.settled).toEqual(["done", "lost"]));
  });
});

describe("worker reaper", () => {
  it("returns the item of a dead worker on its own timer", async () => {
    const q = queue({ leaseMs: 200 });
    await add(q, "x");
    expect(await q.claim(1)).toHaveLength(1);
    const attempts: Array<number> = [];
    start(q, {
      idleWaitSeconds: 0.2,
      handler: async (item) => {
        attempts.push(item.attempts);
      },
    });
    await waitFor(() => expect(attempts).toEqual([1]));
    expect((await q.stats()).counters).toMatchObject({ reaped: 1, done: 1 });
  });
});

describe("worker under Valkey errors", () => {
  it("backs off after a failed claim and keeps going", async () => {
    const q = queue();
    await add(q, "x");
    vi.spyOn(q, "poll").mockRejectedValueOnce(new Error("connection lost"));
    let done = false;
    const { log } = start(q, {
      handler: async () => {
        done = true;
      },
    });
    await waitFor(() => expect(done).toBe(true));
    expect(log.messages()).toEqual(["grouped queue claim failed"]);
  });

  it("logs a failed lease renewal and keeps the item running", async () => {
    const q = queue({ leaseMs: 3000 });
    await add(q, "x");
    vi.spyOn(q, "extend").mockRejectedValue(new Error("connection lost"));
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const { log } = start(q, { handler: () => gate });
    await waitFor(() => expect(log.messages()).toContain("grouped lease renewal failed"));
    release();
    await waitFor(async () => expect(await q.has("x")).toBe(false));
  });

  it("logs a failed reap and keeps going", async () => {
    const q = queue({ leaseMs: 200 });
    vi.spyOn(q, "reap").mockRejectedValueOnce(new Error("connection lost"));
    const { log } = start(q, { handler: async () => {} });
    await waitFor(() => expect(log.messages()).toContain("grouped queue reap failed"));
  });

  it("falls back to the server timeout when CLIENT UNBLOCK is refused", async () => {
    const q = queue({ ordered: false });
    vi.spyOn(q, "unblock").mockRejectedValue(new Error("ERR unknown command 'CLIENT|UNBLOCK'"));
    const started: Array<number> = [];
    const { log } = start(q, {
      idleWaitSeconds: 0.3,
      handler: async () => {
        started.push(Date.now());
      },
    });
    await waitFor(() =>
      expect(log.messages()).toEqual([
        "CLIENT UNBLOCK refused; idle waits fall back to the server timeout",
      ]),
    );
    const due = Date.now() + 150;
    await add(q, "later", 150);
    await waitFor(() => expect(started).toHaveLength(1));
    const late = started[0] - due;
    expect(late).toBeGreaterThanOrEqual(-5);
    expect(late).toBeLessThan(400);
  });

  it("keeps the item when its bookkeeping fails, for the reap to return", async () => {
    const q = queue({ leaseMs: 200 });
    await add(q, "x");
    vi.spyOn(q, "ackAndPoll").mockRejectedValueOnce(new Error("connection lost"));
    const attempts: Array<number> = [];
    const { log } = start(q, {
      idleWaitSeconds: 0.2,
      handler: async (item) => {
        attempts.push(item.attempts);
      },
    });
    await waitFor(async () => expect(await q.has("x")).toBe(false));
    expect(attempts).toEqual([0, 1]);
    expect(log.lines).toContainEqual({
      level: "error",
      message: "grouped item bookkeeping failed",
      fields: expect.objectContaining({ itemId: "x", group: "g" }),
    });
  });
});

function recordingHooks() {
  const started: Array<GroupedStartEvent> = [];
  const settled: Array<GroupedSettledEvent> = [];
  return {
    started,
    settled,
    onStart: (event: GroupedStartEvent) => started.push(event),
    onSettled: (event: GroupedSettledEvent) => settled.push(event),
    outcomes: () => settled.map((e) => e.outcome),
  };
}

describe("worker hooks", () => {
  it.each([
    ["done", null, ["done"]],
    ["retried", new Error("boom"), ["retried", "done"]],
    ["deferred", new GroupedDefer(0), ["deferred", "done"]],
    ["retried", new GroupedDefer(0, { countAttempt: true }), ["retried", "done"]],
  ] as const)("fires one onSettled per run: %s", async (_, thrownOnce, outcomes) => {
    const q = queue();
    await add(q, "x");
    const hooks = recordingHooks();
    start(q, {
      ...hooks,
      handler: async () => {
        if (thrownOnce !== null && hooks.started.length === 1) {
          throw thrownOnce;
        }
      },
    });
    await waitFor(() => expect(hooks.outcomes()).toEqual(outcomes));
    expect(hooks.started).toHaveLength(outcomes.length);
    expect(hooks.settled[0].error).toBe(thrownOnce ?? undefined);
    expect(hooks.settled.at(-1)?.error).toBeUndefined();
  });

  it("reports a drop with what the handler threw", async () => {
    const boom = new Error("boom");
    const q = queue();
    await add(q, "x");
    const hooks = recordingHooks();
    start(q, {
      ...hooks,
      maxAttempts: 1,
      handler: async () => {
        throw boom;
      },
    });
    await waitFor(() => expect(hooks.outcomes()).toEqual(["dropped"]));
    expect(hooks.settled[0].error).toBe(boom);
  });

  it("measures the handler's run and passes the same waitMs to both hooks", async () => {
    const q = queue();
    await add(q, "x");
    const hooks = recordingHooks();
    start(q, { ...hooks, handler: () => sleep(60) });
    await waitFor(() => expect(hooks.outcomes()).toEqual(["done"]));
    const [settled] = hooks.settled;
    expect(settled.runMs).toBeGreaterThanOrEqual(55);
    expect(settled.runMs).toBeLessThan(1000);
    expect(settled.waitMs).toBe(hooks.started[0].waitMs);
    expect(settled.item.id).toBe("x");
  });

  it.each([10_000, -10_000])(
    "takes waitMs from Valkey's clock with the worker's clock %d ms off",
    async (skewMs) => {
      const q = queue();
      await add(q, "x");
      await add(q, "later", 300);
      await sleep(300);
      const realNow = Date.now.bind(Date);
      vi.spyOn(Date, "now").mockImplementation(() => realNow() + skewMs);
      const hooks = recordingHooks();
      start(q, { ...hooks, handler: async () => {} });
      await waitFor(() => expect(hooks.outcomes()).toEqual(["done", "done"]));
      const [waited, onTime] = hooks.started.map((e) => e.waitMs);
      expect(waited).toBeGreaterThanOrEqual(300);
      expect(waited).toBeLessThan(1000);
      expect(onTime).toBeLessThan(200);
    },
  );

  it("reports lost when another worker took the item", async () => {
    const q = queue({ leaseMs: 50 });
    await add(q, "x");
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const hooks = recordingHooks();
    const { worker } = start(q, { ...hooks, handler: () => gate });
    await waitFor(() => expect(worker.active).toBe(1));
    await steal(q);
    release();
    await waitFor(() => expect(hooks.outcomes()).toEqual(["lost"]));
    expect(hooks.settled[0].error).toBeUndefined();
  });

  it.each([
    ["retry", new Error("boom")],
    ["defer", new GroupedDefer(0)],
  ])(
    "reports lost with the handler's error when the %s finds the item taken",
    async (_, thrown) => {
      const q = queue({ leaseMs: 50 });
      await add(q, "x");
      const { promise: gate, resolve: release } = Promise.withResolvers<void>();
      const hooks = recordingHooks();
      const { worker } = start(q, {
        ...hooks,
        handler: async () => {
          await gate;
          throw thrown;
        },
      });
      await waitFor(() => expect(worker.active).toBe(1));
      await steal(q);
      release();
      await waitFor(() => expect(hooks.outcomes()).toEqual(["lost"]));
      expect(hooks.settled[0].error).toBe(thrown);
    },
  );

  it("reports lost with Valkey's error when the bookkeeping fails", async () => {
    const q = queue({ leaseMs: 200 });
    await add(q, "x");
    const connectionLost = new Error("connection lost");
    vi.spyOn(q, "ackAndPoll").mockRejectedValueOnce(connectionLost);
    const hooks = recordingHooks();
    start(q, { ...hooks, idleWaitSeconds: 0.2, handler: async () => {} });
    await waitFor(() => expect(hooks.outcomes()).toEqual(["lost", "done"]));
    expect(hooks.settled[0].error).toBe(connectionLost);
  });

  it("reports the outcome of an item that finishes while the worker stops", async () => {
    const q = queue();
    await add(q, "x");
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const hooks = recordingHooks();
    const { worker, stop: stopWorker } = start(q, { ...hooks, handler: () => gate });
    await waitFor(() => expect(worker.active).toBe(1));
    const stopped = stopWorker();
    release();
    await stopped;
    expect(hooks.outcomes()).toEqual(["done"]);
    expect(await q.has("x")).toBe(false);
  });

  it("logs a hook that throws or rejects and still finishes the item", async () => {
    const q = queue();
    await add(q, "x");
    const { log } = start(q, {
      onStart: () => {
        throw new Error("bad hook");
      },
      // oxlint-disable-next-line typescript/no-misused-promises -- an async hook must not leave a rejection unhandled
      onSettled: async () => {
        throw new Error("bad async hook");
      },
      handler: async () => {},
    });
    await waitFor(() =>
      expect(log.messages()).toEqual([
        "grouped onStart hook failed",
        "grouped onSettled hook failed",
      ]),
    );
    for (const message of log.messages()) {
      expect(log.fieldsOf(message)).toMatchObject({ itemId: "x", group: "g" });
    }
    expect(await q.has("x")).toBe(false);
    expect((await q.stats()).counters).toMatchObject({ done: 1, dropped: 0, retried: 0 });
  });
});

function throwing(error: Error): () => never {
  return () => {
    throw error;
  };
}

describe("combineHooks", () => {
  const event = { item: { id: "x" } as GroupedItem, waitMs: 0 };

  it("runs every set in order, skipping the hooks a set lacks", () => {
    const calls: Array<string> = [];
    const hooks = combineHooks(
      { onStart: () => calls.push("a.start") },
      { onSettled: () => calls.push("b.settled") },
      { onStart: () => calls.push("c.start"), onSettled: () => calls.push("c.settled") },
    );
    hooks.onStart(event);
    hooks.onSettled({ ...event, outcome: "done", runMs: 0 });
    expect(calls).toEqual(["a.start", "c.start", "b.settled", "c.settled"]);
  });

  it("runs the rest when one set throws, then rethrows", () => {
    const first = new Error("first");
    const second = new Error("second");
    const calls: Array<string> = [];
    const one = combineHooks({ onStart: throwing(first) }, { onStart: () => calls.push("b") });
    expect(() => one.onStart(event)).toThrow(first);
    expect(calls).toEqual(["b"]);
    const both = combineHooks({ onStart: throwing(first) }, { onStart: throwing(second) });
    expect(() => both.onStart(event)).toThrow(expect.objectContaining({ errors: [first, second] }));
  });
});
