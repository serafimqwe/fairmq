import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { once } from "node:events";
import { hostname } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import {
  defineGroupedCommands,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "../src/index.js";
import type { GroupedItem, GroupedLogger } from "../src/index.js";
import type { GroupedHeartbeat } from "../src/liveness.js";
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

// leaseMs 3000: a renewal (and heartbeat) every 1000 ms, listed for 3000 ms after the last one.
function queue(): GroupedQueue {
  return new GroupedQueue(redis, { name: "live", ordered: false, leaseMs: 3000 });
}

const silent: GroupedLogger = { warn: () => {}, error: () => {} };

function start(
  q: GroupedQueue,
  opts: { concurrency?: number; handler?: (item: GroupedItem) => Promise<void> } = {},
  log: GroupedLogger = silent,
) {
  const blocking = new Redis(url, { maxRetriesPerRequest: null });
  const worker = startGroupedWorker({
    queue: q,
    blocking,
    concurrency: opts.concurrency ?? 2,
    maxAttempts: 3,
    backoffMs: () => 0,
    log,
    handler: opts.handler ?? (async () => {}),
  });
  let stopped = false;
  const stopWorker = async () => {
    if (!stopped) {
      stopped = true;
      await worker.stop();
      await blocking.quit();
    }
  };
  cleanups.push(stopWorker);
  return { worker, stop: stopWorker };
}

async function waitFor(check: () => void | Promise<void>, timeout = 5000): Promise<void> {
  await vi.waitFor(check, { timeout, interval: 20 });
}

async function serverNowMs(): Promise<number> {
  const [seconds, micros] = await redis.time();
  return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
}

function beat(workerId: string, ttlMs: number): GroupedHeartbeat {
  return { workerId, ttlMs, host: "h", pid: 1, concurrency: 1, busy: 0 };
}

describe("queue.workers()", () => {
  it("lists every running worker with its host, pid, concurrency and load", async () => {
    const q = queue();
    const { promise: gate, resolve: release } = Promise.withResolvers<void>();
    const a = start(q, { concurrency: 2, handler: () => gate });
    const b = start(q, { concurrency: 5, handler: () => gate });
    const before = await serverNowMs();
    await waitFor(async () => expect(await q.workers()).toHaveLength(2));
    const listed = await q.workers();
    expect(listed.map((w) => w.id).sort()).toEqual([a.worker.id, b.worker.id].sort());
    for (const w of listed) {
      expect(w).toMatchObject({ host: hostname(), pid: process.pid, busy: 0 });
      expect(w.startedAt).toBeGreaterThan(before - 1000);
      expect(w.lastSeenMs).toBeGreaterThanOrEqual(0);
      expect(w.lastSeenMs).toBeLessThan(1500);
    }
    expect(listed.find((w) => w.id === a.worker.id)?.concurrency).toBe(2);
    expect(listed.find((w) => w.id === b.worker.id)?.concurrency).toBe(5);
    expect((await q.stats()).workers).toBe(2);

    // The next heartbeat carries the items in flight.
    await q.add({ id: "x", group: "g", sub: "s", payload: "" });
    await waitFor(async () => {
      const busy = new Map((await q.workers()).map((w) => [w.id, w.busy]));
      expect(busy).toEqual(
        new Map([
          [a.worker.id, a.worker.active],
          [b.worker.id, b.worker.active],
        ]),
      );
      expect(a.worker.active + b.worker.active).toBe(1);
    });
    release();
  });

  it("forgets a stopped worker at once", async () => {
    const q = queue();
    const a = start(q);
    const b = start(q);
    await waitFor(async () => expect(await q.workers()).toHaveLength(2));
    await a.stop();
    expect((await q.workers()).map((w) => w.id)).toEqual([b.worker.id]);
    expect(await redis.exists(`${q.prefix}worker:${a.worker.id}`)).toBe(0);
    await b.stop();
    expect(await q.workers()).toEqual([]);
    expect((await q.stats()).workers).toBe(0);
  });

  it("forgets a killed worker once three heartbeats are missed", async () => {
    const q = queue();
    const survivor = start(q);
    const child = spawnWorker(q.options.name);
    const killedId = await firstLine(child);
    expect((await q.workers()).map((w) => w.id).sort()).toEqual(
      [survivor.worker.id, killedId].sort(),
    );
    child.kill("SIGKILL");
    await once(child, "exit");
    // Its last heartbeat set when it counts as gone: at most the 3 s window from now.
    const goneAt = Number(await redis.zscore(`${q.prefix}workers`, killedId));
    expect(goneAt - (await serverNowMs())).toBeLessThanOrEqual(3000);
    expect(await redis.pexpiretime(`${q.prefix}worker:${killedId}`)).toBe(goneAt);
    if ((await serverNowMs()) < goneAt - 100) {
      expect((await q.workers()).map((w) => w.id)).toContain(killedId);
    }
    await waitFor(async () => {
      expect((await q.workers()).map((w) => w.id)).toEqual([survivor.worker.id]);
    });
    expect(await serverNowMs()).toBeGreaterThanOrEqual(goneAt);
    // Valkey expires a key once its time is past, a ms after the listing drops it at `goneAt`.
    await waitFor(async () => expect(await redis.exists(`${q.prefix}worker:${killedId}`)).toBe(0));
    expect(await redis.zcard(`${q.prefix}workers`)).toBe(1);
  });

  it("forgets a worker whose heartbeats stop, while the others stay", async () => {
    const q = queue();
    const a = start(q);
    const b = start(q);
    await waitFor(async () => expect(await q.workers()).toHaveLength(2));
    // As if `a` froze: its renewals no longer reach Valkey.
    const extend = q.extend.bind(q);
    vi.spyOn(q, "extend").mockImplementation(async (leases, hb) =>
      hb?.workerId === a.worker.id ? new Promise<Array<string>>(() => {}) : extend(leases, hb),
    );
    await waitFor(async () => {
      expect((await q.workers()).map((w) => w.id)).toEqual([b.worker.id]);
    }, 5000);
    expect((await q.stats()).workers).toBe(1);
    vi.restoreAllMocks();
    // A worker that comes back is listed again.
    await waitFor(async () => expect(await q.workers()).toHaveLength(2));
  });

  it("takes every time from Valkey, whatever the worker's clock says", async () => {
    const q = queue();
    const skew = 3_600_000;
    const realNow = Date.now.bind(Date);
    vi.spyOn(Date, "now").mockImplementation(() => realNow() + skew);
    start(q);
    let listed = await q.workers();
    for (let i = 0; listed.length === 0 && i < 100; i++) {
      await sleep(20);
      listed = await q.workers();
    }
    const server = await serverNowMs();
    expect(listed).toHaveLength(1);
    expect(Math.abs((listed[0]?.startedAt ?? 0) - server)).toBeLessThan(1500);
    expect(listed[0]?.lastSeenMs).toBeLessThan(1500);
    // Listed for the window after its last heartbeat on Valkey's clock, not an hour off.
    const deadline = Number(await redis.zscore(`${q.prefix}workers`, listed[0]?.id ?? ""));
    expect(deadline - server).toBeGreaterThan(1000);
    expect(deadline - server).toBeLessThanOrEqual(3000);
  });

  it("keeps the start time across heartbeats and reports the time since the last one", async () => {
    const q = queue();
    await q.extend([], beat("w1", 10_000));
    const [first] = await q.workers();
    await sleep(120);
    expect((await q.workers())[0]?.lastSeenMs).toBeGreaterThanOrEqual(100);
    await q.extend([], { ...beat("w1", 10_000), busy: 1 });
    const [second] = await q.workers();
    expect(second).toMatchObject({ id: "w1", startedAt: first?.startedAt, busy: 1 });
    expect(second?.lastSeenMs).toBeLessThan(100);
  });

  it("lists by start time, then id", async () => {
    const q = queue();
    await q.extend([], beat("b", 10_000));
    await sleep(5);
    await q.extend([], beat("c", 10_000));
    await q.extend([], beat("a", 10_000));
    const ids = (await q.workers()).map((w) => w.id);
    expect(ids[0]).toBe("b");
    expect(new Set(ids)).toEqual(new Set(["a", "b", "c"]));
  });

  it("trims dead entries on reap and on a heartbeat, and leaves no key once all are gone", async () => {
    const q = queue();
    await q.extend([], beat("short", 50));
    await q.extend([], beat("long", 60_000));
    await sleep(80);
    // `stats` counts by deadline without writing.
    expect((await q.stats()).workers).toBe(1);
    expect(await redis.zcard(`${q.prefix}workers`)).toBe(2);
    await q.reap();
    expect(await redis.zrange(`${q.prefix}workers`, 0, -1)).toEqual(["long"]);

    await q.extend([], beat("gone", 50));
    await sleep(80);
    await q.extend([], beat("long", 60_000));
    expect(await redis.zrange(`${q.prefix}workers`, 0, -1)).toEqual(["long"]);

    expect(await q.removeWorker("long")).toBe(true);
    expect(await q.removeWorker("long")).toBe(false);
    await q.extend([], beat("last", 50));
    await sleep(80);
    expect(await redis.exists(`${q.prefix}workers`, `${q.prefix}worker:last`)).toBe(0);
  });

  it("stops even when unlisting fails, and logs it", async () => {
    const q = queue();
    const warnings: Array<string> = [];
    const log: GroupedLogger = { warn: (_f, m) => warnings.push(m), error: () => {} };
    const w = start(q, {}, log);
    await waitFor(async () => expect(await q.workers()).toHaveLength(1));
    vi.spyOn(q, "removeWorker").mockRejectedValue(new Error("connection lost"));
    await w.stop();
    expect(warnings).toContain("grouped worker unlist failed");
  });

  it("does not wait on an unlist that never answers", { timeout: 10_000 }, async () => {
    const q = queue();
    const w = start(q);
    await waitFor(async () => expect(await q.workers()).toHaveLength(1));
    vi.spyOn(q, "removeWorker").mockReturnValue(new Promise<boolean>(() => {}));
    const startedAt = Date.now();
    await w.stop();
    // The 2 s unlist timeout, and no idle wait on top of it.
    expect(Date.now() - startedAt).toBeGreaterThanOrEqual(1900);
    expect(Date.now() - startedAt).toBeLessThan(4000);
  });
});

function spawnWorker(name: string): ChildProcess {
  const fixture = new URL("fixtures/liveness-worker.ts", import.meta.url).pathname;
  const child = spawn(process.execPath, ["--import", "tsx", fixture, url, name], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  cleanups.push(async () => {
    child.kill("SIGKILL");
  });
  return child;
}

async function firstLine(child: ChildProcess): Promise<string> {
  const { promise, resolve, reject } = Promise.withResolvers<string>();
  let buffer = "";
  child.stdout?.on("data", (chunk: Buffer) => {
    buffer += chunk.toString();
    const end = buffer.indexOf("\n");
    if (end !== -1) {
      resolve(buffer.slice(0, end));
    }
  });
  child.once("exit", (code) => reject(new Error(`worker exited with ${code}`)));
  return promise;
}
