import { createHash } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import type { Cluster } from "ioredis";
import {
  defineGroupedCommands,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "../src/index.js";
import type {
  GroupedCluster,
  GroupedItem,
  GroupedLogger,
  GroupedQueueOptions,
} from "../src/index.js";
import { keySlot, nodeServing } from "../src/cluster.js";
import { SCRIPTS } from "../src/generated/scripts.js";
import { startTestCluster } from "./redis-cluster.js";
import type { TestCluster } from "./redis-cluster.js";

let tc: TestCluster;
let redis: GroupedCluster;
const cleanups: Array<() => Promise<void>> = [];
let nextName = 0;

function connect(opts: Parameters<TestCluster["connect"]>[0] = {}): Cluster {
  const client = tc.connect(opts);
  // Failover tests drop nodes on purpose; ioredis reports each drop.
  client.on("error", () => {});
  cleanups.push(async () => {
    client.disconnect();
  });
  return client;
}

beforeAll(async () => {
  tc = await startTestCluster();
  redis = defineGroupedCommands(tc.connect());
  redis.on("error", () => {});
  await loadGroupedScripts(redis);
}, 120_000);

afterAll(async () => {
  redis.disconnect();
  await tc.stop();
});

afterEach(async () => {
  await Promise.all(cleanups.splice(0).map((cleanup) => cleanup()));
});

// A fresh name per test: no flush across nodes, and each test lands on whichever node its name hashes to.
function queue(opts: Partial<GroupedQueueOptions> = {}, client = redis): GroupedQueue {
  nextName += 1;
  return new GroupedQueue(client, { name: `c${nextName}`, ordered: true, leaseMs: 5000, ...opts });
}

const silent: GroupedLogger = { warn: () => {}, error: () => {} };

function worker(
  q: GroupedQueue,
  handler: (item: GroupedItem) => Promise<void>,
  opts: { log?: GroupedLogger; idleWaitSeconds?: number } = {},
) {
  const blocking = connect({ redisOptions: { maxRetriesPerRequest: null } });
  const w = startGroupedWorker({
    queue: q,
    blocking,
    concurrency: 10,
    maxAttempts: 5,
    backoffMs: () => 50,
    handler,
    log: opts.log ?? silent,
    idleWaitSeconds: opts.idleWaitSeconds ?? 5,
  });
  cleanups.unshift(() => w.stop());
  return w;
}

const servedBy = (q: GroupedQueue) => tc.masterPort(keySlot(q.wakeKey)).catch(() => -1);

// An idle worker wakes on `BZPOPMIN` at an add, and on time for a deferred item.
async function expectIdleWakes(q: GroupedQueue, handled: Map<string, number>): Promise<void> {
  const tag = String(Math.random());
  await sleep(300);
  const addedAt = Date.now();
  await q.add({ id: `now${tag}`, group: "wake", sub: "a", payload: "" });
  await until(() => handled.has(`now${tag}`));
  expect((handled.get(`now${tag}`) ?? 0) - addedAt).toBeLessThan(500);
  await sleep(300);
  const deferredAt = Date.now();
  await q.add({ id: `later${tag}`, group: "wake", sub: "b", payload: "", delayMs: 400 });
  await until(() => handled.has(`later${tag}`));
  const tookMs = (handled.get(`later${tag}`) ?? 0) - deferredAt;
  expect(tookMs).toBeGreaterThanOrEqual(390);
  // Only `CLIENT UNBLOCK` on the node's link ends the wait on time; the server timeout is a second late.
  expect(tookMs).toBeLessThan(1000);
}

// The idle worker blocks on the node serving the queue, not polling one that lost it.
async function expectBlockedOn(port: number): Promise<void> {
  await until(async () => {
    const clients = await tc.cli(port, "client", "list");
    return clients.split("\n").some((c) => c.includes("flags=b") && c.includes("cmd=bzpopmin"));
  });
}

async function until(check: () => boolean | Promise<boolean>, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() > deadline) {
      throw new Error("timed out");
    }
    await sleep(20);
  }
}

describe("keySlot", () => {
  it("matches CLUSTER KEYSLOT, with and without a hash tag", async () => {
    const keys = ["gq:{replies}:item:1", "plain", "a{}b", "{}", "x{y}z{w}", "{ação}", "gq:{a}b}:x"];
    for (const key of keys) {
      expect(keySlot(key)).toBe(await redis.cluster("KEYSLOT", key));
    }
  });
});

describe("scripts on a cluster", () => {
  it("loads every script on every master", async () => {
    const masters = redis.nodes("master");
    expect(masters).toHaveLength(3);
    await Promise.all(masters.map((master) => master.script("FLUSH")));
    await loadGroupedScripts(redis);
    const shas = Object.values(SCRIPTS).map((s) => createHash("sha1").update(s.lua).digest("hex"));
    for (const master of masters) {
      expect(await master.script("EXISTS", ...shas)).toEqual(shas.map(() => 1));
    }
  });

  it("runs a script on a master that lost it (NOSCRIPT after a failover or a flush)", async () => {
    const q = queue();
    await Promise.all(redis.nodes("master").map((master) => master.script("FLUSH")));
    expect(await q.add({ id: "a", group: "g", sub: "s", payload: "p" })).toBe(true);
    expect(await q.get("a")).toMatchObject({ id: "a", state: "awaiting" });
  });

  it("spreads queues across nodes by name", async () => {
    const queues = Array.from({ length: 12 }, () => queue());
    const nodes = new Set(
      queues.map((q) => {
        const node = nodeServing(redis, q.wakeKey);
        return `${node?.options.host}:${node?.options.port}`;
      }),
    );
    expect(nodes.size).toBe(3);
    await Promise.all(queues.map((q) => q.add({ id: "x", group: "g", sub: "s", payload: "p" })));
    for (const q of queues) {
      const [item] = await q.claim(1);
      expect(item?.id).toBe("x");
      expect(await q.ack("x", item?.token ?? "")).toBe(true);
    }
  });
});

describe("the queue on a cluster", () => {
  it("adds, claims and acks, in order per subgroup", async () => {
    const q = queue();
    expect(
      await q.addMany(["1", "2", "3"].map((id) => ({ id, group: "g", sub: "s", payload: id }))),
    ).toEqual([true, true, true]);
    const [first] = await q.claim(5);
    expect(first?.id).toBe("1");
    // Ordered: the subgroup's next item waits for the ack.
    expect(await q.claim(5)).toEqual([]);
    const next = await q.ackAndPoll("1", first?.token ?? "", 5);
    expect(next.acked).toBe(true);
    expect(next.items.map((i) => i.id)).toEqual(["2"]);
    expect((await q.stats()).counters.done).toBe(1);
  });

  it("rate-limits each group", async () => {
    const q = queue({ ordered: false, ratePerSecond: 1, burst: 1 });
    await q.add({ id: "a", group: "g", sub: "s", payload: "" });
    await q.add({ id: "b", group: "g", sub: "s", payload: "" });
    expect((await q.claim(5)).map((i) => i.id)).toEqual(["a"]);
    const poll = await q.poll(5);
    expect(poll.items).toEqual([]);
    expect(poll.waitMs).toBeGreaterThan(0);
    expect((await q.groupsWaiting(5))[0]).toMatchObject({ group: "g", state: "rate-limited" });
    await q.setGroupRate("g", { ratePerSecond: 100, burst: 5 });
    expect(await q.groupRate("g")).toEqual({ ratePerSecond: 100, burst: 5 });
  });

  it("reaps an expired lease", async () => {
    const q = queue({ leaseMs: 100 });
    await q.add({ id: "a", group: "g", sub: "s", payload: "" });
    expect(await q.claim(1)).toHaveLength(1);
    await sleep(150);
    expect(await q.reap()).toBe(1);
    expect((await q.list("awaiting")).items.map((i) => i.id)).toEqual(["a"]);
  });

  it("keeps dropped items and pauses in the queue's slot", async () => {
    const q = queue();
    await q.add({ id: "a", group: "g", sub: "s", payload: "p" });
    const [item] = await q.claim(1);
    expect(await q.ack("a", item?.token ?? "", "dropped")).toBe(true);
    expect((await q.listDropped()).items.map((i) => i.id)).toEqual(["a"]);
    expect(await q.retryDropped("a")).toBe(true);
    await q.pause("g");
    expect(await q.claim(1)).toEqual([]);
    expect(await q.groupStats("g")).toMatchObject({ awaiting: 1, paused: true });
    expect(await q.resume("g")).toBe(true);
    await q.pauseAll();
    expect(await q.claim(1)).toEqual([]);
    expect(await q.resumeAll()).toBe(true);
    const [again] = await q.claim(1);
    expect(again?.id).toBe("a");
    await q.ack("a", again?.token ?? "", "dropped");
    expect(await q.purgeDropped()).toBe(1);
  });

  it("keeps schedules and their runs in the queue's slot", async () => {
    const q = queue();
    const nextRunAt = await q.schedule("tick", {
      every: { ms: 60_000 },
      item: { group: "g", sub: "s", payload: "p" },
    });
    expect(await q.listSchedules()).toEqual([
      { key: "tick", every: { ms: 60_000 }, nextRunAt, lastRunAt: null },
    ]);
    expect((await q.stats()).schedules).toBe(1);
    expect(await q.unschedule("tick")).toBe(true);
    expect((await q.list("deferred")).items).toEqual([]);
  });

  it("keeps an unordered subgroup's deferred items in the queue's slot", async () => {
    const q = queue({ ordered: false, leaseMs: 100 });
    await q.add({ id: "ready", group: "g", sub: "s", payload: "" });
    await q.add({ id: "later", group: "g", sub: "s", payload: "", delayMs: 200 });
    const [ready] = await q.claim(5);
    expect(ready?.id).toBe("ready");
    expect(await q.claim(5)).toEqual([]);
    expect(await q.groupStats("g")).toMatchObject({ awaiting: 0 });
    // A retry with backoff in the shared subgroup goes through `later:` too.
    expect(await q.fail("ready", ready?.token ?? "", 100, { countAttempt: true })).toBe(true);
    // An older version's claim drops the marker; `reap` puts it back.
    expect(await redis.lrem(`${q.prefix}sub:g:s`, 1, "\0later")).toBe(1);
    await sleep(250);
    await q.reap();
    const got = await q.claim(5);
    expect(got.map((i) => i.id).toSorted()).toEqual(["later", "ready"]);
    for (const item of got) {
      expect(item.claimedAt).toBeGreaterThanOrEqual(item.readyAt);
      expect(await q.ack(item.id, item.token)).toBe(true);
    }
    expect((await q.stats()).awaiting).toBe(0);
  });

  it("keeps the per-minute history in the queue's slot", async () => {
    const q = queue({ leaseMs: 100, history: { retentionMinutes: 2 } });
    await q.add({ id: "a", group: "g", sub: "s", payload: "" });
    await q.add({ id: "b", group: "g", sub: "t", payload: "" });
    const [a, b] = await q.claim(2);
    expect(await q.ack("a", a?.token ?? "")).toBe(true);
    expect(await q.fail("b", b?.token ?? "", 0, { countAttempt: true })).toBe(true);
    const buckets = await q.history();
    expect(buckets).toHaveLength(2);
    const total = (k: "done" | "retried") => buckets.reduce((n, bucket) => n + bucket[k], 0);
    expect([total("done"), total("retried")]).toEqual([1, 1]);
  });

  it("keeps aliases in the queue's slot", async () => {
    const q = queue();
    await q.add({ id: "a", group: "g", sub: "s", payload: "" });
    await q.alias(["k1", "k2"], "a", 10_000);
    expect(await q.hasAlias("k2")).toBe(true);
    expect(await q.has("a")).toBe(true);
  });
});

describe("a worker on a cluster", () => {
  it("is listed by its heartbeat, in the queue's slot, until it stops", async () => {
    const q = queue({ leaseMs: 3000 });
    const w = worker(q, async () => {});
    await until(async () => (await q.workers()).length === 1);
    expect((await q.workers())[0]).toMatchObject({ id: w.id, concurrency: 10, busy: 0 });
    expect((await q.stats()).workers).toBe(1);
    await q.reap();
    await w.stop();
    expect(await q.workers()).toEqual([]);
  });

  it("wakes on a new item and on a deferred one's due time", async () => {
    const q = queue();
    const handled = new Map<string, number>();
    worker(q, async (item) => {
      handled.set(item.id, Date.now());
    });
    await expectIdleWakes(q, handled);
    await expectBlockedOn(await servedBy(q));
  });

  it("fires a schedule's runs, one per window", async () => {
    const q = queue({ ordered: false });
    const first = await q.schedule("tick", {
      every: { ms: 200 },
      item: { group: "g", payload: "p" },
    });
    const runs: Array<string> = [];
    worker(q, async (item) => {
      runs.push(item.id);
    });
    await until(() => runs.length >= 2);
    const [once, next] = runs.map((id) => Number(id.slice("tick:".length)));
    expect(once).toBe(first);
    expect(next).toBeGreaterThan(first);
    expect((next - first) % 200).toBe(0);
    const [info] = await q.listSchedules();
    expect(info?.lastRunAt).toBeGreaterThanOrEqual(first + 200);
    expect(await q.unschedule("tick")).toBe(true);
  });

  it("loses no item when the queue's master fails over mid-run", async () => {
    const producer = defineGroupedCommands(connect());
    const q = queue({ leaseMs: 1000 }, producer);
    const port = await tc.masterPort(keySlot(q.wakeKey));
    const replica = await tc.replicaPort(port);
    const handled = new Map<string, number>();
    worker(q, async (item) => {
      await sleep(5);
      handled.set(item.id, Date.now());
    });
    const ids: Array<string> = [];
    let producing = true;
    const produce = (async () => {
      for (let i = 0; producing; i++) {
        const id = `i${i}`;
        // A producer retries an add that failed with the node: idempotent by id.
        while (
          !(await q
            .add({ id, group: `g${i % 4}`, sub: `s${i % 7}`, payload: "" })
            .catch(() => false)) &&
          !(await q.has(id).catch(() => false))
        ) {
          await sleep(50);
        }
        ids.push(id);
        await sleep(2);
      }
    })();
    await until(() => handled.size > 50);
    // A handover: the replica catches up, then takes the slots.
    await tc.cli(replica, "cluster", "failover");
    await until(async () => (await servedBy(q)) === replica);
    const atFailover = ids.length;
    await until(() => ids.length > atFailover + 100);
    producing = false;
    await produce;
    await until(() => ids.every((id) => handled.has(id)), 30_000);
    await until(async () => {
      const s = await q.stats();
      return s.awaiting + s.deferred + s.inflight === 0;
    });
    // The worker now waits on the new master's link.
    await expectIdleWakes(q, handled);
    await expectBlockedOn(replica);
  }, 120_000);

  it("loses no replicated item when the queue's master is killed mid-run", async () => {
    const q = queue({ leaseMs: 1000 });
    const port = await tc.masterPort(keySlot(q.wakeKey));
    const replica = await tc.replicaPort(port);
    const ids = Array.from({ length: 300 }, (_, i) => `k${i}`);
    await q.addMany(
      ids.map((id, i) => ({ id, group: `g${i % 4}`, sub: `s${i % 7}`, payload: "" })),
    );
    // Replication is asynchronous: an add the replica never saw dies with the master.
    expect(await nodeServing(redis, q.wakeKey)?.wait(1, 5000)).toBe(1);
    const handled = new Map<string, number>();
    worker(q, async (item) => {
      await sleep(20);
      handled.set(item.id, Date.now());
    });
    await until(() => handled.size > 30);
    await tc.kill(port);
    await until(async () => (await servedBy(q)) === replica, 30_000);
    // Acks lost with the master come back through `reap`: at least once, never zero times.
    await until(() => ids.every((id) => handled.has(id)), 60_000);
    await until(async () => {
      const s = await q.stats().catch(() => null);
      return s !== null && s.awaiting + s.deferred + s.inflight === 0;
    }, 30_000);
    await expectIdleWakes(q, handled);
    await expectBlockedOn(replica);
  }, 120_000);
});
