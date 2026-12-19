import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Redis } from "ioredis";
import {
  defineGroupedCommands,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "../src/index.js";
import type {
  GroupedItem,
  GroupedQueueOptions,
  GroupedRedis,
  GroupedSettledEvent,
  GroupedWorkerOptions,
} from "../src/index.js";
import { nextRunAfter } from "../src/schedules.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let url: string;
let redis: GroupedRedis;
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
});

const silent = { warn: () => {}, error: () => {} };
const report = { group: "reports", sub: "daily", payload: "{}" };

function queue(opts: Partial<GroupedQueueOptions> = {}, client: GroupedRedis = redis) {
  return new GroupedQueue(client, { name: "s", ordered: false, leaseMs: 5000, ...opts });
}

/** A worker on its own connections, like a separate host. */
function startWorker(
  opts: Partial<GroupedWorkerOptions> & { seen?: Array<GroupedItem> },
  queueOpts: Partial<GroupedQueueOptions> = {},
) {
  const own = defineGroupedCommands(new Redis(url));
  const blocking = new Redis(url, { maxRetriesPerRequest: null });
  const seen = opts.seen ?? [];
  const worker = startGroupedWorker({
    queue: queue(queueOpts, own),
    blocking,
    concurrency: 4,
    maxAttempts: 3,
    backoffMs: () => 0,
    log: silent,
    handler: async (item) => {
      seen.push(item);
    },
    ...opts,
  });
  cleanups.push(async () => {
    await worker.stop();
    await Promise.all([blocking.quit(), own.quit()]);
  });
  return { worker, seen };
}

function runTimes(items: Array<GroupedItem>, key: string): Array<number> {
  return items.map((i) => Number(i.id.slice(key.length + 1)));
}

async function until(check: () => boolean | Promise<boolean>, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() > deadline) {
      throw new Error("timed out");
    }
    await sleep(10);
  }
}

// Run times are on Valkey's clock; the host's can be tens of ms off from the Docker VM's.
async function serverNowMs(): Promise<number> {
  const [seconds, micros] = await redis.time();
  return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
}

async function untilServerTime(ms: number): Promise<void> {
  await until(async () => (await serverNowMs()) >= ms);
}

describe("schedule", () => {
  it("runs an ms schedule once per window, with the run time in the id", async () => {
    const q = queue();
    const first = await q.schedule("tick", { every: { ms: 200 }, item: report });
    const { seen } = startWorker({});
    await until(() => seen.length >= 3);
    const times = runTimes(seen, "tick");
    expect(times.slice(0, 3)).toEqual([first, first + 200, first + 400]);
    expect(seen[0]).toMatchObject({
      group: "reports",
      sub: "daily",
      payload: "{}",
      schedule: "tick",
    });
    const [info] = await q.listSchedules();
    expect(info?.lastRunAt).toBeGreaterThanOrEqual(first + 400);
    expect(info?.nextRunAt).toBe((info?.lastRunAt ?? 0) + 200);
    expect((await q.stats()).schedules).toBe(1);
  });

  it("fires each window once with several workers racing", async () => {
    const q = queue();
    await q.schedule("race", { every: { ms: 50 }, item: report });
    const seen: Array<GroupedItem> = [];
    for (let i = 0; i < 4; i++) {
      startWorker({ seen });
    }
    await sleep(1500);
    await q.unschedule("race");
    const ids = seen.map((i) => i.id);
    expect(ids.length).toBeGreaterThan(10);
    expect(new Set(ids).size).toBe(ids.length);
    const times = runTimes(seen, "race").toSorted((a, b) => a - b);
    for (let i = 1; i < times.length; i++) {
      expect((times[i] - times[0]) % 50).toBe(0);
    }
  });

  it("fires a window once when claims race and when a run is claimed again after its lease", async () => {
    const q = queue({ leaseMs: 100 });
    const at = await q.schedule("lease", { every: { ms: 400 }, item: report });
    await untilServerTime(at);
    const others = Array.from({ length: 5 }, () => defineGroupedCommands(new Redis(url)));
    cleanups.push(async () => {
      await Promise.all(others.map((c) => c.quit()));
    });
    const claims = await Promise.all(others.map((c) => queue({ leaseMs: 100 }, c).claim(1)));
    const claimed = claims.flat();
    expect(claimed).toHaveLength(1);
    const [run] = claimed;
    expect(await q.startScheduledRun(run)).toBe("run");
    // The lease expires mid-run: another worker gets the same run, already fired.
    await sleep(150);
    expect(await q.reap(10, 0, 0)).toBe(1);
    const [again] = await q.claim(1);
    expect(again?.id).toBe(run?.id);
    expect(await q.startScheduledRun(again)).toBe("run");
    expect(await q.startScheduledRun(run)).toBe("lost");
    await q.ack(again.id, again.token);
    const [info] = await q.listSchedules();
    expect(info).toMatchObject({ lastRunAt: at, nextRunAt: at + 400 });
    const pending = (await q.list("deferred")).items.map((i) => i.id);
    expect(pending).toEqual([`lease:${at + 400}`]);
    // Scheduling the same rule again keeps the pending run; the fired window never comes back.
    expect(await q.schedule("lease", { every: { ms: 400 }, item: report })).toBe(at + 400);
    expect((await q.list("deferred")).items.map((i) => i.id)).toEqual(pending);
  });

  it("fires once on recovery after every worker was down across windows", async () => {
    const q = queue();
    const first = await q.schedule("down", { every: { ms: 100 }, item: report });
    await untilServerTime(first + 550);
    const { seen } = startWorker({});
    await until(() => seen.length >= 2);
    const [once, next] = runTimes(seen, "down");
    expect(once).toBe(first);
    expect(next - first).toBeGreaterThan(500);
    expect((next - first) % 100).toBe(0);
  });

  it("waits while its group is paused and fires once on resume", async () => {
    const q = queue();
    await q.pause("reports");
    const first = await q.schedule("paused", { every: { ms: 50 }, item: report });
    const { seen } = startWorker({});
    await sleep(300);
    expect(seen).toEqual([]);
    const resumedAt = await serverNowMs();
    await q.resume("reports");
    await until(() => seen.length >= 2);
    const [once, next] = runTimes(seen, "paused");
    // The windows missed while paused fire as one run, not as a burst.
    expect(once).toBe(first);
    expect(next).toBeGreaterThanOrEqual(resumedAt);
  });

  it("keeps firing when a run is dropped, and the dropped run goes to the dead letters", async () => {
    const q = queue();
    await q.schedule("fails", { every: { ms: 100 }, item: report });
    const attempts: Array<string> = [];
    startWorker({
      maxAttempts: 1,
      handler: async (item) => {
        attempts.push(item.id);
        throw new Error("boom");
      },
    });
    await until(() => attempts.length >= 3);
    const dropped = (await q.listDropped()).items.map((i) => i.id);
    expect(dropped.slice(0, 3)).toEqual(attempts.slice(0, 3));
    expect(await q.listSchedules()).toHaveLength(1);
  });

  it("never drops nor spends an attempt on a run whose window has not fired", async () => {
    const q = queue({ leaseMs: 50 });
    const at = await q.schedule("crash", { every: { ms: 300 }, item: report });
    await untilServerTime(at);
    expect(await q.claim(1)).toHaveLength(1);
    await sleep(80);
    expect(await q.reap(10, 0, 1)).toBe(1);
    expect(await q.get(`crash:${at}`)).toMatchObject({ state: "awaiting", attempts: 0 });
    expect((await q.listDropped()).items).toEqual([]);
  });

  it("moves past a window that a worker without startScheduledRun ran and acked", async () => {
    const q = queue();
    const at = await q.schedule("old", { every: { ms: 300 }, item: report });
    await untilServerTime(at);
    const [run] = await q.claim(1);
    expect(run?.id).toBe(`old:${at}`);
    // In flight and not fired yet: the same rule keeps the window.
    expect(await q.schedule("old", { every: { ms: 300 }, item: report })).toBe(at);
    // A beta.2 worker acks the run without firing its window.
    expect(await q.ack(run.id, run.token)).toBe(true);
    const next = await q.schedule("old", { every: { ms: 300 }, item: report });
    expect(next).toBeGreaterThan(at);
    expect(await q.get(`old:${at}`)).toBeNull();
    expect(await q.get(`old:${next}`)).not.toBeNull();
    expect(await q.listSchedules()).toEqual([
      { key: "old", every: { ms: 300 }, nextRunAt: next, lastRunAt: at },
    ]);
  });

  it("replaces the rule and moves the pending run; the same rule keeps it", async () => {
    const q = queue();
    const far = await q.schedule("move", { every: { ms: 600_000 }, item: report });
    expect(await q.schedule("move", { every: { ms: 600_000 }, item: report })).toBe(far);
    expect(
      await q.schedule("move", { every: { ms: 600_000 }, item: { ...report, payload: "v2" } }),
    ).toBe(far);
    expect(await q.get(`move:${far}`)).toMatchObject({ payload: "v2" });
    const near = await q.schedule("move", { every: { ms: 150 }, item: report });
    expect(near).toBeLessThan(far);
    expect((await q.list("deferred")).items.map((i) => i.id)).toEqual([`move:${near}`]);
    expect(await q.listSchedules()).toEqual([
      { key: "move", every: { ms: 150 }, nextRunAt: near, lastRunAt: null },
    ]);
    const { seen } = startWorker({});
    await until(() => seen.length >= 1);
    expect(seen[0]?.id).toBe(`move:${near}`);
  });

  it("removes a schedule and its pending run", async () => {
    const q = queue();
    const at = await q.schedule("gone", { every: { ms: 100 }, item: report });
    expect(await q.unschedule("gone")).toBe(true);
    expect(await q.unschedule("gone")).toBe(false);
    expect(await q.get(`gone:${at}`)).toBeNull();
    expect(await q.listSchedules()).toEqual([]);
    expect((await q.stats()).schedules).toBe(0);
    const { seen } = startWorker({});
    await sleep(300);
    expect(seen).toEqual([]);
  });

  it("skips a claimed run whose schedule was removed or replaced before it fired", async () => {
    const q = queue();
    const at = await q.schedule("late", { every: { ms: 300 }, item: report });
    await untilServerTime(at);
    const [run] = await q.claim(1);
    expect(await q.unschedule("late")).toBe(true);
    expect(await q.startScheduledRun(run)).toBe("skipped");
    expect(await q.get(run.id)).toBeNull();

    const next = await q.schedule("late", { every: { ms: 50 }, item: report });
    await untilServerTime(next);
    const [claimed] = await q.claim(1);
    await q.schedule("late", { every: { ms: 60_000 }, item: report });
    expect(await q.startScheduledRun(claimed)).toBe("skipped");
    expect((await q.list("deferred")).items).toHaveLength(1);
    expect((await q.stats()).counters.done).toBe(0);
  });

  it("reports a skipped run to onSettled without running the handler", async () => {
    const own = defineGroupedCommands(new Redis(url));
    const q = queue({}, own);
    await q.schedule("hook", { every: { ms: 100 }, item: report });
    const start = q.startScheduledRun.bind(q);
    // The schedule goes away between the claim and the firing of its window.
    q.startScheduledRun = async (item) => {
      await q.unschedule("hook");
      return start(item);
    };
    const settled: Array<GroupedSettledEvent> = [];
    const { seen } = startWorker({ queue: q, onSettled: (event) => settled.push(event) });
    cleanups.push(async () => {
      await own.quit();
    });
    await until(() => settled.length >= 1);
    expect(settled[0]?.outcome).toBe("skipped");
    expect(seen).toEqual([]);
  });

  it("puts a subgroup's next item first when the pending run left it", async () => {
    const q = queue({ ordered: true });
    await q.schedule("head", { every: { ms: 600_000 }, item: report });
    await q.add({ id: "behind", ...report });
    expect(await q.claim(1)).toEqual([]);
    await q.unschedule("head");
    expect((await q.claim(1)).map((i) => i.id)).toEqual(["behind"]);
  });

  it("leaves the subgroup's other items when the pending run is not its head", async () => {
    const q = queue({ ordered: true });
    await q.add({ id: "first", ...report, delayMs: 100 });
    await q.schedule("tail", { every: { ms: 600_000 }, item: report });
    await q.unschedule("tail");
    await sleep(120);
    expect((await q.claim(5)).map((i) => i.id)).toEqual(["first"]);
    expect((await q.stats()).groups).toBe(0);
  });

  it("defers a run whose next window can't be computed, keeping the schedule", async () => {
    const q = queue();
    const at = await q.schedule("broken", { every: { ms: 50 }, item: report });
    await redis.hset(
      "gq:{s}:sched:broken",
      "every",
      JSON.stringify({ cron: "not a rule", tz: "UTC" }),
    );
    const settled: Array<GroupedSettledEvent> = [];
    const { seen } = startWorker({ onSettled: (event) => settled.push(event) });
    await until(() => settled.length >= 1);
    expect(settled[0]?.outcome).toBe("deferred");
    expect(seen).toEqual([]);
    expect(await q.get(`broken:${at}`)).toMatchObject({ state: "deferred", attempts: 0 });
  });

  it("runs a cron schedule", async () => {
    const q = queue();
    const first = await q.schedule("cron", { every: { cron: "* * * * * *" }, item: report });
    expect(first % 1000).toBe(0);
    const { seen } = startWorker({});
    await until(() => seen.length >= 2, 4000);
    expect(runTimes(seen, "cron").slice(0, 2)).toEqual([first, first + 1000]);
    expect((await q.listSchedules())[0]?.every).toEqual({ cron: "* * * * * *", tz: "UTC" });
  });

  it.each([
    { kind: "ms", shiftMs: 60_000, every: { ms: 3_600_000 } },
    { kind: "ms", shiftMs: -60_000, every: { ms: 3_600_000 } },
    { kind: "cron", shiftMs: 60_000, every: { cron: "*/10 * * * * *" } },
    { kind: "cron", shiftMs: -60_000, every: { cron: "*/10 * * * * *" } },
  ])(
    "puts the first $kind run on Valkey's clock with the host's $shiftMs ms off",
    async ({ shiftMs, every }) => {
      const q = queue();
      const hostNow = Date.now.bind(Date);
      const before = await serverNowMs();
      vi.spyOn(Date, "now").mockImplementation(() => hostNow() + shiftMs);
      let first;
      try {
        first = await q.schedule(`shift${shiftMs}`, { every, item: report });
      } finally {
        vi.restoreAllMocks();
      }
      const after = await serverNowMs();
      expect(first).toBeGreaterThanOrEqual(await nextRunAfter(every, before, before));
      expect(first).toBeLessThanOrEqual(await nextRunAfter(every, after, after));
    },
  );

  it("rejects a bad rule, time zone, key or cost", async () => {
    const q = queue();
    await expect(q.schedule("", { every: { ms: 1 }, item: report })).rejects.toThrow(/key/);
    await expect(q.schedule("k", { every: { ms: 0 }, item: report })).rejects.toThrow(/ms >= 1/);
    await expect(q.schedule("k", { every: { cron: " " }, item: report })).rejects.toThrow(/cron/);
    await expect(
      q.schedule("k", { every: { cron: "0 9 * * *", tz: "Mars/Olympus" }, item: report }),
    ).rejects.toThrow(/time zone/);
    await expect(q.schedule("k", { every: { cron: "bad" }, item: report })).rejects.toThrow(
      /invalid cron rule/,
    );
    await expect(
      q.schedule("k", { every: { ms: 10 }, item: { ...report, cost: -1 } }),
    ).rejects.toThrow(/cost/);
    expect(await q.listSchedules()).toEqual([]);
  });

  it("puts each schedule's runs in a subgroup of their own unless the caller names one", async () => {
    const q = queue();
    const own = await q.schedule("own", {
      every: { ms: 600_000 },
      item: { group: "g", payload: "" },
    });
    const named = await q.schedule("named", { every: { ms: 600_000 }, item: report });
    expect(await q.get(`own:${own}`)).toMatchObject({ group: "g", sub: "schedule:own" });
    expect(await q.get(`named:${named}`)).toMatchObject({ sub: "daily" });
  });

  it("lists every schedule across pages, next run first", async () => {
    const q = queue();
    for (let i = 0; i < 1005; i++) {
      await q.schedule(`k${i}`, { every: { ms: 600_000 + i }, item: report });
    }
    const all = await q.listSchedules();
    expect(all).toHaveLength(1005);
    expect(new Set(all.map((s) => s.key)).size).toBe(1005);
    expect(all.map((s) => s.nextRunAt)).toEqual(
      all.map((s) => s.nextRunAt).toSorted((a, b) => a - b),
    );
  });
});

const at = (iso: string) => Date.parse(iso);

async function series(cron: string, tz: string, from: string, n: number): Promise<Array<string>> {
  const out: Array<string> = [];
  let t = at(from);
  for (let i = 0; i < n; i++) {
    t = await nextRunAfter({ cron, tz }, t, t);
    out.push(new Date(t).toISOString());
  }
  return out;
}

describe("nextRunAfter", () => {
  it("keeps an ms schedule's phase and collapses missed windows into one", async () => {
    expect(await nextRunAfter({ ms: 100 }, 1000, 1000)).toBe(1100);
    expect(await nextRunAfter({ ms: 100 }, 1000, 1099)).toBe(1100);
    expect(await nextRunAfter({ ms: 100 }, 1000, 1100)).toBe(1200);
    expect(await nextRunAfter({ ms: 100 }, 1000, 1550)).toBe(1600);
  });

  it("is strictly after a time that is itself a window", async () => {
    const nine = at("2026-06-01T09:00:00Z");
    expect(await nextRunAfter({ cron: "0 9 * * *", tz: "UTC" }, nine, nine)).toBe(
      at("2026-06-02T09:00:00Z"),
    );
  });

  it("keeps 9:00 local across Berlin's spring change (23 hours apart in UTC)", async () => {
    expect(await series("0 9 * * *", "Europe/Berlin", "2026-03-27T12:00:00Z", 3)).toEqual([
      "2026-03-28T08:00:00.000Z",
      "2026-03-29T07:00:00.000Z",
      "2026-03-30T07:00:00.000Z",
    ]);
  });

  it("fires a time skipped by New York's spring change once, an hour later", async () => {
    expect(await series("30 2 * * *", "America/New_York", "2026-03-07T12:00:00Z", 3)).toEqual([
      "2026-03-08T07:30:00.000Z",
      "2026-03-09T06:30:00.000Z",
      "2026-03-10T06:30:00.000Z",
    ]);
  });

  it("fires a time repeated by New York's fall change once", async () => {
    expect(await series("30 1 * * *", "America/New_York", "2026-10-31T12:00:00Z", 2)).toEqual([
      "2026-11-01T05:30:00.000Z",
      "2026-11-02T06:30:00.000Z",
    ]);
  });
});
