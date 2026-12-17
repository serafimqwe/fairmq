/**
 * fairqueue load test. Each scenario starts from an empty Valkey, spins up
 * worker processes (`bench/proc.ts`) and measures, from the outside:
 *
 * - throughput: items per second between the first start and the last end;
 * - Valkey round trips: script calls and blocking waits per item, read from
 *   `INFO commandstats` before and after;
 * - Valkey CPU per thousand items (`INFO cpu`): this is what limits scale,
 *   since every `claim` runs on the single scripting thread;
 * - deferred item lateness: actual start minus the due time;
 * - order: in ordered mode, no item of a conversation starts before the
 *   previous one finishes;
 * - rate: items per second for each group with a bucket, against the
 *   requested rate.
 *
 *   REDIS_URL=redis://localhost:6390 pnpm bench <label> [scenario…]
 */
import { setTimeout as sleep } from "node:timers/promises";
import { fork } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import { Redis } from "ioredis";
import { defineGroupedCommands, GroupedQueue } from "../src/index.js";
import type { GroupedQueueOptions } from "../src/index.js";
import type { ItemPayload, ItemRecord, ProcConfig } from "./proc.js";

const VALKEY_URL = process.env.REDIS_URL ?? "redis://localhost:6390";
const label = process.argv[2] ?? "run";
const only = process.argv.slice(3);

type WorkerSetup = Omit<ProcConfig, "url" | "name">;

interface Scenario {
  key: string;
  title: string;
  procs: number;
  proc: WorkerSetup;
  /** Fills the queue before the workers start (`backlog`) or while they run (`live`). */
  produce: (queue: GroupedQueue) => Promise<number>;
  feed: "backlog" | "live";
  /** Without `durationMs`, the scenario ends when every produced item has finished. */
  durationMs?: number;
}

function payload(q: number, dueInMs = 0): string {
  const p: ItemPayload = { q, d: Date.now() + dueInMs };
  return JSON.stringify(p);
}

async function addAll(
  queue: GroupedQueue,
  n: number,
  placeOf: (i: number) => { group: string; sub: string },
): Promise<number> {
  const CHUNK = 2000;
  for (let from = 0; from < n; from += CHUNK) {
    const batch: Array<Promise<boolean>> = [];
    for (let i = from; i < Math.min(n, from + CHUNK); i++) {
      const { group, sub } = placeOf(i);
      batch.push(queue.add({ id: `i${i}`, group, sub, payload: payload(i) }));
    }
    await Promise.all(batch);
  }
  return n;
}

const SCENARIOS: Array<Scenario> = [
  {
    key: "drain-free",
    title: "100k unordered items, 1,000 groups, 4 processes × 64",
    procs: 4,
    proc: { ordered: false, concurrency: 64, workMs: 1, leaseMs: 30_000 },
    feed: "backlog",
    produce: (q) => addAll(q, 100_000, (i) => ({ group: `g${i % 1000}`, sub: `s${i}` })),
  },
  {
    key: "drain-ordered",
    title: "100k ordered items, 5,000 conversations in 500 groups, 4 processes × 64",
    procs: 4,
    proc: { ordered: true, concurrency: 64, workMs: 1, leaseMs: 30_000 },
    feed: "backlog",
    produce: (q) => addAll(q, 100_000, (i) => ({ group: `g${i % 500}`, sub: `c${i % 5000}` })),
  },
  {
    key: "delayed",
    title: "3,000 items delayed 0 to 1 s arriving over 3 s, idle workers",
    procs: 4,
    proc: { ordered: false, concurrency: 16, workMs: 0, leaseMs: 30_000 },
    feed: "live",
    produce: async (q) => {
      const N = 3000;
      for (let i = 0; i < N; i++) {
        const delayMs = Math.floor(Math.random() * 1000);
        await q.add({
          id: `d${i}`,
          group: `g${i % 300}`,
          sub: `s${i}`,
          payload: payload(i, delayMs),
          delayMs,
        });
        if (i % 10 === 9) {
          await sleep(10);
        }
      }
      return N;
    },
  },
  {
    key: "rate",
    title: "20 groups at 30/s with burst 2, full queue, 6 s",
    procs: 2,
    proc: {
      ordered: false,
      concurrency: 32,
      workMs: 1,
      leaseMs: 30_000,
      ratePerSecond: 30,
      burst: 2,
    },
    feed: "backlog",
    durationMs: 6000,
    produce: (q) => addAll(q, 10_000, (i) => ({ group: `g${i % 20}`, sub: `s${i}` })),
  },
  {
    key: "idle",
    title: "4 processes × 64 idle for 5 s",
    procs: 4,
    proc: { ordered: false, concurrency: 64, workMs: 0, leaseMs: 30_000 },
    feed: "live",
    durationMs: 5000,
    produce: async () => 0,
  },
];

interface ValkeyCounters {
  scripts: number;
  blocking: number;
  cpuMs: number;
}

/** The `field:value` lines of an INFO reply. */
function infoFields(info: string): Map<string, string> {
  const fields = new Map<string, string>();
  for (const line of info.split("\r\n")) {
    const colon = line.indexOf(":");
    if (colon > 0) {
      fields.set(line.slice(0, colon), line.slice(colon + 1));
    }
  }
  return fields;
}

async function counters(redis: Redis): Promise<ValkeyCounters> {
  const stats = infoFields(await redis.info("commandstats"));
  const cpu = infoFields(await redis.info("cpu"));
  // cmdstat_evalsha:calls=12,usec=345,...
  const calls = (cmd: string) =>
    Number(/calls=(\d+)/.exec(stats.get(`cmdstat_${cmd}`) ?? "")?.[1] ?? 0);
  const num = (field: string) => Number(cpu.get(field) ?? 0);
  return {
    scripts: calls("evalsha") + calls("eval"),
    blocking: calls("blpop") + calls("bzpopmin"),
    cpuMs: (num("used_cpu_user") + num("used_cpu_sys")) * 1000,
  };
}

function pct(sorted: Array<number>, p: number): number {
  if (sorted.length === 0) {
    return 0;
  }
  return sorted[Math.min(sorted.length - 1, Math.floor((sorted.length * p) / 100))] ?? 0;
}

function spawn(config: ProcConfig): Promise<{ child: ChildProcess; records: Array<ItemRecord> }> {
  const records: Array<ItemRecord> = [];
  const child = fork(new URL("./proc.ts", import.meta.url).pathname, {
    execArgv: ["--import", "tsx"],
    env: { ...process.env, BENCH_CONFIG: JSON.stringify(config) },
  });
  return new Promise((resolve) => {
    child.on("message", (msg: Array<ItemRecord> | "ready") => {
      if (msg === "ready") {
        resolve({ child, records });
      } else {
        records.push(...msg);
      }
    });
  });
}

function stopProc(child: ChildProcess): Promise<void> {
  return new Promise((resolve) => {
    child.once("exit", () => resolve());
    child.send("stop");
  });
}

interface Result {
  key: string;
  title: string;
  items: number;
  seconds: number;
  itemsPerSecond: number;
  addsPerSecond: number;
  scriptsPerItem: number;
  blockingPerItem: number;
  valkeyCpuMsPer1k: number;
  scriptsPerSecond: number;
  blockingPerSecond: number;
  valkeyCpuMsPerSecond: number;
  lateness?: { p50: number; p99: number; max: number };
  orderViolations?: number;
  groupRate?: { target: number; min: number; avg: number; max: number };
}

async function run(s: Scenario): Promise<Result> {
  const admin = new Redis(VALKEY_URL);
  await admin.flushall();
  await admin.config("RESETSTAT");
  const name = `bench-${s.key}`;
  const queueOptions: GroupedQueueOptions = {
    name,
    ordered: s.proc.ordered,
    leaseMs: s.proc.leaseMs,
  };
  const queue = new GroupedQueue(defineGroupedCommands(new Redis(VALKEY_URL)), queueOptions);

  let produced = 0;
  let addSeconds = 0;
  if (s.feed === "backlog") {
    const t = Date.now();
    produced = await s.produce(queue);
    addSeconds = (Date.now() - t) / 1000;
  }
  const before = await counters(admin);
  const started = Date.now();
  const procs = await Promise.all(
    Array.from({ length: s.procs }, () => spawn({ ...s.proc, url: VALKEY_URL, name })),
  );
  const all = () => procs.flatMap((p) => p.records);
  if (s.feed === "live") {
    const t = Date.now();
    produced = await s.produce(queue);
    addSeconds = (Date.now() - t) / 1000;
  }
  if (s.durationMs !== undefined) {
    await sleep(s.durationMs - (Date.now() - started));
  } else {
    const deadline = Date.now() + 180_000;
    while (all().length < produced && Date.now() < deadline) {
      await sleep(50);
    }
  }
  const after = await counters(admin);
  const wall = (Date.now() - started) / 1000;
  await Promise.all(procs.map((p) => stopProc(p.child)));
  const records = all();

  const starts = records.map((r) => r[3]);
  const ends = records.map((r) => r[4]);
  const busy = records.length > 0 ? (Math.max(...ends) - Math.min(...starts)) / 1000 : wall;
  const items = Math.max(records.length, 1);
  const result: Result = {
    key: s.key,
    title: s.title,
    items: records.length,
    seconds: round(busy),
    itemsPerSecond: round(records.length / Math.max(busy, 0.001)),
    addsPerSecond: addSeconds > 0 ? round(produced / addSeconds) : 0,
    scriptsPerItem: round((after.scripts - before.scripts) / items),
    blockingPerItem: round((after.blocking - before.blocking) / items),
    valkeyCpuMsPer1k: round(((after.cpuMs - before.cpuMs) / items) * 1000),
    scriptsPerSecond: round((after.scripts - before.scripts) / wall),
    blockingPerSecond: round((after.blocking - before.blocking) / wall),
    valkeyCpuMsPerSecond: round((after.cpuMs - before.cpuMs) / wall),
  };

  if (s.key === "delayed") {
    const late = records.map((r) => r[3] - r[5]).toSorted((a, b) => a - b);
    result.lateness = { p50: pct(late, 50), p99: pct(late, 99), max: late.at(-1) ?? 0 };
  }
  if (s.proc.ordered) {
    const bySub = new Map<string, Array<ItemRecord>>();
    for (const r of records) {
      bySub.set(r[0], [...(bySub.get(r[0]) ?? []), r]);
    }
    let violations = 0;
    for (const list of bySub.values()) {
      list.sort((a, b) => a[2] - b[2]);
      for (let i = 1; i < list.length; i++) {
        const prev = list[i - 1];
        const cur = list[i];
        if (cur[3] < prev[4]) {
          violations++;
        }
      }
    }
    result.orderViolations = violations;
  }
  if (s.proc.ratePerSecond !== undefined) {
    const from = started + 1000;
    const to = Math.max(...ends);
    const byGroup = new Map<string, number>();
    for (const r of records) {
      if (r[3] >= from && r[3] <= to) {
        byGroup.set(r[1], (byGroup.get(r[1]) ?? 0) + 1);
      }
    }
    const rates = [...byGroup.values()].map((n) => n / ((to - from) / 1000));
    result.groupRate = {
      target: s.proc.ratePerSecond,
      min: round(Math.min(...rates)),
      avg: round(rates.reduce((a, b) => a + b, 0) / rates.length),
      max: round(Math.max(...rates)),
    };
  }
  admin.disconnect();
  return result;
}

function round(n: number): number {
  return Math.round(n * 100) / 100;
}

const results: Array<Result> = [];
for (const s of SCENARIOS) {
  if (only.length > 0 && !only.includes(s.key)) {
    continue;
  }
  const r = await run(s);
  results.push(r);
  console.log(`\n[${r.key}] ${r.title}`);
  console.log(JSON.stringify(r, null, 1).replaceAll(/\n\s*/g, " "));
}
mkdirSync(new URL("./results/", import.meta.url), { recursive: true });
writeFileSync(
  new URL(`./results/${label}.json`, import.meta.url),
  JSON.stringify(results, null, 2),
);
process.exit(0);
