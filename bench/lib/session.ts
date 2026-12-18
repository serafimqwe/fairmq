/**
 * The orchestrator: every driver runs every workload, in interleaved rounds, each run on a fresh
 * Valkey after a discarded warm-up. It talks to the libraries only through their drivers.
 */
import { setTimeout as sleep } from "node:timers/promises";
import type { Redis } from "ioredis";
import type { BenchItem, Driver, Feature, Producer, QueueSpec } from "../drivers/types.js";
import { feedOpenLoop } from "./feed.js";
import {
  diff,
  earlyStarts,
  latency,
  median,
  memoryInfo,
  orderViolations,
  rateAccuracy,
  round,
  snapshot,
  watchSlowCommands,
} from "./metrics.js";
import type {
  EarlyStarts,
  ItemRecord,
  Latency,
  MemoryInfo,
  RateAccuracy,
  Slowest,
  ValkeyDelta,
} from "./metrics.js";
import { spawnWorker } from "./procs.js";
import type { WorkerProcess } from "./procs.js";
import {
  BIG_TENANT,
  DRAIN_TIMEOUT_MS,
  makeItem,
  now,
  scaleWorkload,
  tenantItem,
  WARMUP_SHARE,
} from "./workload.js";
import type { Feed, Workload } from "./workload.js";

export const RESULT_SCHEMA = 1;

/** Items added concurrently by the orchestrator, for every library alike. */
export const ADDS_IN_FLIGHT = 2000;

/** How often the noisy neighbor's backlog is topped up to its size. */
const REFILL_EVERY_MS = 50;

export interface RunContext {
  url: string;
  admin: Redis;
  /** Multiplies item counts and durations; 1 is the methodology's workload. */
  scale: number;
  workerCpus?: string;
}

interface RunHeader {
  schema: typeof RESULT_SCHEMA;
  workload: string;
  title: string;
  driver: string;
  driverVersion: string;
  round: number;
  /** Position of the driver within its round, which rotates between rounds. */
  position: number;
  scale: number;
}

export interface UnsupportedResult extends RunHeader {
  supported: false;
  missing: Array<Feature>;
  /** Where each missing feature is (or isn't) documented, for the report's `not supported` cell. */
  docs: Partial<Record<Feature, string>>;
}

export interface SupportedResult extends RunHeader {
  supported: true;
  /** False when the drain hit the timeout before every item was done. */
  complete: boolean;
  workers: { processes: number; concurrency: number; workMs: number; pinned: boolean };
  produced: number;
  items: number;
  /** Last handler end − first handler start. */
  seconds: number;
  wallSeconds: number;
  throughput: number;
  addsPerSecond: number | null;
  valkey: ValkeyDelta & {
    cpuMsPer1k: number | null;
    commandsPerItem: number | null;
    /** `EVAL`, `EVALSHA` and `FCALL` calls: round trips for a library built on scripts. */
    scriptsPerItem: number | null;
    netBytesPerItem: number | null;
    cpuMsPerSecond: number;
    commandsPerSecond: number;
    netBytesPerSecond: number;
  };
  client: { cpuMs: number; cpuMsPer1k: number | null; cpuMsPerSecond: number };
  latencyMs: Latency | null;
  /** Items started before their due time; excluded from `latencyMs`. */
  earlyStarts: EarlyStarts;
  orderViolations?: number;
  rate?: RateAccuracy | null;
  /** Runs without workers (`memory`, `produce`). */
  adds?: AddsResult;
  memory?: MemoryResult;
  /** `noisy`: latency of the small tenants and of the noisy one, apart. */
  tenants?: { small: Latency | null; big: Latency | null };
  /** `open` and `noisy`: the schedule the producer kept. */
  schedule?: ScheduleResult;
}

export interface AddsResult {
  count: number;
  /** Items per call of the batch API; null: one add per item, `ADDS_IN_FLIGHT` in flight. */
  batch: number | null;
  perSecond: number;
  valkeyCpuMsPer1k: number;
  commandsPerAdd: number;
  netBytesPerAdd: number;
  /** The orchestrator's CPU while adding: the producer's client side. */
  clientCpuMsPer1k: number;
  /** The longest single command while adding (`SLOWLOG`). */
  slowest: Slowest;
}

export interface MemoryResult {
  /** Δ `used_memory` / items, with the backlog loaded and no workers. */
  bytesPerItem: number;
  usedBefore: number;
  usedAfter: number;
  /** `used_memory_peak` after the adds. */
  peak: number;
}

export interface ScheduleResult {
  /** Items the producer sends per second, whatever the queue does. */
  ratePerSecond: number;
  /** For a rate set as a share: of which workload's median throughput, and how it was found. */
  share?: number;
  of?: string;
  baseline?: number;
  baselineFrom?: "session" | "calibration";
  /** The longest an item waited past its scheduled time before the producer sent it. */
  maxLagMs: number | null;
}

export type RunResult = SupportedResult | UnsupportedResult;

export function missingFeatures(driver: Driver, workload: Workload): Array<Feature> {
  return workload.requires.filter((f) => !driver.supports.has(f));
}

/** Round `r` runs the drivers rotated by `r` (A B C, B C A, C A B…), so drift hits all alike. */
export function interleave<T>(items: ReadonlyArray<T>, rounds: number): Array<Array<T>> {
  return Array.from({ length: rounds }, (_, r) =>
    items.map((_, i) => items[(i + r) % items.length]),
  );
}

/** A driver's throughput on a reference workload, which an `open` feed takes a share of. */
type Baseline = (
  driver: Driver,
  key: string,
) => Promise<{ throughput: number; from: "session" | "calibration" }>;

export async function runSession(opts: {
  drivers: ReadonlyArray<Driver>;
  workloads: ReadonlyArray<Workload>;
  rounds: number;
  ctx: RunContext;
  onResult: (result: RunResult) => void;
  /** Where an `open` feed finds the workload it takes a share of; defaults to `workloads`. */
  catalog?: ReadonlyArray<Workload>;
}): Promise<Array<RunResult>> {
  const results: Array<RunResult> = [];
  const calibrated = new Map<string, number>();
  const baseline: Baseline = async (driver, key) => {
    const runs = results.filter(
      (r): r is SupportedResult =>
        r.supported && r.complete && r.items > 0 && r.driver === driver.name && r.workload === key,
    );
    const mid = median(runs.map((r) => r.throughput));
    if (mid !== undefined) {
      return { throughput: mid, from: "session" };
    }
    const id = `${driver.name}/${key}`;
    let throughput = calibrated.get(id);
    if (throughput === undefined) {
      throughput = await calibrate(driver, key, opts.catalog ?? opts.workloads, opts.ctx, baseline);
      calibrated.set(id, throughput);
    }
    return { throughput, from: "calibration" };
  };
  for (const workload of opts.workloads) {
    const plan = interleave(opts.drivers, opts.rounds);
    for (const [r, order] of plan.entries()) {
      for (const [position, driver] of order.entries()) {
        const header: RunHeader = {
          schema: RESULT_SCHEMA,
          workload: workload.key,
          title: workload.title,
          driver: driver.name,
          driverVersion: driver.version,
          round: r + 1,
          position: position + 1,
          scale: opts.ctx.scale,
        };
        const result = await runOnce(driver, workload, header, opts.ctx, baseline);
        results.push(result);
        opts.onResult(result);
      }
    }
  }
  return results;
}

/** One unrecorded run of the reference workload, when the session doesn't include it. */
async function calibrate(
  driver: Driver,
  key: string,
  catalog: ReadonlyArray<Workload>,
  ctx: RunContext,
  baseline: Baseline,
): Promise<number> {
  const reference = catalog.find((w) => w.key === key);
  if (reference === undefined) {
    throw new Error(`no workload ${key} to calibrate the open feed against`);
  }
  const header: RunHeader = {
    schema: RESULT_SCHEMA,
    workload: key,
    title: reference.title,
    driver: driver.name,
    driverVersion: driver.version,
    round: 0,
    position: 1,
    scale: ctx.scale,
  };
  const result = await runOnce(driver, reference, header, ctx, baseline);
  if (!result.supported || !result.complete || result.items === 0) {
    throw new Error(`${driver.name} could not run ${key} to calibrate the open feed`);
  }
  return result.throughput;
}

async function runOnce(
  driver: Driver,
  workload: Workload,
  header: RunHeader,
  ctx: RunContext,
  baseline: Baseline,
): Promise<RunResult> {
  const missing = missingFeatures(driver, workload);
  if (missing.length > 0) {
    const docs: Partial<Record<Feature, string>> = {};
    for (const f of missing) {
      if (driver.docs[f] !== undefined) {
        docs[f] = driver.docs[f];
      }
    }
    return { ...header, supported: false, missing, docs };
  }
  let w = scaleWorkload(workload, ctx.scale);
  let schedule: Omit<ScheduleResult, "maxLagMs"> | undefined;
  const { feed } = w;
  if (feed.mode === "open" && feed.share !== undefined && feed.of !== undefined) {
    const base = await baseline(driver, feed.of);
    const ratePerSecond = Math.max(1, Math.round(feed.share * base.throughput));
    w = { ...w, feed: { ...feed, ratePerSecond } };
    schedule = {
      ratePerSecond,
      share: feed.share,
      of: feed.of,
      baseline: base.throughput,
      baselineFrom: base.from,
    };
  }
  await freshState(ctx.admin);
  if (w.workers.processes === 0) {
    await producePhase(driver, scaleWorkload(w, WARMUP_SHARE), ctx, `bench-${w.key}-warmup`);
    return measureAdds(driver, w, ctx, header);
  }
  const procs = await Promise.all(
    Array.from({ length: w.workers.processes }, () => spawnWorker(driver.name, ctx.workerCpus)),
  );
  try {
    await runPhase(driver, scaleWorkload(w, WARMUP_SHARE), procs, ctx, `bench-${w.key}-warmup`);
    return await measure(driver, w, procs, ctx, { header, schedule });
  } finally {
    await Promise.all(procs.map((p) => p.exit()));
  }
}

/** Fairness rule 1: nothing a previous run left (keys, scripts, counters) reaches the next one. */
async function freshState(admin: Redis): Promise<void> {
  // SYNC: Valkey flushes in the background by default and Redis doesn't; the memory must be free now.
  await admin.flushall("SYNC");
  await admin.script("FLUSH");
  await admin.config("RESETSTAT");
}

interface Phase {
  produced: number;
  addMs: number | null;
  startedAt: number;
  endedAt: number;
  complete: boolean;
  delta: ValkeyDelta;
  clientCpuMs: number;
  records: Array<ItemRecord>;
  maxLagMs: number | null;
}

type MakeItem = (i: number, at: number) => BenchItem;

const everyRecord = (): boolean => true;
const smallTenants = (r: ItemRecord): boolean => r[0] !== BIG_TENANT;

async function runPhase(
  driver: Driver,
  w: Workload,
  procs: ReadonlyArray<WorkerProcess>,
  ctx: RunContext,
  queueName: string,
): Promise<Phase> {
  const queue: QueueSpec = { name: queueName, ...w.queue };
  const producer = await driver.producer({ url: ctx.url, queue });
  // Its own connection, so the noisy tenant's refills never queue ahead of the small tenants' adds.
  const noisy = w.feed.mode === "noisy" ? await driver.producer({ url: ctx.url, queue }) : null;
  const item: MakeItem = (i, at) => makeItem(w, i, queueName, at);
  const bigItem: MakeItem = (i, at) => tenantItem(BIG_TENANT, `${queueName}b${i}`, at);
  let produced = 0;
  let addMs: number | null = null;
  let maxLagMs: number | null = null;
  try {
    if (w.feed.mode === "backlog") {
      const t = now();
      produced = await feedBacklog(producer, w.items.count, item, w.feed.batch);
      addMs = produced > 0 ? now() - t : null;
    }
    if (noisy) {
      produced = await feedBacklog(noisy, w.items.count, bigItem);
    }
    const config = { url: ctx.url, queue, concurrency: w.workers.concurrency };
    const start = () => Promise.all(procs.map((p) => p.start(config, w.workers.workMs)));
    // A waiting backlog drains as soon as workers start; with none, their startup is not the load.
    const waiting = produced > 0;
    if (!waiting) {
      await start();
    }
    const before = await snapshot(ctx.admin);
    const startedAt = now();
    if (waiting) {
      await start();
    }
    let target = produced;
    let counts: (r: ItemRecord) => boolean = everyRecord;
    const t = now();
    if (w.feed.mode === "live") {
      produced = await feedLive(producer, w.items.count, item, w.feed);
      target = produced;
    }
    if (w.feed.mode === "open") {
      const loop = await feedOpenLoop(producer, {
        ratePerSecond: w.feed.ratePerSecond ?? 0,
        durationMs: w.durationMs ?? 0,
        item,
      });
      produced = target = loop.produced;
      maxLagMs = loop.maxLagMs;
    }
    if (w.feed.mode === "noisy" && noisy) {
      const fed = await feedNoisy(producer, noisy, { w, feed: w.feed, procs, bigItem, queueName });
      produced += fed.small + fed.refilled;
      target = fed.small;
      counts = smallTenants;
      maxLagMs = fed.maxLagMs;
    }
    if (w.feed.mode !== "backlog") {
      addMs = produced > 0 ? now() - t : null;
    }
    const complete = await waitForEnd(w, procs, target, counts, startedAt);
    const after = await snapshot(ctx.admin);
    const endedAt = now();
    const stopped = await Promise.all(procs.map((p) => p.stop()));
    return {
      produced,
      addMs,
      startedAt,
      endedAt,
      complete,
      delta: diff(before, after),
      clientCpuMs: stopped.reduce((sum, s) => sum + s.cpuMs, 0),
      records: procs.flatMap((p) => p.records),
      maxLagMs,
    };
  } finally {
    await Promise.all([producer.close(), noisy?.close()]);
  }
}

async function feedBacklog(
  producer: Producer,
  count: number,
  item: MakeItem,
  batch?: number,
): Promise<number> {
  for (let from = 0; from < count; from += ADDS_IN_FLIGHT) {
    const at = now();
    const to = Math.min(count, from + ADDS_IN_FLIGHT);
    const items = Array.from({ length: to - from }, (_, k) => item(from + k, at));
    await producer.produce(items, batch === undefined ? undefined : { batch });
  }
  return count;
}

async function feedLive(
  producer: Producer,
  count: number,
  item: MakeItem,
  feed: { perTick: number; tickMs: number },
): Promise<number> {
  for (let from = 0; from < count; from += feed.perTick) {
    const to = Math.min(count, from + feed.perTick);
    const at = now();
    await producer.produce(Array.from({ length: to - from }, (_, k) => item(from + k, at)));
    await sleep(feed.tickMs);
  }
  return count;
}

/** The small tenants' open loop, while the noisy tenant's backlog is kept at `items.count`. */
async function feedNoisy(
  small: Producer,
  big: Producer,
  run: {
    w: Workload;
    feed: Extract<Feed, { mode: "noisy" }>;
    procs: ReadonlyArray<WorkerProcess>;
    bigItem: MakeItem;
    queueName: string;
  },
): Promise<{ small: number; refilled: number; maxLagMs: number }> {
  const { w, feed, procs, bigItem, queueName: prefix } = run;
  const bigDone = doneCounter(procs, (r) => r[0] === BIG_TENANT);
  let queued = w.items.count;
  let feeding = true;
  const refill = async () => {
    while (feeding) {
      const missing = w.items.count - (queued - bigDone());
      if (missing > 0) {
        const from = queued;
        await feedBacklog(big, missing, (i, at) => bigItem(from + i, at));
        queued += missing;
      }
      await sleep(REFILL_EVERY_MS);
    }
  };
  const refilling = refill();
  // Rethrown by the `await` below; until then a rejection must not crash the process.
  refilling.catch(() => undefined);
  try {
    const loop = await feedOpenLoop(small, {
      ratePerSecond: feed.tenants * feed.perSecond,
      durationMs: w.durationMs ?? 0,
      item: (k, at) => tenantItem(`t${k % feed.tenants}`, `${prefix}t${k}`, at),
    });
    return { small: loop.produced, refilled: queued - w.items.count, maxLagMs: loop.maxLagMs };
  } finally {
    feeding = false;
    await refilling;
  }
}

/** Counts the records that match as they arrive, without rescanning the ones it has seen. */
function doneCounter(
  procs: ReadonlyArray<WorkerProcess>,
  counts: (r: ItemRecord) => boolean,
): () => number {
  const seen = procs.map(() => 0);
  let done = 0;
  return () => {
    for (const [i, p] of procs.entries()) {
      for (; seen[i] < p.records.length; seen[i]++) {
        if (counts(p.records[seen[i]])) {
          done++;
        }
      }
    }
    return done;
  };
}

async function waitForEnd(
  w: Workload,
  procs: ReadonlyArray<WorkerProcess>,
  target: number,
  counts: (r: ItemRecord) => boolean,
  startedAt: number,
): Promise<boolean> {
  const timed = w.feed.mode === "backlog" || w.feed.mode === "live";
  if (timed && w.durationMs !== undefined) {
    await sleep(Math.max(0, w.durationMs - (now() - startedAt)));
    return true;
  }
  // An open feed drains what it scheduled: an item left out would hide the latency's tail.
  const done = doneCounter(procs, counts);
  const deadline = startedAt + (w.durationMs ?? 0) + DRAIN_TIMEOUT_MS;
  while (done() < target && now() < deadline) {
    await sleep(20);
  }
  return done() >= target;
}

interface AddsPhase {
  produced: number;
  addMs: number;
  clientCpuMs: number;
  delta: ValkeyDelta;
  memoryBefore: MemoryInfo;
  memoryAfter: MemoryInfo;
  slowest: Slowest;
}

/** Adds the backlog with no worker running, measuring Valkey's memory and its longest command. */
async function producePhase(
  driver: Driver,
  w: Workload,
  ctx: RunContext,
  queueName: string,
): Promise<AddsPhase> {
  const batch = w.feed.mode === "backlog" ? w.feed.batch : undefined;
  const producer = await driver.producer({ url: ctx.url, queue: { name: queueName, ...w.queue } });
  try {
    const slow = await watchSlowCommands(ctx.admin);
    let slowest: Slowest | null = null;
    try {
      const memoryBefore = await memoryInfo(ctx.admin);
      const before = await snapshot(ctx.admin);
      const cpu = process.cpuUsage();
      const t = now();
      const produced = await feedBacklog(
        producer,
        w.items.count,
        (i, at) => makeItem(w, i, queueName, at),
        batch,
      );
      const addMs = now() - t;
      const used = process.cpuUsage(cpu);
      const after = await snapshot(ctx.admin);
      // The log holds copies of the slow commands' arguments: emptied before `used_memory` is read.
      slowest = await slow.stop();
      return {
        produced,
        addMs,
        clientCpuMs: (used.user + used.system) / 1000,
        delta: diff(before, after),
        memoryBefore,
        memoryAfter: await memoryInfo(ctx.admin),
        slowest,
      };
    } finally {
      if (slowest === null) {
        await slow.stop();
      }
    }
  } finally {
    await producer.close();
  }
}

async function measureAdds(
  driver: Driver,
  w: Workload,
  ctx: RunContext,
  header: RunHeader,
): Promise<SupportedResult> {
  const phase = await producePhase(driver, w, ctx, `bench-${w.key}`);
  const { produced, delta } = phase;
  const seconds = phase.addMs / 1000;
  const perAdd = (n: number, factor = 1) => (produced > 0 ? round((n / produced) * factor) : 0);
  return {
    ...header,
    supported: true,
    complete: true,
    workers: { ...w.workers, pinned: false },
    produced,
    items: 0,
    seconds: round(seconds, 3),
    wallSeconds: round(seconds, 3),
    throughput: 0,
    addsPerSecond: round(produced / Math.max(seconds, 0.001)),
    valkey: valkeyMetrics(delta, 0, seconds),
    client: { cpuMs: 0, cpuMsPer1k: null, cpuMsPerSecond: 0 },
    latencyMs: null,
    earlyStarts: { count: 0, maxMs: 0 },
    adds: {
      count: produced,
      batch: w.feed.mode === "backlog" ? (w.feed.batch ?? null) : null,
      perSecond: round(produced / Math.max(seconds, 0.001)),
      valkeyCpuMsPer1k: perAdd(delta.cpuMs, 1000),
      commandsPerAdd: perAdd(delta.commands),
      netBytesPerAdd: perAdd(delta.netBytes),
      clientCpuMsPer1k: perAdd(phase.clientCpuMs, 1000),
      slowest: phase.slowest,
    },
    memory: {
      bytesPerItem: perAdd(phase.memoryAfter.used - phase.memoryBefore.used),
      usedBefore: phase.memoryBefore.used,
      usedAfter: phase.memoryAfter.used,
      peak: phase.memoryAfter.peak,
    },
  };
}

function valkeyMetrics(
  delta: ValkeyDelta,
  items: number,
  wallSeconds: number,
): SupportedResult["valkey"] {
  const perItem = (n: number, factor = 1) => (items > 0 ? round((n / items) * factor) : null);
  const perSecond = (n: number) => round(n / Math.max(wallSeconds, 0.001));
  return {
    ...delta,
    cpuMs: round(delta.cpuMs),
    cpuMsPer1k: perItem(delta.cpuMs, 1000),
    commandsPerItem: perItem(delta.commands),
    scriptsPerItem: perItem(scriptCalls(delta.calls)),
    netBytesPerItem: perItem(delta.netBytes),
    cpuMsPerSecond: perSecond(delta.cpuMs),
    commandsPerSecond: perSecond(delta.commands),
    netBytesPerSecond: perSecond(delta.netBytes),
  };
}

async function measure(
  driver: Driver,
  w: Workload,
  procs: ReadonlyArray<WorkerProcess>,
  ctx: RunContext,
  run: { header: RunHeader; schedule?: Omit<ScheduleResult, "maxLagMs"> },
): Promise<SupportedResult> {
  const { header, schedule } = run;
  const phase = await runPhase(driver, w, procs, ctx, `bench-${w.key}`);
  const { records, delta } = phase;
  const items = records.length;
  const wallSeconds = (phase.endedAt - phase.startedAt) / 1000;
  const span = timeSpan(records);
  const firstStart = span?.firstStart ?? phase.startedAt;
  const seconds = span ? (span.lastEnd - span.firstStart) / 1000 : wallSeconds;
  const perItem = (n: number, factor = 1) => (items > 0 ? round((n / items) * factor) : null);
  const perSecond = (n: number) => round(n / wallSeconds);
  const result: SupportedResult = {
    ...header,
    supported: true,
    complete: phase.complete,
    workers: { ...w.workers, pinned: procs.every((p) => p.pinned) },
    produced: phase.produced,
    items,
    seconds: round(seconds, 3),
    wallSeconds: round(wallSeconds, 3),
    throughput: round(items / Math.max(seconds, 0.001)),
    addsPerSecond: phase.addMs === null ? null : round(phase.produced / (phase.addMs / 1000)),
    valkey: valkeyMetrics(delta, items, wallSeconds),
    client: {
      cpuMs: round(phase.clientCpuMs),
      cpuMsPer1k: perItem(phase.clientCpuMs, 1000),
      cpuMsPerSecond: perSecond(phase.clientCpuMs),
    },
    latencyMs: latency(records),
    earlyStarts: earlyStarts(records),
  };
  if (w.queue.ordered) {
    result.orderViolations = orderViolations(records);
  }
  if (w.queue.ratePerSecond !== undefined && items > 0) {
    // Past the first second, the initial burst no longer counts in the achieved rate.
    const skip = Math.min(1000, (seconds * 1000) / 4);
    const to = span?.lastStart ?? phase.endedAt;
    result.rate = rateAccuracy(records, w.queue.ratePerSecond, { from: firstStart + skip, to });
  }
  if (w.feed.mode === "noisy") {
    result.tenants = {
      small: latency(records.filter(smallTenants)),
      big: latency(records.filter((r) => r[0] === BIG_TENANT)),
    };
    const ratePerSecond = w.feed.tenants * w.feed.perSecond;
    result.schedule = { ratePerSecond, maxLagMs: phase.maxLagMs };
  }
  if (w.feed.mode === "open") {
    const ratePerSecond = w.feed.ratePerSecond ?? 0;
    result.schedule = { ratePerSecond, ...schedule, maxLagMs: phase.maxLagMs };
  }
  return result;
}

function scriptCalls(calls: Record<string, number>): number {
  return ["eval", "evalsha", "eval_ro", "evalsha_ro", "fcall", "fcall_ro"].reduce(
    (sum, name) => sum + (calls[name] ?? 0),
    0,
  );
}

/** A loop, not `Math.min(...xs)`: 100k arguments come close to the call stack's limit. */
function timeSpan(
  records: ReadonlyArray<ItemRecord>,
): { firstStart: number; lastStart: number; lastEnd: number } | null {
  if (records.length === 0) {
    return null;
  }
  let firstStart = Infinity;
  let lastStart = -Infinity;
  let lastEnd = -Infinity;
  for (const r of records) {
    firstStart = Math.min(firstStart, r[4]);
    lastStart = Math.max(lastStart, r[4]);
    lastEnd = Math.max(lastEnd, r[5]);
  }
  return { firstStart, lastStart, lastEnd };
}
