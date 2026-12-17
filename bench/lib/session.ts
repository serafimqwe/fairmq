/**
 * The orchestrator: every driver runs every workload, in interleaved rounds, each run on a fresh
 * Valkey after a discarded warm-up. It talks to the libraries only through their drivers.
 */
import { setTimeout as sleep } from "node:timers/promises";
import type { Redis } from "ioredis";
import type { Driver, Feature, Producer, QueueSpec } from "../drivers/types.js";
import { diff, latency, orderViolations, rateAccuracy, round, snapshot } from "./metrics.js";
import type { ItemRecord, Latency, RateAccuracy, ValkeyDelta } from "./metrics.js";
import { spawnWorker } from "./procs.js";
import type { WorkerProcess } from "./procs.js";
import { DRAIN_TIMEOUT_MS, makeItem, now, scaleWorkload, WARMUP_SHARE } from "./workload.js";
import type { Workload } from "./workload.js";

export const RESULT_SCHEMA = 1;

/** Items added concurrently by the orchestrator, for every library alike. */
export const ADDS_IN_FLIGHT = 2000;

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
  orderViolations?: number;
  rate?: RateAccuracy | null;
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

export async function runSession(opts: {
  drivers: ReadonlyArray<Driver>;
  workloads: ReadonlyArray<Workload>;
  rounds: number;
  ctx: RunContext;
  onResult: (result: RunResult) => void;
}): Promise<Array<RunResult>> {
  const results: Array<RunResult> = [];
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
        const result = await runOnce(driver, workload, header, opts.ctx);
        results.push(result);
        opts.onResult(result);
      }
    }
  }
  return results;
}

async function runOnce(
  driver: Driver,
  workload: Workload,
  header: RunHeader,
  ctx: RunContext,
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
  const w = scaleWorkload(workload, ctx.scale);
  await freshState(ctx.admin);
  const procs = await Promise.all(
    Array.from({ length: w.workers.processes }, () => spawnWorker(driver.name, ctx.workerCpus)),
  );
  try {
    await runPhase(driver, scaleWorkload(w, WARMUP_SHARE), procs, ctx, `bench-${w.key}-warmup`);
    return await measure(driver, w, procs, ctx, header);
  } finally {
    await Promise.all(procs.map((p) => p.exit()));
  }
}

/** Fairness rule 1: nothing a previous run left (keys, scripts, counters) reaches the next one. */
async function freshState(admin: Redis): Promise<void> {
  await admin.flushall();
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
}

async function runPhase(
  driver: Driver,
  w: Workload,
  procs: ReadonlyArray<WorkerProcess>,
  ctx: RunContext,
  queueName: string,
): Promise<Phase> {
  const queue: QueueSpec = { name: queueName, ...w.queue };
  const producer = await driver.producer({ url: ctx.url, queue });
  let produced = 0;
  let addMs: number | null = null;
  try {
    if (w.feed.mode === "backlog") {
      const t = now();
      produced = await feedBacklog(producer, w, queueName);
      addMs = produced > 0 ? now() - t : null;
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
    if (w.feed.mode === "live") {
      const t = now();
      produced = await feedLive(producer, w, queueName, w.feed);
      addMs = produced > 0 ? now() - t : null;
    }
    const complete = await waitForEnd(w, procs, produced, startedAt);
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
    };
  } finally {
    await producer.close();
  }
}

async function feedBacklog(producer: Producer, w: Workload, prefix: string): Promise<number> {
  for (let from = 0; from < w.items.count; from += ADDS_IN_FLIGHT) {
    const at = now();
    const to = Math.min(w.items.count, from + ADDS_IN_FLIGHT);
    const items = Array.from({ length: to - from }, (_, k) => makeItem(w, from + k, prefix, at));
    await producer.produce(items);
  }
  return w.items.count;
}

async function feedLive(
  producer: Producer,
  w: Workload,
  prefix: string,
  feed: { perTick: number; tickMs: number },
): Promise<number> {
  for (let from = 0; from < w.items.count; from += feed.perTick) {
    const to = Math.min(w.items.count, from + feed.perTick);
    const at = now();
    await producer.produce(
      Array.from({ length: to - from }, (_, k) => makeItem(w, from + k, prefix, at)),
    );
    await sleep(feed.tickMs);
  }
  return w.items.count;
}

async function waitForEnd(
  w: Workload,
  procs: ReadonlyArray<WorkerProcess>,
  produced: number,
  startedAt: number,
): Promise<boolean> {
  if (w.durationMs !== undefined) {
    await sleep(Math.max(0, w.durationMs - (now() - startedAt)));
    return true;
  }
  const done = () => procs.reduce((sum, p) => sum + p.records.length, 0);
  const deadline = startedAt + DRAIN_TIMEOUT_MS;
  while (done() < produced && now() < deadline) {
    await sleep(20);
  }
  return done() >= produced;
}

async function measure(
  driver: Driver,
  w: Workload,
  procs: ReadonlyArray<WorkerProcess>,
  ctx: RunContext,
  header: RunHeader,
): Promise<SupportedResult> {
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
    valkey: {
      ...delta,
      cpuMs: round(delta.cpuMs),
      cpuMsPer1k: perItem(delta.cpuMs, 1000),
      commandsPerItem: perItem(delta.commands),
      scriptsPerItem: perItem(scriptCalls(delta.calls)),
      netBytesPerItem: perItem(delta.netBytes),
      cpuMsPerSecond: perSecond(delta.cpuMs),
      commandsPerSecond: perSecond(delta.commands),
      netBytesPerSecond: perSecond(delta.netBytes),
    },
    client: {
      cpuMs: round(phase.clientCpuMs),
      cpuMsPer1k: perItem(phase.clientCpuMs, 1000),
      cpuMsPerSecond: perSecond(phase.clientCpuMs),
    },
    latencyMs: latency(records),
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
