/** A workload file (`bench/workloads/<key>.json`) and the items it generates. */
import { readdirSync, readFileSync } from "node:fs";
import type { BenchItem, Feature } from "../drivers/types.js";

/**
 * How items reach the queue. `backlog`: all queued before the workers start (`batch`: through the
 * library's batch API, this many per call). `live`: `perTick` items every `tickMs` while they run.
 * `open`: an open loop at a fixed rate for `durationMs`, either `ratePerSecond` or `share` of the
 * driver's own median throughput on workload `of`. `noisy`: one tenant keeps `items.count` items
 * waiting while `tenants` small tenants add `perSecond` items each, in an open loop.
 */
export type Feed =
  | { mode: "backlog"; batch?: number }
  | { mode: "live"; perTick: number; tickMs: number }
  | { mode: "open"; ratePerSecond?: number; share?: number; of?: string }
  | { mode: "noisy"; tenants: number; perSecond: number };

export interface Workload {
  key: string;
  /** English, shown as is in the report. */
  title: string;
  requires: Array<Feature>;
  queue: { ordered: boolean; leaseMs: number; ratePerSecond?: number; burst?: number };
  /** `processes: 0` runs the producer alone (`memory`, `produce`). */
  workers: { processes: number; concurrency: number; workMs: number };
  items: {
    count: number;
    groups: number;
    /** Subgroups shared by the items, item `i` in `s{i % subs}`; absent: one per item. */
    subs?: number;
    /** Uniform random delay in `[min, max]` ms. */
    delayMs?: [number, number];
    /** Pads every payload to this size, in bytes. */
    payloadBytes?: number;
    /** The methodology's count, used with `--full`; `count` stays laptop-sized. */
    fullCount?: number;
  };
  feed: Feed;
  /**
   * `backlog` and `live`: ends the run after this long; without it, the run ends when every item
   * is done. `open` and `noisy`: how long the producer keeps its schedule, then the rest drains.
   */
  durationMs?: number;
  /** The workload file a variant comes from; `--workloads <family>` selects every variant. */
  family?: string;
}

/** One run of a workload file with its own feed: `<file key>-<variant key>`. */
interface Variant {
  key: string;
  title: string;
  requires?: Array<Feature>;
  feed: Feed;
}

type WorkloadFile = Workload & { variants?: Array<Variant> };

export const WORKLOADS_DIR = new URL("../workloads/", import.meta.url);

/** How long a drain may take before the run is recorded as incomplete. */
export const DRAIN_TIMEOUT_MS = 180_000;

/** The warm-up's share of the workload (fairness rule 6). */
export const WARMUP_SHARE = 0.1;

export function loadWorkloads(dir: URL = WORKLOADS_DIR): Array<Workload> {
  return readdirSync(dir)
    .filter((f) => f.endsWith(".json"))
    .toSorted()
    .flatMap((f) => {
      // SAFETY: `validateWorkload` checks the shape the rest of the harness relies on.
      const file = JSON.parse(readFileSync(new URL(f, dir), "utf8")) as WorkloadFile;
      if (`${file.key}.json` !== f) {
        throw new Error(`workload ${f}: key ${file.key} does not match the file name`);
      }
      const workloads = expandVariants(file);
      workloads.forEach(validateWorkload);
      return workloads;
    });
}

export function expandVariants(file: WorkloadFile): Array<Workload> {
  const { variants, ...base } = file;
  if (variants === undefined) {
    return [base];
  }
  return variants.map((v) => ({
    ...base,
    key: `${base.key}-${v.key}`,
    title: v.title,
    requires: v.requires ?? base.requires,
    feed: v.feed,
    family: base.key,
  }));
}

export function validateWorkload(w: Workload): void {
  const fail = (why: string) => {
    throw new Error(`workload ${w.key}: ${why}`);
  };
  if (w.items.groups < 1 || w.workers.processes < 0 || w.workers.concurrency < 1) {
    fail("groups and concurrency must be at least 1, processes at least 0");
  }
  // A sub must always fall in the same group, or "order within a sub" means nothing.
  if (w.items.subs !== undefined && w.items.subs % w.items.groups !== 0) {
    fail("subs must be a multiple of groups");
  }
  const { feed } = w;
  if (feed.mode === "live" && (feed.perTick < 1 || feed.tickMs < 0)) {
    fail("a live feed needs perTick ≥ 1 and tickMs ≥ 0");
  }
  if (w.workers.processes === 0 && (feed.mode !== "backlog" || w.durationMs !== undefined)) {
    fail("a run without workers needs a backlog feed and no durationMs");
  }
  if (feed.mode === "backlog" && feed.batch !== undefined) {
    if (feed.batch < 1 || !w.requires.includes("batchAdd")) {
      fail("a batched backlog needs batch ≥ 1 and requires batchAdd");
    }
  }
  if ((feed.mode === "open" || feed.mode === "noisy") && w.durationMs === undefined) {
    fail(`a ${feed.mode} feed needs durationMs`);
  }
  if (feed.mode === "open" && (feed.ratePerSecond === undefined) === (feed.share === undefined)) {
    fail("an open feed needs either ratePerSecond or share");
  }
  if (
    feed.mode === "open" &&
    feed.share !== undefined &&
    (feed.of === undefined || feed.share <= 0)
  ) {
    fail("an open feed with a share needs share > 0 and the workload it is a share of");
  }
  if (feed.mode === "noisy" && (feed.tenants < 1 || feed.perSecond <= 0)) {
    fail("a noisy feed needs tenants ≥ 1 and perSecond > 0");
  }
}

/** The methodology's item counts, for the reference runner (`--full`). */
export function fullWorkload(w: Workload): Workload {
  return w.items.fullCount === undefined
    ? w
    : { ...w, items: { ...w.items, count: w.items.fullCount } };
}

/** The same workload with `scale` times the items and the duration (for smoke runs and the warm-up). */
export function scaleWorkload(w: Workload, scale: number): Workload {
  if (scale === 1) {
    return w;
  }
  const scaled: Workload = {
    ...w,
    items: { ...w.items, count: Math.ceil(w.items.count * scale) },
  };
  if (w.durationMs !== undefined) {
    scaled.durationMs = Math.ceil(w.durationMs * scale);
  }
  return scaled;
}

/** Epoch ms with sub-ms precision, comparable between the orchestrator and the worker processes. */
export function now(): number {
  return performance.timeOrigin + performance.now();
}

export function makeItem(w: Workload, i: number, idPrefix: string, at = now()): BenchItem {
  const { groups, subs, delayMs: range } = w.items;
  const delayMs = range ? range[0] + Math.floor(Math.random() * (range[1] - range[0] + 1)) : 0;
  return {
    id: `${idPrefix}${i}`,
    group: `g${i % groups}`,
    sub: subs === undefined ? `s${i}` : `s${i % subs}`,
    seq: subs === undefined ? 0 : Math.floor(i / subs),
    dueAt: Math.round((at + delayMs) * 1000) / 1000,
    delayMs,
    payloadBytes: w.items.payloadBytes,
  };
}

/** The noisy neighbor's group; the small tenants are `t0`, `t1`… */
export const BIG_TENANT = "big";

/** An item of its own subgroup in `group`, due at `at`. */
export function tenantItem(group: string, id: string, at: number): BenchItem {
  return { id, group, sub: id, seq: 0, dueAt: Math.round(at * 1000) / 1000, delayMs: 0 };
}
