/** A workload file (`bench/workloads/<key>.json`) and the items it generates. */
import { readdirSync, readFileSync } from "node:fs";
import type { BenchItem, Feature } from "../drivers/types.js";

export interface Workload {
  key: string;
  /** English, shown as is in the report. */
  title: string;
  requires: Array<Feature>;
  queue: { ordered: boolean; leaseMs: number; ratePerSecond?: number; burst?: number };
  workers: { processes: number; concurrency: number; workMs: number };
  items: {
    count: number;
    groups: number;
    /** Subgroups shared by the items, item `i` in `s{i % subs}`; absent: one per item. */
    subs?: number;
    /** Uniform random delay in `[min, max]` ms. */
    delayMs?: [number, number];
  };
  /** `backlog`: every item is queued before the workers start; `live`: added while they run. */
  feed: { mode: "backlog" } | { mode: "live"; perTick: number; tickMs: number };
  /** Ends the run after this long; without it, the run ends when every item is done. */
  durationMs?: number;
}

export const WORKLOADS_DIR = new URL("../workloads/", import.meta.url);

/** How long a drain may take before the run is recorded as incomplete. */
export const DRAIN_TIMEOUT_MS = 180_000;

/** The warm-up's share of the workload (fairness rule 6). */
export const WARMUP_SHARE = 0.1;

export function loadWorkloads(dir: URL = WORKLOADS_DIR): Array<Workload> {
  return readdirSync(dir)
    .filter((f) => f.endsWith(".json"))
    .toSorted()
    .map((f) => {
      // SAFETY: `validateWorkload` checks the shape the rest of the harness relies on.
      const w = JSON.parse(readFileSync(new URL(f, dir), "utf8")) as Workload;
      if (`${w.key}.json` !== f) {
        throw new Error(`workload ${f}: key ${w.key} does not match the file name`);
      }
      validateWorkload(w);
      return w;
    });
}

export function validateWorkload(w: Workload): void {
  const fail = (why: string) => {
    throw new Error(`workload ${w.key}: ${why}`);
  };
  if (w.items.groups < 1 || w.workers.processes < 1 || w.workers.concurrency < 1) {
    fail("groups, processes and concurrency must be at least 1");
  }
  // A sub must always fall in the same group, or "order within a sub" means nothing.
  if (w.items.subs !== undefined && w.items.subs % w.items.groups !== 0) {
    fail("subs must be a multiple of groups");
  }
  if (w.feed.mode === "live" && (w.feed.perTick < 1 || w.feed.tickMs < 0)) {
    fail("a live feed needs perTick ≥ 1 and tickMs ≥ 0");
  }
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
  };
}
