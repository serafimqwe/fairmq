/** The methodology's metrics, computed from Valkey's INFO and from each item's timings. */
import { build, encodeIntoCompressedBase64 } from "hdr-histogram-js";
import type { Redis } from "ioredis";

/** One handled item, as a tuple to keep the IPC messages small. */
export type ItemRecord = [
  group: string,
  sub: string,
  seq: number,
  dueAt: number,
  startedAt: number,
  endedAt: number,
];

export interface ValkeySnapshot {
  cpuMs: number;
  netBytes: number;
  /** Calls of every command, by name (`evalsha`, `bzpopmin`…). */
  calls: Record<string, number>;
}

export function parseInfo(info: string): Map<string, string> {
  const fields = new Map<string, string>();
  for (const line of info.split(/\r?\n/)) {
    const colon = line.indexOf(":");
    if (colon > 0 && !line.startsWith("#")) {
      fields.set(line.slice(0, colon), line.slice(colon + 1));
    }
  }
  return fields;
}

export function snapshotFromInfo(info: string): ValkeySnapshot {
  const fields = parseInfo(info);
  const num = (field: string) => Number(fields.get(field) ?? 0);
  const calls: Record<string, number> = {};
  for (const [field, value] of fields) {
    // cmdstat_evalsha:calls=12,usec=345,...
    const match = /^cmdstat_(.+)$/.exec(field);
    const n = /calls=(\d+)/.exec(value)?.[1];
    if (match?.[1] !== undefined && n !== undefined) {
      calls[match[1]] = Number(n);
    }
  }
  return {
    cpuMs: (num("used_cpu_user") + num("used_cpu_sys")) * 1000,
    netBytes: num("total_net_input_bytes") + num("total_net_output_bytes"),
    calls,
  };
}

export async function snapshot(admin: Redis): Promise<ValkeySnapshot> {
  // Only these sections: the reply of the first snapshot counts in the second one's bytes.
  return snapshotFromInfo(String(await admin.call("INFO", "cpu", "stats", "commandstats")));
}

export interface ValkeyDelta {
  cpuMs: number;
  netBytes: number;
  commands: number;
  calls: Record<string, number>;
}

export function diff(before: ValkeySnapshot, after: ValkeySnapshot): ValkeyDelta {
  const calls: Record<string, number> = {};
  let commands = 0;
  for (const [name, n] of Object.entries(after.calls)) {
    if (name === "info") {
      continue; // the harness's own snapshots
    }
    const delta = n - (before.calls[name] ?? 0);
    if (delta > 0) {
      calls[name] = delta;
      commands += delta;
    }
  }
  return {
    cpuMs: after.cpuMs - before.cpuMs,
    netBytes: after.netBytes - before.netBytes,
    commands,
    calls,
  };
}

export interface Latency {
  count: number;
  p50: number;
  p90: number;
  p99: number;
  p999: number;
  max: number;
  /** The whole histogram (µs), so rounds can be merged later without losing the tail. */
  hdr: string;
}

function usToMs(us: number): number {
  return Math.round(us) / 1000;
}

/** Handler start minus due time, in ms; an item started early (clock jitter) counts as 0. */
export function latency(records: ReadonlyArray<ItemRecord>): Latency | null {
  if (records.length === 0) {
    return null;
  }
  const histogram = build({
    lowestDiscernibleValue: 1,
    highestTrackableValue: 3_600_000_000,
    numberOfSignificantValueDigits: 3,
  });
  for (const [, , , dueAt, startedAt] of records) {
    histogram.recordValue(Math.max(0, Math.round((startedAt - dueAt) * 1000)));
  }
  const result: Latency = {
    count: histogram.totalCount,
    p50: usToMs(histogram.getValueAtPercentile(50)),
    p90: usToMs(histogram.getValueAtPercentile(90)),
    p99: usToMs(histogram.getValueAtPercentile(99)),
    p999: usToMs(histogram.getValueAtPercentile(99.9)),
    max: usToMs(histogram.maxValue),
    hdr: encodeIntoCompressedBase64(histogram),
  };
  histogram.destroy();
  return result;
}

/** Items of one subgroup whose start came before the previous item's end. */
export function orderViolations(records: ReadonlyArray<ItemRecord>): number {
  const bySub = new Map<string, Array<ItemRecord>>();
  for (const r of records) {
    const list = bySub.get(r[1]);
    if (list) {
      list.push(r);
    } else {
      bySub.set(r[1], [r]);
    }
  }
  let violations = 0;
  for (const list of bySub.values()) {
    list.sort((a, b) => a[2] - b[2]);
    for (let i = 1; i < list.length; i++) {
      if (list[i][4] < list[i - 1][5]) {
        violations++;
      }
    }
  }
  return violations;
}

export interface RateAccuracy {
  target: number;
  /** Achieved rate per group (items/s) over the steady window, past the initial burst. */
  min: number;
  avg: number;
  max: number;
  /** The most items any group started in one 1 s window, burst included. */
  maxIn1s: number;
}

export function rateAccuracy(
  records: ReadonlyArray<ItemRecord>,
  target: number,
  window: { from: number; to: number },
): RateAccuracy | null {
  const startsByGroup = new Map<string, Array<number>>();
  for (const r of records) {
    const list = startsByGroup.get(r[0]);
    if (list) {
      list.push(r[4]);
    } else {
      startsByGroup.set(r[0], [r[4]]);
    }
  }
  const seconds = (window.to - window.from) / 1000;
  if (startsByGroup.size === 0 || seconds <= 0) {
    return null;
  }
  const rates: Array<number> = [];
  let maxIn1s = 0;
  for (const starts of startsByGroup.values()) {
    starts.sort((a, b) => a - b);
    rates.push(starts.filter((t) => t >= window.from && t <= window.to).length / seconds);
    maxIn1s = Math.max(maxIn1s, largestCountIn(starts, 1000));
  }
  return {
    target,
    min: round(Math.min(...rates)),
    avg: round(rates.reduce((a, b) => a + b, 0) / rates.length),
    max: round(Math.max(...rates)),
    maxIn1s,
  };
}

/** The most sorted timestamps inside any window of `ms`. */
export function largestCountIn(sorted: ReadonlyArray<number>, ms: number): number {
  let best = 0;
  let from = 0;
  for (let to = 0; to < sorted.length; to++) {
    while (sorted[to] - sorted[from] >= ms) {
      from++;
    }
    best = Math.max(best, to - from + 1);
  }
  return best;
}

export function round(n: number, places = 2): number {
  const f = 10 ** places;
  return Math.round(n * f) / f;
}

export function median(values: ReadonlyArray<number>): number | undefined {
  if (values.length === 0) {
    return undefined;
  }
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}
