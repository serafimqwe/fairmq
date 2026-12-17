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

export interface MemoryInfo {
  used: number;
  peak: number;
}

export function memoryFromInfo(info: string): MemoryInfo {
  const fields = parseInfo(info);
  return {
    used: Number(fields.get("used_memory") ?? 0),
    peak: Number(fields.get("used_memory_peak") ?? 0),
  };
}

export async function memoryInfo(admin: Redis): Promise<MemoryInfo> {
  return memoryFromInfo(String(await admin.call("INFO", "memory")));
}

/** SLOWLOG keeps only commands at or over this; anything shorter is reported as "under it". */
export const SLOWLOG_THRESHOLD_US = 100;

const SLOWLOG_MAX_LEN = 10_000;

export interface Slowest {
  /** The longest single command, in ms; null when none reached the threshold. */
  maxMs: number | null;
  /** Commands at or over the threshold. */
  count: number;
  thresholdMs: number;
}

/** Logs the commands of the measured window from here on; `stop` reads them and restores the config. */
export async function watchSlowCommands(admin: Redis): Promise<{ stop(): Promise<Slowest> }> {
  const original = new Map<string, string>();
  for (const name of ["slowlog-log-slower-than", "slowlog-max-len"]) {
    const [, value] = (await admin.config("GET", name)) as Array<string>;
    original.set(name, value);
  }
  await admin.config("SET", "slowlog-log-slower-than", String(SLOWLOG_THRESHOLD_US));
  await admin.config("SET", "slowlog-max-len", String(SLOWLOG_MAX_LEN));
  await admin.call("SLOWLOG", "RESET");
  return {
    async stop() {
      // SAFETY: SLOWLOG GET replies [id, timestamp, duration µs, args, client, name] per entry.
      const entries = (await admin.call("SLOWLOG", "GET", "-1")) as Array<[number, number, number]>;
      for (const [name, value] of original) {
        await admin.config("SET", name, value);
      }
      return slowestOf(entries.map((e) => Number(e[2])));
    },
  };
}

export function slowestOf(durationsUs: ReadonlyArray<number>): Slowest {
  let max = -1;
  for (const us of durationsUs) {
    max = Math.max(max, us);
  }
  return {
    maxMs: max < 0 ? null : max / 1000,
    count: durationsUs.length,
    thresholdMs: SLOWLOG_THRESHOLD_US / 1000,
  };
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

/** How early a start may be and still count as on time: the processes' clocks differ by this much. */
export const EARLY_TOLERANCE_MS = 1;

function isEarly(r: ItemRecord): boolean {
  return r[3] - r[4] > EARLY_TOLERANCE_MS;
}

export interface EarlyStarts {
  /** Items whose handler started before their due time: a correctness failure, like order. */
  count: number;
  /** The earliest start, in ms before its due time; 0 when none. */
  maxMs: number;
}

export function earlyStarts(records: ReadonlyArray<ItemRecord>): EarlyStarts {
  let count = 0;
  let maxMs = 0;
  for (const r of records) {
    if (isEarly(r)) {
      count++;
      maxMs = Math.max(maxMs, r[3] - r[4]);
    }
  }
  return { count, maxMs: round(maxMs, 3) };
}

/** Handler start minus due time, in ms, of the items started on time or late; early ones are `earlyStarts`. */
export function latency(records: ReadonlyArray<ItemRecord>): Latency | null {
  const onTime = records.filter((r) => !isEarly(r));
  if (onTime.length === 0) {
    return null;
  }
  const histogram = build({
    lowestDiscernibleValue: 1,
    highestTrackableValue: 3_600_000_000,
    numberOfSignificantValueDigits: 3,
  });
  for (const [, , , dueAt, startedAt] of onTime) {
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
