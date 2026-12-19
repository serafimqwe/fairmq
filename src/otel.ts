import { diag } from "@opentelemetry/api";
import type {
  Attributes,
  BatchObservableResult,
  Meter,
  Observable,
  ObservableGauge,
} from "@opentelemetry/api";
import type { GroupWaiting, GroupWaitingState } from "./groups.js";
import type { GroupedCounters, GroupedQueue, GroupedQueueStats } from "./queue.js";
import type { GroupedWorkerHooks } from "./worker.js";

/** Where a failed collection is reported; a `GroupedLogger` (a `pino`) fits. Default: OTel's `diag`. */
export interface OtelLogger {
  warn(fields: { err: unknown }, message: string): void;
}

export interface InstrumentQueueOptions {
  meter: Meter;
  /** How many of the groups waiting longest get a `fairqueue.group.turn_wait` series (default 10, 0 = none). */
  groupsWaiting?: number;
  /**
   * Names a group of `fairqueue.group.turn_wait` as `group_label` instead of by its `rank`;
   * `undefined` keeps the rank. `(group) => group` exports real names: one series per group that
   * ever enters the top N. The same function fits `workerMetrics`.
   */
  groupLabel?: (group: string) => string | undefined;
  log?: OtelLogger;
}

export interface QueueInstrumentation {
  /** Stops reading the queue on collection; the instruments stay registered but report nothing. */
  stop(): void;
}

export interface WorkerMetricsOptions {
  meter: Meter;
  /**
   * A bounded label for an item's group (a tier, a region, an allowlisted tenant), recorded as
   * `group_label`; `undefined` leaves the label out. Never return the raw group of an open set.
   */
  groupLabel?: (group: string) => string | undefined;
  /** The worker's `concurrency`; without it `fairqueue.worker.slots` reports only `busy`. */
  concurrency?: number;
}

/** Bounds in seconds, from a fast handler (5 ms) to a backlog of minutes. */
const SECONDS_BUCKETS = [
  0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600,
];

const OUTCOMES = [
  "done",
  "dropped",
  "retried",
  "deferred",
  "reaped",
  "stale",
] as const satisfies ReadonlyArray<keyof GroupedCounters>;

const diagLogger: OtelLogger = {
  warn: (fields, message) => diag.warn(message, fields.err),
};

/**
 * Exports the queue-wide numbers of `stats()` and the groups waiting longest. Run it in exactly one
 * process per queue: every process reads the same values from Valkey, so a second one double-counts.
 */
export function instrumentQueue(
  queue: GroupedQueue,
  opts: InstrumentQueueOptions,
): QueueInstrumentation {
  const { meter } = opts;
  const log = opts.log ?? diagLogger;
  const topN = Math.max(0, Math.floor(opts.groupsWaiting ?? 10));
  const { groupLabel } = opts;
  const queueName = queue.options.name;

  const items = meter.createObservableGauge("fairqueue.queue.items", {
    description: "Items in the queue, by state: awaiting (ready), deferred, inflight.",
    unit: "{item}",
  });
  const groups = meter.createObservableGauge("fairqueue.queue.groups", {
    description: "Groups with work in the queue.",
    unit: "{group}",
  });
  const oldestWait = meter.createObservableGauge("fairqueue.queue.oldest_wait", {
    description: "How long the oldest ready item has waited: the queue's lag.",
    unit: "s",
  });
  const pausedGroups = meter.createObservableGauge("fairqueue.queue.groups.paused", {
    description: "Groups paused by pause(), with or without work.",
    unit: "{group}",
  });
  const pausedAll = meter.createObservableGauge("fairqueue.queue.paused", {
    description: "1 while pauseAll() is in effect, else 0.",
  });
  const deadLetters = meter.createObservableGauge("fairqueue.queue.dead_letters", {
    description: "Dropped items kept in the dead letter set now.",
    unit: "{item}",
  });
  const workers = meter.createObservableGauge("fairqueue.queue.workers", {
    description: "Workers with a heartbeat within their staleness window.",
    unit: "{worker}",
  });
  const schedules = meter.createObservableGauge("fairqueue.queue.schedules", {
    description: "Schedules set with schedule().",
    unit: "{schedule}",
  });
  const settled = meter.createObservableCounter("fairqueue.queue.items.settled", {
    description: "Items settled since the queue was created, by outcome.",
    unit: "{item}",
  });
  const turnWait = meter.createObservableGauge("fairqueue.group.turn_wait", {
    description:
      "The groups waiting longest for their turn, by rank: for a worker (ready), a token (rate-limited) or a pause's end (paused).",
    unit: "s",
  });

  const observables: Array<Observable> = [
    items,
    groups,
    oldestWait,
    pausedGroups,
    pausedAll,
    deadLetters,
    workers,
    schedules,
    settled,
    turnWait,
  ];

  function observeStats(result: BatchObservableResult, stats: GroupedQueueStats): void {
    const base = { queue: queueName };
    result.observe(items, stats.awaiting, { ...base, state: "awaiting" });
    result.observe(items, stats.deferred, { ...base, state: "deferred" });
    result.observe(items, stats.inflight, { ...base, state: "inflight" });
    result.observe(groups, stats.groups, base);
    result.observe(oldestWait, stats.oldestAwaitingMs / 1000, base);
    result.observe(pausedGroups, stats.paused, base);
    result.observe(pausedAll, stats.pausedAll ? 1 : 0, base);
    result.observe(deadLetters, stats.deadLetters, base);
    result.observe(workers, stats.workers, base);
    result.observe(schedules, stats.schedules, base);
    for (const outcome of OUTCOMES) {
      result.observe(settled, stats.counters[outcome], { ...base, outcome });
    }
  }

  let lastTop = new Map<string, Attributes>();

  // A cumulative SDK keeps exporting a series it stopped seeing, so a rank or label that left the top N reports 0, not its last wait.
  function observeWaiting(result: BatchObservableResult, waiting: Array<GroupWaiting>): void {
    const top = new Map<string, { attributes: Attributes; seconds: number }>();
    const ranks = new Map<GroupWaitingState, number>();
    // A pause with no end (-1) has no time to report; stats().paused counts it.
    const timed = waiting.filter(({ waitingMs }) => waitingMs >= 0);
    // Rank within each state, longest first, so rank 1 is the worst of every state.
    for (const { group, waitingMs, state } of timed.toSorted((x, y) => y.waitingMs - x.waitingMs)) {
      const rank = (ranks.get(state) ?? 0) + 1;
      ranks.set(state, rank);
      const label = groupLabel?.(group);
      const key = label === undefined ? `rank:${state}:${rank}` : `label:${state}:${label}`;
      const attributes =
        label === undefined
          ? { queue: queueName, state, rank }
          : { queue: queueName, state, group_label: label };
      const seconds = Math.max(waitingMs / 1000, top.get(key)?.seconds ?? 0);
      top.set(key, { attributes, seconds });
    }
    for (const { attributes, seconds } of top.values()) {
      result.observe(turnWait, seconds, attributes);
    }
    for (const [key, attributes] of lastTop) {
      if (!top.has(key)) {
        result.observe(turnWait, 0, attributes);
      }
    }
    lastTop = new Map([...top].map(([key, { attributes }]) => [key, attributes]));
  }

  // One read of each per collection, shared by every instrument; a failure is logged, never thrown into the SDK.
  const collect = async (result: BatchObservableResult): Promise<void> => {
    const [stats, waiting] = await Promise.allSettled([
      queue.stats(),
      topN > 0 ? queue.groupsWaiting(topN) : Promise.resolve([]),
    ]);
    if (stats.status === "fulfilled") {
      observeStats(result, stats.value);
    } else {
      log.warn({ err: stats.reason }, "fairqueue metrics: stats() failed");
    }
    if (waiting.status === "fulfilled") {
      observeWaiting(result, waiting.value);
    } else {
      log.warn({ err: waiting.reason }, "fairqueue metrics: groupsWaiting() failed");
    }
  };

  meter.addBatchObservableCallback(collect, observables);
  return {
    stop: () => meter.removeBatchObservableCallback(collect, observables),
  };
}

interface SlotSource {
  queue: string;
  concurrency: number | undefined;
  busy: number;
}

// One slots gauge per meter, summing every worker of a queue: two gauges with the same attributes would overwrite each other.
const slotSources = new WeakMap<Meter, Set<SlotSource>>();

function registerSlots(meter: Meter, source: SlotSource): () => void {
  const existing = slotSources.get(meter);
  if (existing) {
    existing.add(source);
    return () => existing.delete(source);
  }
  const sources = new Set([source]);
  slotSources.set(meter, sources);
  const slots: ObservableGauge = meter.createObservableGauge("fairqueue.worker.slots", {
    description: "This process's worker slots for a queue: busy running a handler, or free.",
    unit: "{slot}",
  });
  let lastQueues = new Map<string, boolean>();
  slots.addCallback((result) => {
    const totals = new Map<string, { busy: number; free: number | undefined }>();
    for (const { queue, concurrency, busy } of sources) {
      const total = totals.get(queue) ?? { busy: 0, free: 0 };
      total.busy += busy;
      total.free =
        concurrency === undefined || total.free === undefined
          ? undefined
          : total.free + Math.max(0, concurrency - busy);
      totals.set(queue, total);
    }
    for (const [queue, { busy, free }] of totals) {
      result.observe(busy, { queue, state: "busy" });
      if (free !== undefined) {
        result.observe(free, { queue, state: "free" });
      }
    }
    // A cumulative SDK keeps exporting a series it stopped seeing: a queue whose workers all stopped reports 0.
    for (const [queue, hadFree] of lastQueues) {
      if (!totals.has(queue)) {
        result.observe(0, { queue, state: "busy" });
        if (hadFree) {
          result.observe(0, { queue, state: "free" });
        }
      }
    }
    lastQueues = new Map([...totals].map(([queue, { free }]) => [queue, free !== undefined]));
  });
  return () => sources.delete(source);
}

/** `workerMetrics`' hooks, and `dispose` to stop reporting the worker's slots. */
export interface WorkerMetrics extends Required<GroupedWorkerHooks> {
  /** Call after `worker.stop()`: the worker's slots leave `fairqueue.worker.slots` and later events are ignored. */
  dispose(): void;
}

/**
 * Hooks for one worker: the wait and run time of each item, and the worker's busy and free
 * slots. Combine them with your own through `combineHooks`; call `dispose()` after `worker.stop()`.
 */
export function workerMetrics(queue: GroupedQueue, opts: WorkerMetricsOptions): WorkerMetrics {
  const { meter, groupLabel } = opts;
  const queueName = queue.options.name;
  const wait = meter.createHistogram("fairqueue.item.wait", {
    description: "How long an item waited ready before a worker claimed it, on Valkey's clock.",
    unit: "s",
    advice: { explicitBucketBoundaries: SECONDS_BUCKETS },
  });
  const duration = meter.createHistogram("fairqueue.item.duration", {
    description: "How long the handler ran, by outcome.",
    unit: "s",
    advice: { explicitBucketBoundaries: SECONDS_BUCKETS },
  });
  const source: SlotSource = { queue: queueName, concurrency: opts.concurrency, busy: 0 };
  const unregister = registerSlots(meter, source);
  let disposed = false;

  function attributes(group: string): Attributes {
    const label = groupLabel?.(group);
    return label === undefined ? { queue: queueName } : { queue: queueName, group_label: label };
  }

  return {
    onStart: ({ item, waitMs }) => {
      if (disposed) {
        return;
      }
      source.busy += 1;
      wait.record(waitMs / 1000, attributes(item.group));
    },
    onSettled: ({ item, outcome, runMs }) => {
      if (disposed) {
        return;
      }
      source.busy -= 1;
      // No handler ran, so a 0 s run would drag the histogram down.
      if (outcome !== "skipped") {
        duration.record(runMs / 1000, { ...attributes(item.group), outcome });
      }
    },
    dispose: () => {
      disposed = true;
      unregister();
    },
  };
}

export {
  traceHooks,
  traceProducer,
  withTrace,
  type TraceHooks,
  type TraceHooksOptions,
  type TracedProducer,
  type TraceProducerOptions,
} from "./otel-trace.js";
