/**
 * The contract between the orchestrator and a queue library. The orchestrator never imports a
 * library: each driver wraps one, and `bench/drivers/index.ts` lists them.
 */

/** A capability a workload may require; a driver without it reports the workload as unsupported. */
export type Feature = "groups" | "ordered" | "groupRate" | "delay" | "batchAdd";

export const FEATURES: ReadonlyArray<Feature> = [
  "groups",
  "ordered",
  "groupRate",
  "delay",
  "batchAdd",
];

/** One item as the workload generates it. */
export interface BenchItem {
  id: string;
  /** The fairness and quota key (tenant, phone number). */
  group: string;
  /** The ordering key inside a group (conversation). */
  sub: string;
  /** Position within its `sub`, to check order. */
  seq: number;
  /** When the item should start, in epoch ms: latency is measured from here (coordinated omission). */
  dueAt: number;
  delayMs: number;
  /** Pads the stored payload to this many bytes (`memory`); absent: the bare payload. */
  payloadBytes?: number;
}

/** The queue a run uses; the driver maps it to its library's options. */
export interface QueueSpec {
  name: string;
  ordered: boolean;
  leaseMs: number;
  ratePerSecond?: number;
  burst?: number;
}

export interface ProducerConfig {
  url: string;
  queue: QueueSpec;
}

export interface WorkerConfig {
  url: string;
  queue: QueueSpec;
  /** Items in flight in this process. */
  concurrency: number;
}

export interface ProduceOptions {
  /** Adds through the library's batch API, this many per call (needs `batchAdd`). */
  batch?: number;
}

export interface Producer {
  /** Resolves when every item is in the queue. */
  produce(items: ReadonlyArray<BenchItem>, opts?: ProduceOptions): Promise<void>;
  close(): Promise<void>;
}

export interface RunningWorker {
  /** Waits for the items in flight, then closes the connections. */
  stop(): Promise<void>;
}

/** What a worker gets back from the library: enough to time the item and check order and rate. */
export type HandledItem = Pick<BenchItem, "group" | "sub" | "seq" | "dueAt">;

/**
 * The handler every driver must call for each item. The harness owns it so every library runs
 * the same work and is timed the same way.
 */
export type ItemHandler = (item: HandledItem) => Promise<void>;

export interface Driver {
  name: string;
  /** The library's exact version (fairqueue: the commit under test). */
  version: string;
  supports: ReadonlySet<Feature>;
  /** Where the library documents each feature, or why it lacks it; the report links it. */
  docs: Partial<Record<Feature, string>>;
  /** Runs in the orchestrator process. */
  producer(config: ProducerConfig): Promise<Producer>;
  /** Runs inside each forked worker process. */
  work(config: WorkerConfig, handle: ItemHandler): Promise<RunningWorker>;
}
