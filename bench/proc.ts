/**
 * A load-test worker process. Gets the queue in `BENCH_CONFIG`, runs
 * `startGroupedWorker` and sends the orchestrator, in batches, what each
 * item went through: subgroup, sequence, start, end and when it was due.
 */
import { setTimeout as sleep } from "node:timers/promises";
import { Redis } from "ioredis";
import {
  defineGroupedCommands,
  loadGroupedScripts,
  GroupedQueue,
  startGroupedWorker,
} from "../src/index.js";
import type { GroupedQueueOptions } from "../src/index.js";

export interface ProcConfig {
  url: string;
  name: string;
  ordered: boolean;
  ratePerSecond?: number;
  burst?: number;
  concurrency: number;
  workMs: number;
  leaseMs: number;
}

/** What an item went through: subgroup, group, sequence, start, end, due. */
export type ItemRecord = [string, string, number, number, number, number];

export interface ItemPayload {
  q: number;
  d: number;
}

const raw = process.env.BENCH_CONFIG ?? "{}";
// SAFETY: the orchestrator serializes a `ProcConfig` into BENCH_CONFIG.
const config = JSON.parse(raw) as ProcConfig;
const redis = defineGroupedCommands(new Redis(config.url));
await loadGroupedScripts(redis);
const options: GroupedQueueOptions = {
  name: config.name,
  ordered: config.ordered,
  leaseMs: config.leaseMs,
};
if (config.ratePerSecond !== undefined) {
  options.ratePerSecond = config.ratePerSecond;
}
if (config.burst !== undefined) {
  options.burst = config.burst;
}
const queue = new GroupedQueue(redis, options);

let records: Array<ItemRecord> = [];
const flush = setInterval(() => {
  if (records.length === 0) {
    return;
  }
  process.send?.(records);
  records = [];
}, 100);

const blocking = new Redis(config.url, { maxRetriesPerRequest: null });
const worker = startGroupedWorker({
  queue,
  blocking,
  concurrency: config.concurrency,
  maxAttempts: 3,
  backoffMs: () => 50,
  log: {
    warn: (f, m) => console.warn(m, String(f.err)),
    error: (f, m) => console.error(m, String(f.err)),
  },
  handler: async (item) => {
    const start = Date.now();
    // SAFETY: the orchestrator writes an `ItemPayload` into every item.
    const payload = JSON.parse(item.payload) as ItemPayload;
    if (config.workMs > 0) {
      await sleep(config.workMs);
    }
    records.push([item.sub, item.group, payload.q, start, Date.now(), payload.d]);
  },
});

process.on("message", () => void shutdown());

async function shutdown(): Promise<void> {
  await worker.stop();
  clearInterval(flush);
  if (records.length > 0) {
    process.send?.(records);
  }
  blocking.disconnect();
  redis.disconnect();
  process.exit(0);
}
process.send?.("ready");
