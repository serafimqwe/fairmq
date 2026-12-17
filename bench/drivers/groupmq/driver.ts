/**
 * GroupMQ (https://github.com/Openpanel-dev/groupmq): per-group FIFO on Redis, one job in flight
 * per `groupId`. The mapping from fairqueue's group and sub, and every setting, are in `README.md`.
 */
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { Redis } from "ioredis";
import { Queue, Worker } from "groupmq";
import { decodePayload, encodePayload } from "../payload.js";
import type { BenchItem, Driver, HandledItem, QueueSpec } from "../types.js";
import { GROUPMQ_CONFIG } from "./config.js";

const DOCS = "https://openpanel-dev.github.io/groupmq/docs";
const README = "https://github.com/Openpanel-dev/groupmq/blob/v1.1.0/README.md";

function packageVersion(): string {
  const url = new URL("../../node_modules/groupmq/package.json", import.meta.url);
  // SAFETY: the bench package installs groupmq, whose package.json has a version.
  return (JSON.parse(readFileSync(url, "utf8")) as { version: string }).version;
}

const SEPARATOR = "|";

/**
 * GroupMQ's group is its FIFO unit. Ordered: one per fairqueue sub (a conversation), with the
 * group kept in front so the handler gets both back. Unordered: one per fairqueue group (a tenant).
 */
export function groupIdFor(item: Pick<BenchItem, "group" | "sub">, ordered: boolean): string {
  return ordered ? `${item.group}${SEPARATOR}${item.sub}` : item.group;
}

/** Inverse of `groupIdFor`; unordered, the sub is the group, the only order GroupMQ kept. */
export function fromGroupId(groupId: string): { group: string; sub: string } {
  const at = groupId.indexOf(SEPARATOR);
  return at < 0
    ? { group: groupId, sub: groupId }
    : { group: groupId.slice(0, at), sub: groupId.slice(at + 1) };
}

function queueFor(redis: Redis, spec: QueueSpec): Queue<string> {
  return new Queue<string>({
    redis,
    namespace: spec.name,
    jobTimeoutMs: spec.leaseMs,
    maxAttempts: GROUPMQ_CONFIG.maxAttempts,
    keepCompleted: GROUPMQ_CONFIG.keepCompleted,
    keepFailed: GROUPMQ_CONFIG.keepFailed,
    reserveScanLimit: GROUPMQ_CONFIG.reserveScanLimit,
  });
}

export function handledItem(job: { groupId: string; data: string }): HandledItem {
  return decodePayload(job.data, fromGroupId(job.groupId));
}

const driver: Driver = {
  name: "groupmq",
  version: packageVersion(),
  supports: new Set(["ordered", "delay"]),
  docs: {
    ordered: `${DOCS}/key-features`,
    delay: `${DOCS}/adding-jobs`,
    groups: `${README}#job-reservation-flow`,
    groupRate: `${DOCS}/groupmq-vs-bullmq`,
    batchAdd: "https://github.com/Openpanel-dev/groupmq/issues/6",
  },

  async producer(config) {
    // The connection settings every driver shares; without an offline queue, wait until it is ready.
    const redis = new Redis(config.url, { enableOfflineQueue: false, maxRetriesPerRequest: 1 });
    await once(redis, "ready");
    const queue = queueFor(redis, config.queue);
    return {
      async produce(items) {
        await Promise.all(
          items.map((item) =>
            queue.add({
              groupId: groupIdFor(item, config.queue.ordered),
              data: encodePayload(item),
              jobId: item.id,
              delay: item.delayMs,
            }),
          ),
        );
      },
      async close() {
        await queue.close();
      },
    };
  },

  async work(config, handle) {
    // Shared by every driver's worker, and what GroupMQ's docs use for theirs.
    const queue = queueFor(new Redis(config.url, { maxRetriesPerRequest: null }), config.queue);
    const worker = new Worker<string>({
      queue,
      concurrency: config.concurrency,
      maxAttempts: GROUPMQ_CONFIG.maxAttempts,
      onError: (err) => console.error("groupmq worker error", String(err)),
      handler: (job) => handle(handledItem(job)),
    });
    void worker.run();
    return {
      async stop() {
        await worker.close(GROUPMQ_CONFIG.closeTimeoutMs);
        await queue.close();
      },
    };
  },
};

export default driver;
