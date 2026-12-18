/** fairqueue, the library under test: the commit checked out, through the `workspace:*` link. */
import { readFileSync } from "node:fs";
import {
  defineGroupedCommands,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "@jacksonserafim/fairqueue";
import type { GroupedQueueOptions, GroupedRedis } from "@jacksonserafim/fairqueue";
import { connectRedis } from "../connection.js";
import type { ConnectionRole } from "../connection.js";
import { decodePayload, encodePayload } from "../payload.js";
import type { BenchItem, Driver, QueueSpec } from "../types.js";
import { FAIRQUEUE_CONFIG, FAIRQUEUE_HISTORY } from "./config.js";

const DOCS = "https://github.com/serafimqwe/fairqueue#readme";

function packageVersion(): string {
  const url = new URL("../../../package.json", import.meta.url);
  // SAFETY: the repository root's package.json is fairqueue's.
  return (JSON.parse(readFileSync(url, "utf8")) as { version: string }).version;
}

function queueOptions(spec: QueueSpec): GroupedQueueOptions {
  const options: GroupedQueueOptions = {
    name: spec.name,
    ordered: spec.ordered,
    leaseMs: spec.leaseMs,
    history: FAIRQUEUE_HISTORY ? {} : false,
  };
  if (spec.ratePerSecond !== undefined) {
    options.ratePerSecond = spec.ratePerSecond;
    options.burst = spec.burst ?? 1;
  }
  return options;
}

function addInput(item: BenchItem) {
  return {
    id: item.id,
    group: item.group,
    sub: item.sub,
    payload: encodePayload(item),
    delayMs: item.delayMs,
  };
}

async function connect(url: string, role: ConnectionRole): Promise<GroupedRedis> {
  const redis = defineGroupedCommands(await connectRedis(url, role));
  await loadGroupedScripts(redis);
  return redis;
}

const driver: Driver = {
  name: "fairqueue",
  version: FAIRQUEUE_HISTORY ? `${packageVersion()}+history` : packageVersion(),
  supports: new Set(["groups", "ordered", "groupRate", "delay", "batchAdd"]),
  docs: {
    groups: DOCS,
    ordered: DOCS,
    groupRate: DOCS,
    delay: DOCS,
    batchAdd: "https://github.com/serafimqwe/fairqueue#producing-in-bulk-addmany",
  },

  async producer(config) {
    const redis = await connect(config.url, "producer");
    const queue = new GroupedQueue(redis, queueOptions(config.queue));
    return {
      async produce(items, opts) {
        const batch = opts?.batch;
        if (batch === undefined) {
          await Promise.all(items.map((item) => queue.add(addInput(item))));
          return;
        }
        const calls: Array<Promise<Array<boolean>>> = [];
        for (let from = 0; from < items.length; from += batch) {
          calls.push(queue.addMany(items.slice(from, from + batch).map(addInput)));
        }
        await Promise.all(calls);
      },
      async close() {
        await redis.quit();
      },
    };
  },

  async work(config, handle) {
    const redis = await connect(config.url, "worker");
    const queue = new GroupedQueue(redis, queueOptions(config.queue));
    const blocking = await connectRedis(config.url, "worker");
    const worker = startGroupedWorker({
      queue,
      blocking,
      concurrency: config.concurrency,
      maxAttempts: FAIRQUEUE_CONFIG.maxAttempts,
      backoffMs: () => FAIRQUEUE_CONFIG.backoffMs,
      log: {
        warn: (fields, msg) => console.warn(msg, String(fields.err)),
        error: (fields, msg) => console.error(msg, String(fields.err)),
      },
      handler: (item) => handle(decodePayload(item.payload, item)),
    });
    return {
      async stop() {
        await worker.stop();
        await Promise.all([blocking.quit(), redis.quit()]);
      },
    };
  },
};

export default driver;
