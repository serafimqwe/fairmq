/** BullMQ open source: one queue, plain FIFO; group and sub only travel in the job data. */
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { Queue, Worker } from "bullmq";
import type { JobsOptions } from "bullmq";
import { decodePayload, encodePayload } from "../payload.js";
import type { BenchItem, Driver } from "../types.js";
import { connectRedis } from "../connection.js";
import { BULLMQ_JOB_OPTIONS, JOB_NAME } from "./config.js";

const DOCS = "https://docs.bullmq.io";

/** What a job's data holds: the shared payload plus the two keys BullMQ has no field for. */
export interface JobData {
  g: string;
  s: string;
  p: string;
}

function packageVersion(): string {
  const path = createRequire(import.meta.url).resolve("bullmq/package.json");
  // SAFETY: bullmq's package.json has a version.
  return (JSON.parse(readFileSync(path, "utf8")) as { version: string }).version;
}

export function toJob(item: BenchItem): { name: string; data: JobData; opts: JobsOptions } {
  const opts: JobsOptions = { jobId: item.id };
  if (item.delayMs > 0) {
    opts.delay = item.delayMs;
  }
  return {
    name: JOB_NAME,
    data: { g: item.group, s: item.sub, p: encodePayload(item) },
    opts,
  };
}

function chunks<T>(items: ReadonlyArray<T>, size: number): Array<Array<T>> {
  const out: Array<Array<T>> = [];
  for (let i = 0; i < items.length; i += size) {
    out.push(items.slice(i, i + size));
  }
  return out;
}

const driver: Driver = {
  name: "bullmq",
  version: packageVersion(),
  supports: new Set(["delay", "batchAdd"]),
  docs: {
    groups: `${DOCS}/bullmq-pro/groups`,
    ordered: `${DOCS}/bullmq-pro/groups/concurrency`,
    groupRate: `${DOCS}/bullmq-pro/groups/rate-limiting`,
    delay: `${DOCS}/guide/jobs/delayed`,
    batchAdd: `${DOCS}/guide/queues/adding-bulks`,
  },

  async producer(config) {
    const redis = await connectRedis(config.url, "producer");
    const queue = new Queue<JobData>(config.queue.name, {
      connection: redis,
      defaultJobOptions: BULLMQ_JOB_OPTIONS,
    });
    queue.on("error", (err) => console.error("bullmq queue error", String(err)));
    await queue.waitUntilReady();
    return {
      async produce(items, opts) {
        const jobs = items.map(toJob);
        if (opts?.batch !== undefined) {
          await Promise.all(chunks(jobs, opts.batch).map((batch) => queue.addBulk(batch)));
          return;
        }
        await Promise.all(jobs.map((job) => queue.add(job.name, job.data, job.opts)));
      },
      async close() {
        await queue.close();
        await redis.quit();
      },
    };
  },

  async work(config, handle) {
    // BullMQ duplicates this connection for its blocking BZPOPMIN, keeping the same options.
    const redis = await connectRedis(config.url, "worker");
    const worker = new Worker<JobData>(
      config.queue.name,
      (job) => handle(decodePayload(job.data.p, { group: job.data.g, sub: job.data.s })),
      {
        connection: redis,
        concurrency: config.concurrency,
        lockDuration: config.queue.leaseMs,
      },
    );
    worker.on("error", (err) => console.error("bullmq worker error", String(err)));
    await worker.waitUntilReady();
    return {
      async stop() {
        await worker.close();
        await redis.quit();
      },
    };
  },
};

export default driver;
