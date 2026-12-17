/**
 * BullMQ's settings for the benchmark; README.md next to this file gives the source of each one.
 * Anything not set here is BullMQ's default.
 */
import type { DefaultJobOptions } from "bullmq";

/** The job name every item is added under; BullMQ requires one and the bench has one kind of job. */
export const JOB_NAME = "item";

export const BULLMQ_JOB_OPTIONS = {
  // fairqueue deletes an item when it is done, so neither library keeps finished items around.
  removeOnComplete: true,
  removeOnFail: true,
  // The same retry budget as the fairqueue driver; the handler never throws, so it never runs.
  attempts: 3,
  backoff: { type: "fixed", delay: 50 },
} as const satisfies DefaultJobOptions;

/** The production guide: a producer fails fast while Redis is down, a worker waits for it. */
export const PRODUCER_CONNECTION = { enableOfflineQueue: false, maxRetriesPerRequest: 1 } as const;
export const WORKER_CONNECTION = { maxRetriesPerRequest: null } as const;
