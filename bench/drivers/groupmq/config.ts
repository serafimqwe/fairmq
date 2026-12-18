/**
 * GroupMQ's settings for the benchmark. Every value is the library's default or follows its docs;
 * `README.md` next to this file gives the source and the reason for each one.
 */
export const GROUPMQ_CONFIG = {
  /** Kept at 0 (the default), because fairqueue deletes an item when it is done. */
  keepCompleted: 0,
  keepFailed: 0,
  /** The default, and fairqueue's `maxAttempts`; the handler never throws, so it doesn't move the numbers. */
  maxAttempts: 3,
  /** Upper end of the "many groups: 50-100" advice in the type's docs: these workloads also have high job volume. */
  reserveScanLimit: 100,
  /** How long `worker.close()` waits for the jobs in flight, as fairqueue's `drainTimeoutMs`. */
  closeTimeoutMs: 25_000,
} as const;
