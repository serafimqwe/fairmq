/**
 * fairqueue's settings for the benchmark, as AGENTS.md recommends for production. The handler
 * never throws, so `maxAttempts` and `backoffMs` don't move the numbers.
 */
export const FAIRQUEUE_CONFIG = {
  maxAttempts: 3,
  backoffMs: 50,
} as const;

/** `BENCH_FAIRQUEUE_HISTORY=1` turns the per-minute history on, to measure what it costs. */
export const FAIRQUEUE_HISTORY = process.env.BENCH_FAIRQUEUE_HISTORY === "1";
