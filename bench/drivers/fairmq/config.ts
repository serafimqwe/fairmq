/**
 * FairMQ's settings for the benchmark, as AGENTS.md recommends for production. The handler
 * never throws, so `maxAttempts` and `backoffMs` don't move the numbers.
 */
export const FAIRMQ_CONFIG = {
  maxAttempts: 3,
  backoffMs: 50,
} as const;

/** `BENCH_FAIRMQ_HISTORY=1` turns the per-minute history on, to measure what it costs. */
export const FAIRMQ_HISTORY = process.env.BENCH_FAIRMQ_HISTORY === "1";
