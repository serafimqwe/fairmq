/**
 * The one ioredis setup every driver uses (fairness rule 2: same client side for every library).
 * Producers fail fast while Valkey is down and workers wait for it, as fairqueue's AGENTS.md and
 * BullMQ's production guide (https://docs.bullmq.io/guide/going-to-production) both recommend.
 */
import { Redis } from "ioredis";
import type { RedisOptions } from "ioredis";

export const PRODUCER_REDIS_OPTIONS = {
  enableOfflineQueue: false,
  maxRetriesPerRequest: 1,
} as const satisfies RedisOptions;

/** For every connection in a worker process, blocking or not. */
export const WORKER_REDIS_OPTIONS = { maxRetriesPerRequest: null } as const satisfies RedisOptions;

export type ConnectionRole = "producer" | "worker";

/** Resolves once connected: without the offline queue, a command sent earlier would fail. */
export async function connectRedis(url: string, role: ConnectionRole): Promise<Redis> {
  const options = role === "producer" ? PRODUCER_REDIS_OPTIONS : WORKER_REDIS_OPTIONS;
  const redis = new Redis(url, { ...options, lazyConnect: true });
  await redis.connect();
  return redis;
}
