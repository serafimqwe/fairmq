import { Redis } from "ioredis";
import { defineGroupedCommands } from "../src/index.js";
import type { GroupedLogger, GroupedRedis } from "../src/index.js";

/** The examples' Valkey/Redis: `REDIS_URL`, or the local one on the default port. */
export const REDIS_URL = process.env.REDIS_URL ?? "redis://localhost:6379";

export const log: GroupedLogger = {
  warn: (fields, message) => console.warn(message, fields.itemId ?? "", String(fields.err)),
  error: (fields, message) => console.error(message, fields.itemId ?? "", String(fields.err)),
};

export function commands(): GroupedRedis {
  return defineGroupedCommands(new Redis(REDIS_URL));
}

/** An idle BZPOPMIN holds the whole connection: one per worker. */
export function blocking(): Redis {
  return new Redis(REDIS_URL, { maxRetriesPerRequest: null });
}

/** Each run starts from an empty queue. */
export async function reset(redis: Redis, name: string): Promise<void> {
  const keys = await redis.keys(`gq:{${name}}:*`);
  if (keys.length > 0) {
    await redis.del(...keys);
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

/** Waits for the queue to drain: nothing awaiting, deferred or in flight. */
export async function drained(
  stats: () => Promise<{ awaiting: number; deferred: number; inflight: number }>,
): Promise<void> {
  for (;;) {
    const s = await stats();
    if (s.awaiting + s.deferred + s.inflight === 0) {
      return;
    }
    await sleep(20);
  }
}
