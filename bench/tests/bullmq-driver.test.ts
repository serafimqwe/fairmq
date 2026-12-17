import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { loadDriver } from "../drivers/index.js";
import { FEATURES } from "../drivers/types.js";
import type { BenchItem, HandledItem, ProduceOptions, QueueSpec } from "../drivers/types.js";
import { startTestRedis } from "../../tests/redis-container.js";

let url: string;
let stop: () => Promise<void>;
let admin: Redis;

beforeAll(async () => {
  ({ url, stop } = await startTestRedis());
  admin = new Redis(url);
}, 120_000);

afterAll(async () => {
  await admin.quit();
  await stop();
});

beforeEach(async () => {
  await admin.flushall();
});

const queue: QueueSpec = { name: "contract", ordered: false, leaseMs: 30_000 };

function items(count: number, delayMs = 0): Array<BenchItem> {
  const at = Date.now();
  return Array.from({ length: count }, (_, i) => ({
    id: `i${i}`,
    group: `g${i % 3}`,
    sub: `s${i}`,
    seq: i,
    dueAt: at + delayMs,
    delayMs,
  }));
}

/** Produces, works until every item is handled, and returns each item with its start time. */
async function roundTrip(
  name: string,
  batch: Array<BenchItem>,
  opts?: ProduceOptions,
): Promise<Array<HandledItem & { startedAt: number }>> {
  const driver = await loadDriver(name);
  const handled: Array<HandledItem & { startedAt: number }> = [];
  const worker = await driver.work({ url, queue, concurrency: 4 }, async (item) => {
    handled.push({ ...item, startedAt: Date.now() });
  });
  const producer = await driver.producer({ url, queue });
  try {
    await producer.produce(batch, opts);
    for (let waited = 0; handled.length < batch.length && waited < 10_000; waited += 20) {
      await sleep(20);
    }
  } finally {
    await producer.close();
    await worker.stop();
  }
  return handled;
}

// fairqueue's driver resolves the package to `dist/` under vitest; its own suite covers the library.
describe("bullmq driver", () => {
  const name = "bullmq";

  it("hands every item to the handler once, with its group, sub, seq and due time", async () => {
    const batch = items(50);
    const handled = await roundTrip(name, batch);
    const bySeq = handled.toSorted((a, b) => a.seq - b.seq);
    expect(bySeq.map(({ group, sub, seq, dueAt }) => ({ group, sub, seq, dueAt }))).toEqual(
      batch.map(({ group, sub, seq, dueAt }) => ({ group, sub, seq, dueAt })),
    );
  });

  it("starts a delayed item no earlier than its due time", async () => {
    const handled = await roundTrip(name, items(10, 300));
    expect(handled).toHaveLength(10);
    for (const item of handled) {
      expect(item.startedAt).toBeGreaterThanOrEqual(Math.floor(item.dueAt));
    }
  });

  it("adds through the batch API", async () => {
    const handled = await roundTrip(name, items(25), { batch: 10 });
    expect(handled.map((h) => h.seq).toSorted((a, b) => a - b)).toEqual(
      Array.from({ length: 25 }, (_, i) => i),
    );
  });

  it("supports only delay and batch add, with a docs link for every feature", async () => {
    const driver = await loadDriver(name);
    expect([...driver.supports].toSorted()).toEqual(["batchAdd", "delay"]);
    for (const feature of FEATURES) {
      expect(driver.docs[feature]).toMatch(/^https:\/\/docs\.bullmq\.io\//);
    }
  });
});
