import { setTimeout as sleep } from "node:timers/promises";
import { describe, expect, it } from "vitest";
import { createMicroBatcher } from "../src/index.js";

describe("micro-batcher", () => {
  it("gathers what arrives within the window into one batch and resolves each with its own result", async () => {
    const batches: Array<Array<number>> = [];
    const batcher = createMicroBatcher<number, number>({
      maxSize: 10,
      windowMs: 20,
      flush: async (items) => {
        batches.push(items);
        return items.map((item) => item * 2);
      },
    });

    expect(await Promise.all([1, 2, 3].map((n) => batcher.submit(n)))).toEqual([2, 4, 6]);
    expect(batches).toEqual([[1, 2, 3]]);
  });

  it("flushes without waiting for the window when full, one batch at a time", async () => {
    const batches: Array<Array<number>> = [];
    let inFlight = 0;
    let maxInFlight = 0;
    const batcher = createMicroBatcher<number, number>({
      maxSize: 2,
      windowMs: 60_000,
      flush: async (items) => {
        inFlight += 1;
        maxInFlight = Math.max(maxInFlight, inFlight);
        batches.push(items);
        await sleep(5);
        inFlight -= 1;
        return items;
      },
    });

    await Promise.all([1, 2, 3, 4].map((n) => batcher.submit(n)));
    expect(batches).toEqual([
      [1, 2],
      [3, 4],
    ]);
    expect(maxInFlight).toBe(1);
  });

  it("rejects the whole batch when the write fails, and the next batch goes on", async () => {
    let calls = 0;
    const batcher = createMicroBatcher<number, number>({
      maxSize: 5,
      windowMs: 5,
      flush: async (items) => {
        calls += 1;
        if (calls === 1) {
          throw new Error("db down");
        }
        return items;
      },
    });

    await expect(batcher.submit(1)).rejects.toThrow("db down");
    expect(await batcher.submit(2)).toBe(2);
  });
});
