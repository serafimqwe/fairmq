import { describe, expect, it, vi } from "vitest";
import { GroupedQueue } from "../src/index.js";
import type { GroupedRedis } from "../src/index.js";
import { nextRunAfter } from "../src/schedules.js";

// What an app without the optional peer dependency gets from `import("cron-parser")`.
vi.mock("cron-parser", () => {
  throw new Error("Cannot find package 'cron-parser'");
});

describe("without cron-parser installed", () => {
  it("names the package when a schedule uses cron", async () => {
    // `schedule` reads Valkey's clock before it computes the first window.
    const redis = Object.assign({} as GroupedRedis, { time: async () => ["0", "0"] });
    const q = new GroupedQueue(redis, { name: "n", ordered: false, leaseMs: 1000 });
    const schedule = q.schedule("daily", {
      every: { cron: "0 9 * * *" },
      item: { group: "g", sub: "s", payload: "" },
    });
    await expect(schedule).rejects.toThrow(/needs the optional peer dependency cron-parser/);
    await expect(nextRunAfter({ cron: "0 9 * * *" }, 0, 0)).rejects.toThrow(/cron-parser/);
  });

  it("still computes ms schedules", async () => {
    expect(await nextRunAfter({ ms: 1000 }, 0, 2500)).toBe(3000);
  });
});
