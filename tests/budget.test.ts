import { describe, expect, it } from "vitest";
import { BudgetExceededError, checkBudget, splitBudget } from "../src/index.js";

const SHARES = [
  { name: "response", weight: 4 },
  { name: "campaign", weight: 3 },
] as const;

describe("budget", () => {
  it("splits by weight and always fits both rules", () => {
    for (const limit of [20, 80, 200, 1000]) {
      for (const headroom of [0, 5, 10]) {
        const slices = splitBudget(SHARES, { limitPerSecond: limit, headroomPerSecond: headroom });
        const report = checkBudget(slices, { limitPerSecond: limit, headroomPerSecond: headroom });
        expect(report.slowSlices).toEqual([]);
        expect(slices[0]!.ratePerSecond / slices[1]!.ratePerSecond).toBeCloseTo(4 / 3, 1);
      }
    }
  });

  it("gives 80/s with 10 of headroom as 40 + 30", () => {
    const [response, campaign] = splitBudget(SHARES, { limitPerSecond: 80, headroomPerSecond: 10 });
    expect(response).toEqual({ name: "response", weight: 4, ratePerSecond: 40, burst: 2 });
    expect(campaign).toEqual({ name: "campaign", weight: 3, ratePerSecond: 30, burst: 2 });
  });

  it("refuses a split whose worst second passes the limit", () => {
    const slices = [
      { name: "response", ratePerSecond: 40, burst: 40 },
      { name: "campaign", ratePerSecond: 30, burst: 30 },
    ];
    expect(() => checkBudget(slices, { limitPerSecond: 80 })).toThrow(BudgetExceededError);
  });

  it("names the slice whose burst is too small for its rate", () => {
    const report = checkBudget([{ name: "campaign", ratePerSecond: 300, burst: 2 }], {
      limitPerSecond: 400,
    });
    expect(report.slowSlices).toEqual(["campaign"]);
  });
});
