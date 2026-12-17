import { describe, expect, it } from "vitest";
import { GroupedDefer } from "../src/index.js";

describe("GroupedDefer.is", () => {
  it("recognizes a defer from this copy of fairqueue or another", () => {
    const fromOtherCopy = Object.assign(new Error("deferred 5ms"), {
      [Symbol.for("fairqueue.GroupedDefer")]: true,
      delayMs: 5,
      opts: {},
    });
    expect(GroupedDefer.is(new GroupedDefer(5))).toBe(true);
    expect(GroupedDefer.is(fromOtherCopy)).toBe(true);
  });

  it("rejects anything else", () => {
    expect(GroupedDefer.is(new Error("boom"))).toBe(false);
    expect(GroupedDefer.is(null)).toBe(false);
    expect(GroupedDefer.is("deferred")).toBe(false);
  });
});
