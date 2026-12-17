import { describe, expect, it } from "vitest";
import driver, { fromGroupId, groupIdFor, handledItem } from "../drivers/groupmq/driver.js";
import { encodePayload } from "../drivers/payload.js";
import type { BenchItem } from "../drivers/types.js";

const item: BenchItem = {
  id: "q7",
  group: "g3",
  sub: "s1503",
  seq: 2,
  dueAt: 1_700_000_000_123.5,
  delayMs: 0,
};

describe("groupmq driver", () => {
  it("makes each fairqueue sub a GroupMQ group when ordered, and gets both back", () => {
    const groupId = groupIdFor(item, true);
    expect(fromGroupId(groupId)).toEqual({ group: "g3", sub: "s1503" });
    expect(groupIdFor({ group: "g3", sub: "s1504" }, true)).not.toBe(groupId);
  });

  it("makes each fairqueue group a GroupMQ group when unordered", () => {
    expect(groupIdFor(item, false)).toBe("g3");
    expect(groupIdFor({ group: "g3", sub: "s1504" }, false)).toBe("g3");
  });

  it("hands the shared handler the item's sequence and due time", () => {
    const job = { groupId: groupIdFor(item, true), data: encodePayload(item) };
    expect(handledItem(job)).toEqual({ group: "g3", sub: "s1503", seq: 2, dueAt: item.dueAt });
  });

  it("claims only the features GroupMQ documents, with a link for each missing one", () => {
    expect([...driver.supports].toSorted()).toEqual(["delay", "ordered"]);
    for (const feature of ["groups", "groupRate", "batchAdd"] as const) {
      expect(driver.docs[feature]).toMatch(/^https:\/\//);
    }
    expect(driver.version).toBe("1.1.0");
  });
});
