/**
 * Fair rotation: customer "big" dumps 1,000 items, then "small" arrives
 * with 5. In a FIFO queue, the 5 would wait behind the 1,000. Here `claim`
 * serves the group that has waited longest, so "small" finishes among the
 * first items processed.
 *
 *   pnpm example examples/01-fair-groups.ts
 */
import { GroupedQueue, startGroupedWorker } from "../src/index.js";
import { blocking, commands, drained, log, reset } from "./shared.js";

const redis = commands();
await reset(redis, "fair");
const queue = new GroupedQueue(redis, { name: "fair", ordered: false, leaseMs: 30_000 });

for (let i = 0; i < 1000; i++) {
  await queue.add({ id: `big-${i}`, group: "big", sub: `big-${i}`, payload: "" });
}
for (let i = 0; i < 5; i++) {
  await queue.add({ id: `small-${i}`, group: "small", sub: `small-${i}`, payload: "" });
}

let processed = 0;
const smallDoneAt: Array<number> = [];
const worker = startGroupedWorker({
  queue,
  blocking: blocking(),
  concurrency: 4,
  maxAttempts: 3,
  backoffMs: () => 100,
  log,
  handler: async (item) => {
    processed += 1;
    if (item.group === "small") {
      smallDoneAt.push(processed);
    }
  },
});

await drained(() => queue.stats());
await worker.stop();
console.log(`"small" was processed at positions ${smallDoneAt.join(", ")} of ${processed}`);
console.log("plain FIFO: positions 1001 to 1005");
process.exit(0);
