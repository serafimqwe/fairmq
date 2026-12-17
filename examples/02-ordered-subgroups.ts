/**
 * Order per subgroup: 50 conversations run in parallel on 16 slots, but each one's messages
 * leave in arrival order, even with handlers of random duration.
 *   pnpm example examples/02-ordered-subgroups.ts
 */
import { GroupedQueue, startGroupedWorker } from "../src/index.js";
import { blocking, commands, drained, log, reset, sleep } from "./shared.js";

const redis = commands();
await reset(redis, "chat");
const queue = new GroupedQueue(redis, { name: "chat", ordered: true, leaseMs: 30_000 });

const CONVERSATIONS = 50;
const MESSAGES = 20;
for (let m = 0; m < MESSAGES; m++) {
  for (let c = 0; c < CONVERSATIONS; c++) {
    await queue.add({
      id: `c${c}-m${m}`,
      group: `phone-${c % 3}`, // the sending phone number
      sub: `conversation-${c}`, // order holds here
      payload: String(m),
    });
  }
}

const seen = new Map<string, Array<number>>();
let maxParallel = 0;
const worker = startGroupedWorker({
  queue,
  blocking: blocking(),
  concurrency: 16,
  maxAttempts: 3,
  backoffMs: () => 100,
  log,
  handler: async (item) => {
    maxParallel = Math.max(maxParallel, worker.active);
    await sleep(Math.random() * 10);
    seen.set(item.sub, [...(seen.get(item.sub) ?? []), Number(item.payload)]);
  },
});

await drained(() => queue.stats());
await worker.stop();
const outOfOrder = [...seen.values()].filter((list) => list.some((m, i) => m !== i)).length;
console.log(`${CONVERSATIONS * MESSAGES} messages, up to ${maxParallel} in parallel`);
console.log(`conversations out of order: ${outOfOrder}`);
process.exit(0);
