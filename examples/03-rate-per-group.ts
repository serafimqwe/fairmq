/**
 * Per-group quota at admission: each WhatsApp phone number may send 20 per
 * second. Two numbers with 100 sends each finish in ~4 s, each at its own
 * pace, and the worker never takes an item only to hand it back for lack of
 * quota — `claim` only hands out what the group's bucket admits right now.
 *
 *   pnpm example examples/03-rate-per-group.ts
 */
import { GroupedQueue, startGroupedWorker } from "../src/index.js";
import { blocking, commands, drained, log, reset } from "./shared.js";

const redis = commands();
await reset(redis, "sends");
const queue = new GroupedQueue(redis, {
  name: "sends",
  ordered: false,
  ratePerSecond: 20,
  burst: 20,
  leaseMs: 30_000,
});

for (const phone of ["phone-a", "phone-b"]) {
  for (let i = 0; i < 100; i++) {
    await queue.add({ id: `${phone}-${i}`, group: phone, sub: `${phone}-${i}`, payload: "" });
  }
}

const started = Date.now();
const perSecond = new Map<string, number>();
const worker = startGroupedWorker({
  queue,
  blocking: blocking(),
  concurrency: 50,
  maxAttempts: 3,
  backoffMs: () => 100,
  log,
  handler: async (item) => {
    const second = Math.floor((Date.now() - started) / 1000);
    const key = `${item.group} s${second}`;
    perSecond.set(key, (perSecond.get(key) ?? 0) + 1);
  },
});

await drained(() => queue.stats());
await worker.stop();
for (const [key, count] of [...perSecond].toSorted(([a], [b]) => a.localeCompare(b))) {
  console.log(key, count);
}
console.log(
  `total: ${((Date.now() - started) / 1000).toFixed(1)} s (expected ~4 s: the burst of 20 goes out at once, the other 80 at 20 per s)`,
);
process.exit(0);
