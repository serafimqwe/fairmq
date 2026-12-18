/** A worker in its own process, so a test can SIGKILL it: prints its id once it is listed. */
import { setTimeout as sleep } from "node:timers/promises";
import { Redis } from "ioredis";
import { defineGroupedCommands, GroupedQueue, startGroupedWorker } from "../../src/index.js";

const [url = "", name = ""] = process.argv.slice(2);
const redis = defineGroupedCommands(new Redis(url));
const queue = new GroupedQueue(redis, { name, ordered: true, leaseMs: 3000 });
const worker = startGroupedWorker({
  queue,
  blocking: new Redis(url, { maxRetriesPerRequest: null }),
  concurrency: 4,
  maxAttempts: 3,
  backoffMs: () => 0,
  log: { warn: () => {}, error: () => {} },
  handler: async () => {},
});
for (;;) {
  if ((await queue.workers()).some((w) => w.id === worker.id)) {
    process.stdout.write(`${worker.id}\n`);
    break;
  }
  await sleep(20);
}
