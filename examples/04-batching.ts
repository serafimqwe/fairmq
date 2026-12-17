/**
 * Write batching: delivery receipts (`sent`, `delivered`, `read`) arrive by
 * the thousands, each one a queue item. Writing them one by one costs a
 * database round trip per receipt. With `createMicroBatcher`, concurrent
 * handlers hand the receipt to the batch and wait for ITS outcome: the
 * database sees one write per batch, and each item keeps its own retry and
 * failure.
 *
 * The batch goes out when full (`maxSize`) or when the oldest has waited
 * `windowMs`. An item the batch does not settle (`single`) takes the
 * one-by-one path — the batch only handles the common case.
 *
 *   pnpm example examples/04-batching.ts
 */
import { createMicroBatcher, GroupedQueue, startGroupedWorker } from "../src/index.js";
import { blocking, commands, drained, log, reset, sleep } from "./shared.js";

interface Receipt {
  messageId: string;
  status: "sent" | "delivered" | "read" | "failed";
}

type Outcome = { kind: "applied" } | { kind: "single" };

/** The fake database: 5 ms per round trip, whether for one receipt or a hundred. */
let roundTrips = 0;
const batchSizes: Array<number> = [];

async function writeReceipts(receipts: Array<Receipt>): Promise<Array<Outcome>> {
  roundTrips += 1;
  batchSizes.push(receipts.length);
  await sleep(5);
  // `failed` has its own rule (reroutes the flow, alerts the agent): it stays
  // out of the batch and goes back to the handler.
  return receipts.map((r) => (r.status === "failed" ? { kind: "single" } : { kind: "applied" }));
}

async function writeOne(_receipt: Receipt): Promise<void> {
  roundTrips += 1;
  await sleep(5);
}

const batcher = createMicroBatcher<Receipt, Outcome>({
  maxSize: 100,
  windowMs: 10,
  flush: writeReceipts,
});

const redis = commands();
await reset(redis, "receipts");
const queue = new GroupedQueue(redis, { name: "receipts", ordered: false, leaseMs: 30_000 });

const RECEIPTS = 2000;
const statuses = ["sent", "delivered", "read"] as const;
for (let i = 0; i < RECEIPTS; i++) {
  const receipt: Receipt = {
    messageId: `wamid-${Math.floor(i / 3)}`,
    status: i % 97 === 0 ? "failed" : statuses[i % 3],
  };
  await queue.add({
    id: `r-${i}`,
    group: `phone-${i % 4}`,
    sub: `r-${i}`,
    payload: JSON.stringify(receipt),
  });
}

const started = Date.now();
const worker = startGroupedWorker({
  queue,
  blocking: blocking(),
  concurrency: 100,
  maxAttempts: 3,
  backoffMs: () => 100,
  log,
  handler: async (item) => {
    // SAFETY: the payload was written above with JSON.stringify of a Receipt.
    const receipt = JSON.parse(item.payload) as Receipt;
    const outcome = await batcher.submit(receipt);
    if (outcome.kind === "single") {
      await writeOne(receipt);
    }
  },
});

await drained(() => queue.stats());
await worker.stop();
const sorted = batchSizes.toSorted((a, b) => a - b);
console.log(`${RECEIPTS} receipts in ${Date.now() - started} ms`);
console.log(
  `database round trips: ${roundTrips} — the batches, plus one per "failed" (one by one would be ${RECEIPTS})`,
);
console.log(
  `batches: ${sorted.length}, median ${sorted[Math.floor(sorted.length / 2)]}, largest ${sorted.at(-1)}`,
);
process.exit(0);
