/**
 * `GroupedDefer`: a 429 `Retry-After` requeues without spending an attempt, and a multi-step
 * item swaps its `payload` to resume from its step. The slot stays free during the pause.
 *   pnpm example examples/05-defer-and-steps.ts
 */
import { GroupedDefer, GroupedQueue, startGroupedWorker } from "../src/index.js";
import { blocking, commands, drained, log, reset } from "./shared.js";

interface Sequence {
  bubbles: Array<string>;
  next: number;
}

const redis = commands();
await reset(redis, "sequence");
const queue = new GroupedQueue(redis, { name: "sequence", ordered: true, leaseMs: 30_000 });

const sequence: Sequence = {
  bubbles: ["Hi!", "Your order has shipped.", "It arrives tomorrow."],
  next: 0,
};
await queue.add({
  id: "seq-1",
  group: "phone-a",
  sub: "conversation-1",
  payload: JSON.stringify(sequence),
});

let throttledOnce = false;
const started = Date.now();
const worker = startGroupedWorker({
  queue,
  blocking: blocking(),
  concurrency: 4,
  maxAttempts: 3,
  backoffMs: () => 100,
  log,
  handler: async (item) => {
    // SAFETY: the payload is always a Sequence written with JSON.stringify.
    const seq = JSON.parse(item.payload) as Sequence;
    const at = `${((Date.now() - started) / 1000).toFixed(1)}s`;

    if (seq.next === 1 && !throttledOnce) {
      throttledOnce = true;
      console.log(at, "429 Retry-After: 1 → deferred, attempts:", item.attempts);
      throw new GroupedDefer(1000);
    }

    console.log(at, "sent:", seq.bubbles[seq.next]);
    const next = seq.next + 1;
    if (next < seq.bubbles.length) {
      // The "typing" pause between bubbles: the item comes back with the new step.
      throw new GroupedDefer(500, { payload: JSON.stringify({ ...seq, next }) });
    }
  },
});

await drained(() => queue.stats());
await worker.stop();
process.exit(0);
