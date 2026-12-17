/**
 * Each phone number's limit set at runtime, without restarting any worker.
 *
 * Two numbers, each with campaign and conversation. A number's limit comes
 * from outside (at Meta, the number's throughput: 80/s by default, more on
 * the higher tier) and changes while the queue runs. When it changes,
 * `applyNumberLimit`:
 *
 *   1. splits the new limit across the queues (`splitBudget`: conversation
 *      weighs 4, campaign 3, 12.5% headroom for what goes out outside the
 *      queues);
 *   2. writes each queue's slice for THAT number (`setGroupRate`).
 *
 * The next `claim` from any worker already uses the new rate. A number
 * without its own rate keeps the queue's, which is the split of the default
 * limit.
 *
 * Timeline:
 *   0 s  phone-a at the default (80/s); phone-b already known as 200/s
 *   5 s  phone-a goes up to 200/s
 *  10 s  phone-b drops to 20/s
 *
 *   pnpm example examples/07-dynamic-number-limits.ts
 */
import { GroupedQueue, splitBudget, startGroupedWorker } from "../src/index.js";
import type { GroupedItem, GroupedWorker } from "../src/index.js";
import { blocking, commands, log, reset, sleep } from "./shared.js";

const SHARES = [
  { name: "response", weight: 4 },
  { name: "campaign", weight: 3 },
] as const;
const DEFAULT_LIMIT = 80;
const PHONES = ["phone-a", "phone-b"];
const SECONDS = 15;
/** What contacts send per second on each number: more than the conversation slice. */
const REPLIES_PER_SECOND = 120;

function budgetFor(limitPerSecond: number) {
  return splitBudget(SHARES, { limitPerSecond, headroomPerSecond: limitPerSecond * 0.125 });
}

const redis = commands();
await reset(redis, "campaign");
await reset(redis, "response");

// The queue's default is the split of the default limit; it applies to every number without its own rate.
const [defaultResponse, defaultCampaign] = budgetFor(DEFAULT_LIMIT);
const queues = {
  response: new GroupedQueue(redis, {
    name: "response",
    ordered: true,
    leaseMs: 30_000,
    ratePerSecond: defaultResponse.ratePerSecond,
    burst: defaultResponse.burst,
  }),
  campaign: new GroupedQueue(redis, {
    name: "campaign",
    ordered: false,
    leaseMs: 30_000,
    ratePerSecond: defaultCampaign.ratePerSecond,
    burst: defaultCampaign.burst,
  }),
};

/** The one place that changes a number's limit. */
async function applyNumberLimit(phone: string, limitPerSecond: number): Promise<void> {
  const slices = budgetFor(limitPerSecond);
  for (const slice of slices) {
    await queues[slice.name].setGroupRate(phone, {
      ratePerSecond: slice.ratePerSecond,
      burst: slice.burst,
    });
  }
  const text = slices.map((s) => `${s.name} ${s.ratePerSecond}/s (burst ${s.burst})`).join(" + ");
  console.log(`  >> ${phone}: limit ${limitPerSecond}/s → ${text}`);
}

// Count per second, per number and per queue.
const started = Date.now();
const counts = new Map<string, number>();
function count(item: GroupedItem, kind: string): void {
  const second = Math.floor((Date.now() - started) / 1000);
  const key = `${second}|${item.group}|${kind}`;
  counts.set(key, (counts.get(key) ?? 0) + 1);
}

function worker(queue: GroupedQueue, kind: string): GroupedWorker {
  return startGroupedWorker({
    queue,
    blocking: blocking(),
    concurrency: 50,
    maxAttempts: 3,
    backoffMs: () => 100,
    log,
    handler: async (item) => {
      count(item, kind);
      await sleep(20); // the fake Graph API
    },
  });
}

// The whole campaign is already queued: more than any slice can handle.
for (const phone of PHONES) {
  for (let i = 0; i < 4000; i++) {
    await queues.campaign.add({
      id: `${phone}-hsm-${i}`,
      group: phone,
      sub: `send-${i}`,
      payload: "",
    });
  }
}

console.log(
  `queue default (limit ${DEFAULT_LIMIT}/s): conversation ${defaultResponse.ratePerSecond}/s, campaign ${defaultCampaign.ratePerSecond}/s`,
);
console.log("0 s");
await applyNumberLimit("phone-b", 200);

const workers = [worker(queues.response, "response"), worker(queues.campaign, "campaign")];

// Contacts chatting on both numbers, in 40 conversations each.
let replySeq = 0;
const replies = setInterval(() => {
  for (const phone of PHONES) {
    for (let i = 0; i < REPLIES_PER_SECOND / 10; i++) {
      replySeq += 1;
      void queues.response.add({
        id: `${phone}-r-${replySeq}`,
        group: phone,
        sub: `conversation-${replySeq % 40}`,
        payload: "",
      });
    }
  }
}, 100);

await sleep(5000);
console.log("5 s");
await applyNumberLimit("phone-a", 200);
await sleep(5000);
console.log("10 s");
await applyNumberLimit("phone-b", 20);
await sleep(5000);

clearInterval(replies);
await Promise.all(workers.map((w) => w.stop()));

console.log("\n s  | phone-a: response campaign total | phone-b: response campaign total");
for (let s = 0; s < SECONDS; s++) {
  const row = PHONES.map((phone) => {
    const r = counts.get(`${s}|${phone}|response`) ?? 0;
    const c = counts.get(`${s}|${phone}|campaign`) ?? 0;
    return `${String(r).padStart(8)} ${String(c).padStart(8)} ${String(r + c).padStart(5)}`;
  });
  console.log(`${String(s).padStart(3)} | ${row.join("          | ")}`);
}
process.exit(0);
