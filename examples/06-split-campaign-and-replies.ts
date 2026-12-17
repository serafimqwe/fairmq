/**
 * Campaign and replies in separate queues, each with its own bucket per number. Rates fit the
 * budget (70 of Meta's 80/s) and rates + bursts fit Meta's limit in the worst second.
 * One shared queue makes replies wait for the whole campaign; two queues do not.
 *   pnpm example examples/06-split-campaign-and-replies.ts
 */
import { GroupedQueue, startGroupedWorker } from "../src/index.js";
import type { GroupedItem } from "../src/index.js";
import { blocking, commands, drained, log, reset, sleep } from "./shared.js";

const PHONE = "phone-1";
const META_LIMIT_PER_SECOND = 80;
const BUDGET_PER_SECOND = 70;
const CAMPAIGN_PER_MINUTE = 1800;
const CAMPAIGN_BURST = 5;
const RESPONSE_PER_SECOND = 40;
const RESPONSE_BURST = 5;

const CAMPAIGN = 1000;
const CONVERSATIONS = 15;
const BUBBLES = 3;

/** The math that has to add up before turning the queues on. */
function checkBudget(): void {
  const steady = CAMPAIGN_PER_MINUTE / 60 + RESPONSE_PER_SECOND;
  const worstSecond = steady + CAMPAIGN_BURST + RESPONSE_BURST;
  console.log(
    `budget: ${CAMPAIGN_PER_MINUTE}/min (${CAMPAIGN_PER_MINUTE / 60}/s) + ${RESPONSE_PER_SECOND}/s = ${steady}/s; ` +
      `worst 1 s window with bursts: ${worstSecond}; budget ${BUDGET_PER_SECOND}, Meta ${META_LIMIT_PER_SECOND}`,
  );
  if (steady > BUDGET_PER_SECOND) {
    throw new Error("the sum of the rates exceeds the number's budget");
  }
  if (worstSecond > META_LIMIT_PER_SECOND) {
    throw new Error("rates + bursts exceed Meta's limit");
  }
}

checkBudget();
const redis = commands();

interface Result {
  replyLatencyMs: Array<number>;
  campaignDuringReplies: number;
  outOfOrder: number;
  sentAt: Array<number>;
}

/** The most sends from the number in any 1 s window. */
function maxPerSecond(sentAt: Array<number>): number {
  const sorted = sentAt.toSorted((a, b) => a - b);
  let max = 0;
  let start = 0;
  for (let end = 0; end < sorted.length; end++) {
    while (sorted[end] - sorted[start] >= 1000) {
      start += 1;
    }
    max = Math.max(max, end - start + 1);
  }
  return max;
}

function workerFor(
  queue: GroupedQueue,
  concurrency: number,
  handler: (item: GroupedItem) => Promise<void>,
) {
  return startGroupedWorker({
    queue,
    blocking: blocking(),
    concurrency,
    maxAttempts: 3,
    backoffMs: () => 100,
    log,
    handler,
  });
}

/** The traffic is the same in both scenarios: the whole campaign, then the conversations. */
async function traffic(campaign: GroupedQueue, replies: GroupedQueue): Promise<void> {
  for (let i = 0; i < CAMPAIGN; i++) {
    await campaign.add({
      id: `hsm-${i}`,
      group: PHONE,
      sub: `send-${i}`,
      payload: `campaign|${Date.now()}`,
    });
  }
  await sleep(500);
  for (let b = 0; b < BUBBLES; b++) {
    for (let c = 0; c < CONVERSATIONS; c++) {
      await replies.add({
        id: `c${c}-b${b}`,
        group: PHONE,
        sub: `conversation-${c}`,
        payload: `reply|${Date.now()}|${b}`,
      });
    }
    await sleep(300);
  }
}

function recorder(result: Result) {
  const lastBubble = new Map<string, number>();
  let pendingReplies = CONVERSATIONS * BUBBLES;
  return async (item: GroupedItem): Promise<void> => {
    result.sentAt.push(Date.now());
    await sleep(20); // the fake Graph API
    const [kind, at, bubble] = item.payload.split("|");
    if (kind === "campaign") {
      if (pendingReplies > 0 && pendingReplies < CONVERSATIONS * BUBBLES) {
        result.campaignDuringReplies += 1;
      }
      return;
    }
    result.replyLatencyMs.push(Date.now() - Number(at));
    if (Number(bubble) !== (lastBubble.get(item.sub) ?? -1) + 1) {
      result.outOfOrder += 1;
    }
    lastBubble.set(item.sub, Number(bubble));
    pendingReplies -= 1;
  };
}

function seconds(ms: number): string {
  return (ms / 1000).toFixed(1);
}

async function run(
  label: string,
  campaign: GroupedQueue,
  replies: GroupedQueue,
  workers: (handler: (item: GroupedItem) => Promise<void>) => Array<{ stop(): Promise<void> }>,
): Promise<void> {
  const result: Result = {
    replyLatencyMs: [],
    campaignDuringReplies: 0,
    outOfOrder: 0,
    sentAt: [],
  };
  const started = Date.now();
  const running = workers(recorder(result));
  await traffic(campaign, replies);
  while (result.replyLatencyMs.length < CONVERSATIONS * BUBBLES) {
    await sleep(20);
  }
  const repliesDoneAt = Date.now();
  await drained(() => campaign.stats());
  await drained(() => replies.stats());
  await Promise.all(running.map((w) => w.stop()));

  const sorted = result.replyLatencyMs.toSorted((a, b) => a - b);
  const pct = (p: number) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
  console.log(`\n${label}`);
  console.log(
    `  reply to the contact: p50 ${pct(0.5)} ms · p95 ${pct(0.95)} ms · max ${sorted.at(-1)} ms`,
  );
  console.log(`  campaign sends during the conversations: ${result.campaignDuringReplies}`);
  console.log(`  conversations out of order: ${result.outOfOrder}`);
  console.log(
    `  number's peak in a 1 s window: ${maxPerSecond(result.sentAt)} (steady ${BUDGET_PER_SECOND}, Meta ${META_LIMIT_PER_SECOND})`,
  );
  console.log(
    `  conversations served in ${seconds(repliesDoneAt - started)} s; everything in ${seconds(Date.now() - started)} s`,
  );
}

// Scenario 1: a single queue, one bucket for the whole budget.
{
  await reset(redis, "shared");
  const shared = new GroupedQueue(redis, {
    name: "shared",
    ordered: true,
    ratePerSecond: BUDGET_PER_SECOND - RESPONSE_BURST,
    burst: RESPONSE_BURST,
    leaseMs: 30_000,
  });
  await run("Single queue (one 70/s bucket for everything)", shared, shared, (handler) => [
    workerFor(shared, 30, handler),
  ]);
}

// Scenario 2: each queue with its own slice of the number.
{
  await reset(redis, "campaign");
  await reset(redis, "response");
  const campaign = new GroupedQueue(redis, {
    name: "campaign",
    ordered: false,
    ratePerSecond: CAMPAIGN_PER_MINUTE / 60,
    burst: CAMPAIGN_BURST,
    leaseMs: 30_000,
  });
  const response = new GroupedQueue(redis, {
    name: "response",
    ordered: true,
    ratePerSecond: RESPONSE_PER_SECOND,
    burst: RESPONSE_BURST,
    leaseMs: 30_000,
  });
  await run("Two queues (campaign at 30/s + replies at 40/s)", campaign, response, (handler) => [
    workerFor(campaign, 20, handler),
    workerFor(response, 20, handler),
  ]);
}

process.exit(0);
