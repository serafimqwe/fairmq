# Usage guide

How to produce and consume with FairMQ in full: the queue and the worker
with their options, bulk adds, deferring an item, and how the worker waits
for work. The [README](../README.md) has the smallest working version;
[AGENTS.md](../AGENTS.md) walks through wiring a service step by step, each
step with a check.

## How it works

Each operation is an atomic Lua script, without locks ([`src/lua/`](../src/lua/)). The clock is the
server's `TIME`, the only one all hosts share. A queue's keys
live under `gq:{<name>}:`, and the hash tag keeps the queue in a single slot.

## Producer and worker

Install and requirements are in the [README](../README.md#install). The
full version of the quick start, with bulk adds:

```ts
import { Redis } from "ioredis";
import {
  defineGroupedCommands,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "fairmq";

const redis = defineGroupedCommands(new Redis(url));
await loadGroupedScripts(redis); // optional: a rejected script fails here
const queue = new GroupedQueue(redis, {
  name: "replies",
  ordered: true, // one item in flight per subgroup
  ratePerSecond: 80, // bucket per group
  leaseMs: 30_000,
});

await queue.add({ id: "msg-1", group: "phone-1", sub: "conversation-9", payload: "{}" });
// bulk producers (a campaign, a backfill): one script run per 500 items
await queue.addMany(
  messages.map((m) => ({ id: m.id, group: m.phone, sub: m.conv, payload: m.id })),
);

const worker = startGroupedWorker({
  queue,
  blocking: new Redis(url, { maxRetriesPerRequest: null }), // the idle BZPOPMIN holds the connection
  concurrency: 10,
  maxAttempts: 5,
  backoffMs: (attempts) => 1000 * 2 ** (attempts - 1),
  log: console,
  handler: async (item) => {
    // throwing GroupedDefer(ms) defers without spending an attempt
  },
});

await worker.stop();
```

A handler that throws is retried after `backoffMs`; `throw new
GroupedDefer(ms)` defers the item without spending an attempt (a `429` with
`Retry-After`), and `isTerminal(err)` drops it at once. The details are in
[Retry and backoff](features.md#retry-and-backoff-without-taking-down-the-external-service);
a multi-step item that keeps its step through `GroupedDefer` is
[example 5](../examples/05-defer-and-steps.ts). To look at the queue while it
runs (`stats()`, `get`, `list`), see [Observability](observability.md).

## How the worker waits

When idle, the worker waits on a `BZPOPMIN` of the queue's `wake` zset. `add`,
`ack` and `reap` set `now` (score 0) when there is work ready, and
`next` with the time when the item is deferred. That is two members at most,
so the signal does not grow with load. Whoever wakes redoes the `claim`.

An empty `claim` says how long to wait: the ms until the next group is ready
(deferred item, bucket token). The worker keeps that time with a LOCAL
timer, which interrupts the wait with `CLIENT UNBLOCK`, because Valkey's blocking
timeout moves in steps of ~100 ms (`hz 10`): measured, a 10 ms timeout
waited 100. The `UNBLOCK` goes over another connection and may arrive before the
`BZPOPMIN`; it returns 0 and the worker retries every 2 ms while that wait
is still standing. A worker already waiting until a given time is registered in
`armed`, and a deferred item due after that wakes no one for nothing.

With no work at all, the wait lasts up to `idleWaitSeconds` (5 s). If the
blocking connection does not return by the timeout plus `blockingGraceMs`, the worker
considers it stuck and reconnects: with `maxRetriesPerRequest: null`, ioredis
resends the command after a drop and the promise may never return.

An item that finishes gives back its slot and takes the next one in the same round trip
(`ackAndPoll`), and a single `reap` per interval counts across all workers.
