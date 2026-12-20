<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/banner-dark.svg">
    <img alt="FairMQ: fair, grouped job queues for Valkey and Redis" src="assets/brand/banner-light.svg" width="800">
  </picture>
</p>

# FairMQ

> **Renamed from `@jacksonserafim/fairqueue`.** To migrate, change the import
> to `fairmq`; nothing else changes, and the data in Valkey stays as it is.

Grouped queue on Valkey/Redis. The producer says who each item belongs to
(`group` and `sub`), and `claim` decides whose turn it is:

- **Fair rotation between groups.** Whoever has waited longest is served first.
  A group with 10k items does not hold back the group that has one.
- **Order per subgroup.** In ordered mode, each subgroup has one item in flight
  at a time, in arrival order. The order holds under any concurrency and across
  processes.
- **Quota at admission.** Each group can have a token bucket
  (`ratePerSecond`, `burst`). `claim` only hands out what the bucket admits now,
  so the worker does not take the item only to give it back for lack of quota.
- **At-least-once, with an owner.** The item in flight has a lease and an owner
  token. The worker renews the leases of all its items in a single round trip; if it
  dies, `reap` returns the item. A worker that lost the lease can no longer
  `ack`, `fail` or `extend` the item someone else took.

Each operation is an atomic Lua script, without locks ([`src/lua/`](src/lua/)). The clock is the
server's `TIME`, the only one all hosts share. A queue's keys
live under `gq:{<name>}:`, and the hash tag keeps the queue in a single slot.

This is BullMQ Pro's "Groups" pattern, built as a small, open
engine: about 4,000 lines of TS and Lua (about 3,000 without comments and
blank lines), with `ioredis` as the only required dependency.
[`cron-parser`](https://www.npmjs.com/package/cron-parser) (cron schedules)
and [`@opentelemetry/api`](https://www.npmjs.com/package/@opentelemetry/api)
(the `/otel` entry point) are optional peers.

## Usage

```bash
pnpm add fairmq@beta ioredis
```

Node 22+, Redis 6.2+ or Valkey, standalone or in cluster mode. Optional peers:
`cron-parser@5`, only for `cron` schedules, and `@opentelemetry/api` >= 1.7,
only for `fairmq/otel`. Before production:
[Going to production](docs/production.md) and
[Where to host Valkey](docs/hosting.md). An agent wiring the queue
into a project starts with [AGENTS.md](AGENTS.md).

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

`queue.stats()` returns `awaiting`, `deferred`, `inflight`,
`oldestAwaitingMs` and `groups`, read from counters kept up to date by every operation,
without scanning the queue, and `counters`: `done`, `dropped`, `retried`, `deferred`,
`reaped` and `stale`, which only grow (the Prometheus counter format; the
rate is the derivative), and `deadLetters`, how many dropped items the dead
letter set holds now. `paused` and `pausedAll` say what
[pause](#pausing-a-group-or-the-queue) holds, `workers` how many
workers are alive ([below](#observability-pending-failing-slow)), and
`schedules` how many [schedules](#schedules-repeated-items) are set.

`queue.get(id)` returns one item with its state (`awaiting`, `deferred`, or
`inflight` with `leaseEndsAt`), or `null` once it left the queue;
`queue.list(state, { cursor, limit })` pages through the items in one state,
at most 1000 per call:

```ts
let cursor: string | null = null;
do {
  const page = await queue.list("inflight", { cursor, limit: 100 });
  for (const item of page.items) console.log(item.id, item.group, item.leaseEndsAt);
  cursor = page.cursor;
} while (cursor !== null);
```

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

## What the queue covers

The usual problems of a job queue, one by one: what FairMQ
solves, how, and what is left to the user.

### Concurrency and locks: two workers taking the same job

**Covered.** `claim` is a Lua script, and Valkey runs one script at a
time: two workers never get the same item, without a lock or `WATCH`. Whoever
takes it gets an **owner token** (`item.token`). `ack`, `fail` and `extend`
only work with the current token, so a worker that lost the lease (GC
pause, slow network) can no longer complete or return the item another
worker took: the call returns `false` and counts `stale`. In ordered mode,
each subgroup (the conversation) has at most one item in flight, across any number
of processes.

### Retry and backoff without taking down the external service

**Covered, with jitter left to the user.** A handler that throws
goes back to the queue after `backoffMs(attempts)`, up to `maxAttempts`;
`isTerminal(err)` gives up right away, without spending the remaining attempts.
`backoffMs` is a function, so exponential with jitter is one line:

```ts
backoffMs: (n) => Math.min(60_000, 1000 * 2 ** (n - 1)) * (0.5 + Math.random() / 2),
```

What really protects the external service is the **admission quota**: the
per-group token bucket (`ratePerSecond`, `burst`, or `setGroupRate`) makes
`claim` not hand out what would go over the limit, so the queue does not hammer the
service only to back off afterwards. A `429` with `Retry-After` becomes
`throw new GroupedDefer(ms)`: the item goes back to the queue without spending an
attempt.

When the service goes down, `queue.pause(group, untilMs)` stops the whole group
at once instead of letting each item spend its attempts on its own; see
[Pausing a group or the queue](#pausing-a-group-or-the-queue). The breaker
itself (when to open, when to probe) is yours: FairMQ gives the brake.

### Dead letter queue (DLQ)

**Covered.** An item that runs out of attempts, that `isTerminal` rejects, or
whose lease expires on its last attempt (`reap`) leaves the queue for the dead
letter set, with its payload, group, sub, attempts, when it was dropped, the
reason (`attempts`, `terminal` or `reaped`) and the last error as a short
`name: message` string, cut to 200 characters. The `dropped` counter counts
it as before.

```ts
const page = await queue.listDropped({ cursor: null, limit: 100 }); // oldest drop first
for (const dead of page.items) console.log(dead.id, dead.reason, dead.error);
await queue.retryDropped("msg-42"); // back to the queue as a new arrival, attempts reset
await queue.purgeDropped({ olderThanMs: 24 * 3600 * 1000 }); // returns how many it deleted
```

`retryDropped` returns `false` for an id that is not in the set, and throws
if an item with that id was added again meanwhile: `add` is idempotent by
id, so the two can't both be in the queue. A new drop of the same id
replaces its dead letter.

The set is capped, because Valkey runs `noeviction` and a failure storm must
not fill it: `deadLetter: { maxCount, maxAgeMs }` on the queue, by default
10,000 items and 7 days. Each drop trims the oldest past either cap, a few at
a time, and so does each `reap` interval, so the age cap holds without new
drops. `deadLetter: false` deletes a dropped item, payload included, as
before. The dead letters keep the payload and an error message: see
"Sensitive data" in [Going to production](docs/production.md).

### Stalled jobs: the worker died mid-job

**Covered.** Every item in flight has a lease (`leaseMs`). The worker renews the
leases of all its items in a single round trip, on a timer. If the process
dies, the lease expires and `reap` returns the item to the queue, counting one
attempt (`reaped` counter). `reap` runs in every worker, but only one per
interval counts across all of them, through a lock in Valkey. A worker that comes back
after that finds the token advanced and does not touch the item.

An item that brings down the PROCESS (out of memory, `process.exit`, the
"poison job") never reaches the handler's `catch`. `reap` returns it with one
more attempt and, when the lease expires on the last one, drops it (`dropped`).

### Scheduling and priority

| What                                       | Status                                                                                                                                                                                                   |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Delay (`delayMs` on `add`, `GroupedDefer`) | Covered, with ms precision: p99 delay of 2–3 ms measured (see [Performance](#performance))                                                                                                               |
| Rate limit per tenant or key               | Covered: the group is the key (a phone number, a tenant), with its own bucket and a rate that can be changed while the queue runs ([Per-group limits](#per-group-limits-at-runtime))                     |
| Fairness between tenants                   | Covered: the rotation between groups. A tenant with 10k items does not hold back a tenant with one                                                                                                       |
| Deduplication                              | Covered: `add` is idempotent by `id` while the item is in the queue                                                                                                                                      |
| Priority                                   | **Not covered.** Within a queue, rotation applies, not priority. The way is one queue per class (replies in one, campaign in another, as in example 6), each with its own workers and slice of the limit |
| Cron (repeated jobs)                       | Covered: `queue.schedule(key, { every: { cron, tz } \| { ms }, item })` fires one run per window across hosts, with no extra process ([Schedules](#schedules-repeated-items))                            |

### Observability: pending, failing, slow

**Partial.** `queue.stats()` is one script of a dozen sorted-set counts and
hash reads, O(log n) in the queue's size, without scanning the queue:

- **pending:** `awaiting` (ready), `deferred` (deferred), `inflight` (in
  flight), `groups` (groups with work) and `oldestAwaitingMs` (how long
  the oldest one has been waiting, the queue's lag);
- **held:** `paused` (groups paused by `pause`) and `pausedAll` (`pauseAll`
  in effect);
- **recurring:** `schedules` (schedules set with `schedule`);
- **failing:** the `retried`, `dropped`, `reaped` and `stale` counters, which
  only grow, along with `done` and `deferred`. The rate is the derivative, as with a
  Prometheus counter. `deadLetters` is how many dropped items are kept now
  (`queue.listDropped` lists them).

The worker logs each retry, drop, lost lease and stuck connection through the
`log` it receives (a `pino` works).

**Who is consuming:** `queue.workers()` lists the live workers, oldest
first and at most 1000 (no cursor), each as `{ id, host, pid, concurrency,
busy, startedAt, lastSeenMs }` (`busy`: items in flight at the last
heartbeat; `id` is `worker.id`).
`stats().workers` is the live count, in O(log W). Each worker sends a
heartbeat with its lease renewal, every `max(1 s, leaseMs / 3)`, in the
same script call, so a busy worker pays no extra round trip and an idle one
one call per interval. `worker.stop()` unlists the worker at once; a worker
that is killed or frozen drops out after three missed heartbeats
(`max(3 s, ~leaseMs)`, fixed); `queue.removeWorker(id)` unlists one at once,
e.g. after an operator kills it. All the times are Valkey's, so a worker with
a wrong clock still reports right. `startedAt` is the first heartbeat: a
worker cut off from Valkey for longer than the window is listed again with a
new `startedAt`. Each live worker costs one zset member and one small hash,
both expiring on their own, so a dead worker leaves nothing behind. In a
rolling deploy, workers still on a version without heartbeats are not listed
or counted until they are replaced.

To look at single items, without reading keys by hand: `queue.get(id)` gives the
item (payload, group, sub, attempts, `enqueuedAt`, `readyAt`, and `trace` when
`add` received one) and its state,
decided by the server's clock: `awaiting`, `deferred`, or `inflight` with the
lease end. `queue.list(state, { cursor, limit })` pages through one state in
score order (ready at, or lease end), read-only and at most 1000 items per call.
It is a live view, not a snapshot: an item that changes state between two pages
may be missed or seen twice.

**Which group is behind:** `queue.groupsWaiting(n)` returns up to `n` groups
that have waited longest for their turn, longest first, each as
`{ group, waitingMs, state }`. It reads the `ready` zset against Valkey's
clock in O(log G + n), so it is cheap enough to export next to `stats()`:

- `state: "ready"`: the group has an item due and waits for a worker;
  `waitingMs` is how long. A group stuck here means too few workers.
- `state: "rate-limited"`: the group waits for its bucket's next token;
  `waitingMs` is the time until that token. A group stuck here means its
  rate is too low for what it receives.
- `state: "paused"`: someone called `pause`; `waitingMs` is the time until
  it ends, `-1` when it lasts until `resume`. Paused groups come after the
  others. `pauseAll` doesn't change the states: read `stats().pausedAll`.

It measures the wait for a **turn**, not the age of the group's oldest item:
a group served a moment ago shows a short wait even with an old backlog
behind it. Groups with everything in flight, or with only deferred items
(a delay, a backoff), are not waiting for a turn and don't appear. A group
shows as `rate-limited` once a `claim` has found its bucket empty.

**One group's backlog:** `queue.groupStats(group)` returns
`{ oldestAwaitingMs, awaiting, exact, paused, pausedAll }` on Valkey's clock.
`oldestAwaitingMs` is how long the group's longest-ready subgroup has waited;
`awaiting` sums the items of its ready subgroups, reading at most
`GROUP_STATS_BUDGET` (1,000) of them, so a group with 50,000 subgroups costs
under 1 ms of Valkey time. Past the budget, `awaiting` is a lower bound and
`exact` is `false`. In ordered mode, items queued behind an in-flight head
count once that head is acked. It has no in-flight count: in-flight items
are indexed for the whole queue, not per group, so counting one group's
would mean scanning all of them. To see them, page through
`list("inflight")` and filter by `item.group`.

**Slow:** the worker's `onStart` and `onSettled` hooks measure each item.
`waitMs` is how long the item waited ready, from `readyAt` to its claim, both
on Valkey's clock, so a worker whose clock is off still reports it right.
`runMs` is the handler's duration. `onSettled` fires exactly once per claimed
run, after `onStart`, with the outcome: `done`, `retried`, `deferred`,
`dropped`, `lost` (the lease passed to another worker, or Valkey failed the
bookkeeping) or `skipped` (a schedule's run whose schedule was removed or
replaced; no handler ran, and `runMs` is 0). A retried schedule run whose
window already fired runs the handler normally.

```ts
startGroupedWorker({
  // ...
  onSettled: ({ item, outcome, waitMs, runMs }) => {
    waitHistogram.observe({ outcome }, waitMs);
    runHistogram.observe({ outcome }, runMs);
  },
});
```

Hooks are synchronous and run on the item's path, so keep them cheap; one that
throws is logged and doesn't change the item's outcome. `combineHooks(mine,
adapter)` runs several sets.

**OpenTelemetry:** `fairmq/otel` exports all of the above
as `fairmq.*` instruments, with `@opentelemetry/api` as an optional peer
dependency. `instrumentQueue(queue, { meter })` runs in one process per queue
(the queue-wide numbers, pauses and dead letters, and the groups waiting
longest, by rank; their names are opt-in through `groupLabel`, at one series
per group that enters the top N);
`workerMetrics(queue, { meter, concurrency })` gives every worker hooks for
item wait, duration and slots, and `dispose()` to call after `worker.stop()`.
The [metrics reference](docs/metrics.md) lists every instrument, its stability and the alerts in PromQL. No dashboards ship.
For traces, `withTrace(input)` stores the producer's `traceparent` in the item
(or `traceProducer(queue, { tracer })` traces each `add` as a producer span
and stores that one), and `traceHooks(queue, { tracer })` traces each handler
run as a consumer span linked to it ([Traces](docs/metrics.md#traces)).

**Charts without Prometheus:** `history: {}` on the queue (off by default)
keeps the counters per minute in Valkey, for 7 days
(`history: { retentionMinutes }` keeps fewer). `queue.history({ from, to })`
returns one bucket per minute, oldest first, with a minute without settles
as zeros:

```ts
const queue = new GroupedQueue(redis, { ...options, history: {} });
const lastHour = await queue.history({ from: Date.now() - 3_600_000 });
// [{ minuteMs: 1797500000000, done: 812, dropped: 0, retried: 3, deferred: 0, reaped: 0, stale: 0 }, ...]
```

`from` and `to` are epoch ms, both minutes included, at most 7 days back and
never past now; without `from`, the last `retentionMinutes` (7 days on a queue
without the option). Minutes are on Valkey's clock. A read is one script that walks every
minute of the range: all 7 days take ~18 ms of Valkey (about 2.6 ms per day), so poll
a dashboard with a narrow range (the last hour) and read the whole week on
demand. Each settle adds one write to the
script that already bumps the counter, with no extra round trip (cost in
[Performance](#per-minute-history-on-and-off)); each minute is one small hash
that expires on its own when it leaves the retention, so old minutes go
away even when the queue is idle. Every process that settles items (workers,
and any process that calls `ack`, `fail` or `reap`) must pass the same
`history` option: one without it doesn't count in the buckets. A process that
only reads, such as a dashboard, needs no option: `history()` reads whatever
buckets the writers left. With OpenTelemetry, skip it: your backend already keeps the history
([why](docs/metrics.md#per-minute-history-in-valkey)).

Missing: apart from `groupsWaiting`, `groupStats` and the optional
`group_label`, the numbers are for the whole queue, and `list` does not filter by group.

## Examples

Each one runs on its own against a Valkey/Redis (`REDIS_URL`, default
`redis://localhost:6379`) and prints what it demonstrates:

```bash
docker run -d --rm -p 6379:6379 valkey/valkey:8-alpine
pnpm example examples/04-batching.ts
```

| Example                            | What it shows                                                                                         | Output of one run                                                                                                                                           |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `01-fair-groups.ts`                | A customer with 1,000 items does not hold back the one that arrives with 5                            | the 5 come out at positions 2, 4, 6, 8 and 10 of 1,005; in FIFO they would be the last                                                                      |
| `02-ordered-subgroups.ts`          | 50 conversations in parallel, each in arrival order                                                   | 1,000 messages, 16 in parallel, 0 conversations out of order                                                                                                |
| `03-rate-per-group.ts`             | Quota of 20/s per phone number, applied in `claim`                                                    | ~20 per second per phone number after the burst; 200 sends in ~4 s                                                                                          |
| `04-batching.ts`                   | Batched receipts with `createMicroBatcher`: one write per batch, retry per item                       | 2,000 receipts, 41 round trips to the database (20 batches of up to 100 + the `failed` ones, one by one)                                                    |
| `05-defer-and-steps.ts`            | `GroupedDefer`: `Retry-After` without spending an attempt, and a sequence that keeps its step         | three bubbles with a 0.5 s pause and a 429 in the middle, without resending anything                                                                        |
| `06-split-campaign-and-replies.ts` | Campaign and conversation in separate queues, each with its own slice of the phone number's limit     | single queue: the reply waits ~26 s behind 1,000 templates; two queues (30/s + 40/s): reply p50 164 ms, campaign at 30/s, phone number peak 75/s (limit 80) |
| `07-dynamic-number-limits.ts`      | Each phone number's limit changes while the queue runs: `splitBudget` divides, `setGroupRate` applies | phone-a goes up from 80 to 200/s at second 5 and goes from 70 to 175/s the next second; phone-b drops from 200 to 20/s at second 10 and goes to ~16/s       |

Example 6 is the design of getbots' `campaign` and `response` queues. In a
single queue, rotation is between GROUPS (phone numbers); within the phone number, campaign and
conversation compete for the same bucket, and the 1,000 sends were ready before the
first reply. Separated, each queue has its own bucket PER PHONE NUMBER, and the
phone number's limit is divided between the two:

```
campaign per minute / 60 + replies per second            ≤ budget (e.g. 70)
… + campaign burst + reply burst                         ≤ Meta limit (e.g. 80)
```

The steady state fits in the budget; the worst second, with the bursts of both buckets,
fits in the limit. The example checks both before starting.

## Per-group limits at runtime

The queue's rate (`ratePerSecond`, `burst`) is the default. A group can have
its own, stored in Valkey and read by every `claim`, without restarting a worker:

```ts
await queue.setGroupRate("phone-a", { ratePerSecond: 100, burst: 2 });
await queue.groupRate("phone-a"); // { ratePerSecond: 100, burst: 2 }
await queue.clearGroupRate("phone-a"); // back to the queue's default
```

When several queues draw from the same outside limit (campaign and conversation on the
same phone number), `splitBudget` divides the limit by weights and returns the rate and
burst of each slice already within both rules; `checkBudget` checks a
hand-picked split and throws `BudgetExceededError` if it does not add up:

```ts
const slices = splitBudget(
  [
    { name: "response", weight: 4 },
    { name: "campaign", weight: 3 },
  ],
  { limitPerSecond: 200, headroomPerSecond: 25 },
); // response 100/s (burst 2), campaign 75/s (burst 2)
for (const s of slices) await queues[s.name].setGroupRate(phone, s);
```

Example 7 is that loop: a phone number's limit comes from outside, is divided and
applied, and the phone number's throughput changes the next second.

## Pausing a group or the queue

The operator's brake and the base for a circuit breaker: when the service
behind a group is down, pause the group instead of letting each item spend
its attempts.

```ts
await queue.pause("phone-a", Date.now() + 60_000); // back on its own in a minute
await queue.pause("phone-b"); // until resume
await queue.resume("phone-b"); // true if it was paused

await queue.pauseAll(); // the whole queue, until resumeAll (or pauseAll(untilMs))
await queue.resumeAll();
```

- `claim` skips a paused group without spending its bucket's tokens; the
  other groups keep flowing. Items in flight finish normally and their
  leases are untouched; `add` still queues, and `get`/`list` show the items
  as `awaiting`.
- `untilMs` is epoch ms on Valkey's clock. The group comes back on its own
  then, and an idle worker wakes for it: no operator, no poll interval.
  `resume`, `resumeAll` and a pause whose `untilMs` already passed wake an
  idle worker at once.
- On resume, the group re-enters the rotation at its oldest due item, so
  the group that waited through the pause is served first.
- Pausing again replaces the end. `pauseAll` and a group's own pause are
  independent: `resumeAll` leaves paused groups paused.
- `oldestAwaitingMs` keeps counting a paused group's items: it is the
  queue's lag, and a pause is lag. `groupsWaiting` names those groups with
  `state: "paused"`.

The cost: `claim` reads one key per call for `pauseAll`, and scheduling a
group (an `add`, a retry, the next item of an ordered subgroup) reads its
pause, one O(1) lookup. `claim` never scans the paused groups.

## Schedules (repeated items)

A schedule adds an item on every window of a rule: a cron rule, or a fixed
interval in ms.

```ts
await queue.schedule("daily-report", {
  every: { cron: "0 9 * * *", tz: "America/Sao_Paulo" }, // or { ms: 300_000 }
  item: { group: "reports", payload: "{}" }, // sub defaults to "schedule:daily-report"
});
await queue.listSchedules(); // [{ key, every, nextRunAt, lastRunAt }]
await queue.unschedule("daily-report"); // true if it existed
```

- **No extra process.** Each schedule keeps one item queued for its next
  window, and the worker loop already wakes on time. The worker that claims
  the run computes the window after it and, before the handler runs, fires
  this window and queues the next one in one script, checked against the
  schedule's pending window. Two workers can't fire the same window, not
  even after the earlier run finished.
- **The run is an item like any other**: id `<key>:<run time>` (keep the
  handler idempotent by `item.id`), `item.schedule` is the key, and it
  follows its group's rotation, rate limit, pause, retries and dead
  letters. A run that fails or is dropped doesn't stop the schedule.
- **Missed windows fire once.** With every worker down, or the group paused,
  across several windows, the run that was pending fires once on recovery and
  the next window is the first one after that. An `ms` schedule keeps its phase.
- **Calling `schedule` again** with the same key and rule keeps the pending
  run, so a service can call it on every start; a new payload, group or sub
  replaces the pending run's item. Another rule replaces the pending run.
  `unschedule` removes the pending run; a run already started finishes.
- **Cron** needs the optional peer dependency
  [`cron-parser`](https://www.npmjs.com/package/cron-parser) (`pnpm add
  cron-parser@5`), loaded only when a schedule uses `cron`; `{ ms }` needs
  nothing. It is loaded with a dynamic `import()`: if you bundle your
  service (esbuild, webpack) without installing it, mark it external.
  `tz` is an IANA time zone, `UTC` by default. Across a daylight saving
  change, a time that doesn't exist that day fires an hour later, and
  a time that happens twice fires once. A 6-field rule has seconds.
- **Each schedule gets a subgroup of its own** by default,
  `schedule:<key>`. A pending run sits in its subgroup until its time: in an
  ordered queue it would hold back the items queued behind it. Pass
  `item.sub` only to put runs in a subgroup on purpose, e.g. to order them
  with other work.
- A consumer that claims with `queue.claim` instead of `startGroupedWorker`
  calls `queue.startScheduledRun(item)` before the handler and skips the item
  unless it returns `run`; without that, the schedule stops after this run.

The cost: one hash per schedule and its entry in one zset, two fields on each run; `claim` reads one
more field per item. Nothing scans the schedules except `listSchedules`.

## Sizing the burst

The burst is the size of the bucket: how many tokens it holds while idle. The worker
waits for the next token with ms precision, but between the token existing and the
`claim` arriving a few ms pass (timer, `UNBLOCK`, round trip). The bucket
must hold what comes in during that interval plus the fraction left over from the
last `claim`; what does not fit is lost. Rule:
**`burst ≥ ceil(ratePerSecond × 0.01) + 1`**. Measured at the floor: 30/s
(burst 2), 80/s (2), 300/s (4) and 1,000/s (11) hit the rate exactly. With burst 1,
300/s ran at 194/s. `splitBudget` already returns the burst this way, and
`checkBudget` points out the slice below the floor in `slowSlices`.

The batch in example 4 is the pattern for delivery receipts: the handler hands the
item to the batch and waits for ITS outcome. The common case is written in a single round trip;
what has its own rule goes back to the handler and takes the one-by-one path.
If the batch write fails, each item fails with it and goes back to the queue with
its own retry.

## Development

```bash
pnpm install
pnpm typecheck
pnpm test    # starts a Valkey via Testcontainers: needs Docker
pnpm lua     # builds and checks src/lua/ and regenerates src/generated/scripts.ts
pnpm build   # fails if the generated file is stale
```

The scripts are `.lua` files in `src/lua/`, one per command, with the
shared functions in `src/lua/lib/`. Each one's header declares its
arguments by name (`--- @arg id`), and the TS builds ARGV from that
same declaration: swapping the position of two arguments does not compile. The
check parses each script as Lua 5.1 and rejects any global that is not
part of the Valkey API, any argument that is undeclared or never read, and `ARGV` read by
position. `loadGroupedScripts(redis)` does `SCRIPT LOAD` of all of them at startup,
so a script the server rejects fails there and not on the first item.
Details and the key model in [`src/lua/README.md`](src/lua/README.md).

## Performance

`pnpm bench` ([`bench/`](bench/README.md)) starts worker
processes against an empty Valkey and measures, from outside, throughput, commands per item, Valkey
and client CPU, latency from the due time, order and per-group rate, following
[the methodology](bench/METHODOLOGY.md). Every figure in this section was measured before
unordered queues held delayed items in `later:` sets (#66) and has not been re-measured since.
The table below was measured with the previous harness: median of three alternating rounds,
Valkey 8 in Docker on an M5 Pro, 4 processes × 64 slots:

| Scenario                           | Before (`d8b0b36`)      | Now                                      |
| ---------------------------------- | ----------------------- | ---------------------------------------- |
| 100k unordered items, 1,000 groups | 62.8k/s · 13.4 ms CPU/k | 54.3k/s · 16.9 ms CPU/k                  |
| 100k ordered, 5,000 conversations  | 50.3k/s · 17.4 ms CPU/k | 49.2k/s · 19.6 ms CPU/k · 0 out of order |
| Deferred item, p99 / max delay     | 117–174 ms / ~200 ms    | 2–3 ms / 4–14 ms                         |
| 20 groups at 30/s, burst 2         | 12.9–15.4/s             | 30.2/s                                   |
| 256 idle slots, calls/s            | ~61                     | 0.8 (before the heartbeat)               |

The cost shows up in draining the unordered queue: −14% throughput and +26% CPU
per item. A profile (#28) shows the owner token, the counters and the
rotation's microsecond clock cost little; most of it is claiming one item per
script (`ackAndPoll`) where `d8b0b36` claimed a batch per free slot set, so the
claim's fixed cost is paid per item. #28 cut three commands per item, about
6% of that CPU. A deferred item costs ~4 scripts, versus 3.3 before: waking
at the right time is one more round trip than waking every 100 ms. The raw
results are in `bench/results/` (`before-*.json`, `after-*.json`).

The idle row predates the worker heartbeat: an idle worker now also calls `extend` once per
renewal interval (`leaseMs / 3`, at least 1 s) to stay listed in `workers()`, on top of its
idle wait and its `reap` timer, so the idle calls are higher than 0.8/s; they have not been
re-measured.

### Ceiling of one queue

All of a queue's keys share one hash tag and every operation is a Lua script, so one queue runs on
one Valkey core however many workers it has. `pnpm bench --sweep-workers` adds worker processes
(64 slots each) to `drain-unordered` until the median throughput grows less than 5% over the best
step so far.

**Laptop placeholder**, until the reference runner (#7) measures it: M5 Pro, Valkey 8 in Docker
with other containers running, no pinning, no calibration baseline, 5 rounds per step, median
(min–max). [Raw results](bench/results/2026-12-17-a8005cb/).

| Worker processes × 64 | items/s             | Gain | Valkey CPU, % of one core |
| --------------------- | ------------------- | ---- | ------------------------- |
| 1                     | 28.2k (27.5k–29.7k) | —    | 58%                       |
| 2                     | 41.1k (38.1k–43.0k) | +46% | 81%                       |
| **4**                 | 57.9k (52.7k–61.7k) | +41% | 92%                       |
| 6                     | 53.9k (51.3k–61.3k) | −7%  | 95%                       |

The ceiling here is about **58k items/s**, with Valkey's core at 92–95%: the server, not the
workers, is the limit. The spread is wide (other containers shared the laptop), and the
authoritative number comes from the reference runner:

```bash
BENCH_MACHINE=homelab-vm BENCH_GIT_SHA=$(git rev-parse HEAD) docker compose -f bench/compose.yml \
  run --rm bench --drivers fairmq --workloads drain-unordered \
  --sweep-workers 1,2,4,6,8,12,16,24 --rounds 5
```

Past the ceiling, split the queue into several names on separate Valkey instances, a group always
in the same one: [Sharding a queue across names](docs/production.md#sharding-a-queue-across-names).

### Per-minute history, on and off

`drain-unordered` (100k items, 1,000 groups, 4 processes × 64) with the `history` option off and
on, `pnpm bench --drivers fairmq --workloads drain-unordered --rounds 3`, six sessions
alternating off and on (`BENCH_FAIRMQ_HISTORY=1` turns it on in the bench's driver). Median
(min–max) of the 9 rounds each; laptop (M5 Pro, Valkey 8.1 in Docker, other containers running):

| `history` | items/s             | Valkey CPU / 1k items | Valkey commands / item |
| --------- | ------------------- | --------------------- | ---------------------- |
| off       | 47.4k (43.7k–53.8k) | 18.8 ms (17.1–21.3)   | 18                     |
| on        | 48.1k (42.5k–51.1k) | 18.8 ms (18.1–21.5)   | 19                     |

The one extra command per item (`HINCRBY` on the minute's hash; the `EXPIREAT` runs once per
counter per minute) is below this laptop's noise: neither throughput nor CPU moved beyond the
spread between rounds ([raw results](bench/results/2026-12-18-history-20/)). Kept for 7 days, the buckets take ~1.1 MB per queue (128 bytes a minute).

### Producing in bulk: `addMany`

`addMany` runs one script per chunk: `TIME` is read once and `wake` touched
once for the whole chunk. 100k items into an ordered queue (1,000 groups,
10,000 subgroups), from one connection, median of three rounds. Measured on
a laptop (M5 Pro, Valkey 8 in Docker, other containers running); it will be
redone on the reference runner:

| Producer               | adds/s  | Valkey CPU / 1k adds | Script, mean | Longest script (`SLOWLOG`) |
| ---------------------- | ------- | -------------------- | ------------ | -------------------------- |
| `add`, one at a time   | 11.2k/s | 15.0 ms              | 10 µs        | 3.2 ms                     |
| `add`, 64 in flight    | 87.4k/s | 8.8 ms               | 9 µs         | 0.6 ms                     |
| `addMany`, chunk 100   | 214k/s  | 3.3 ms               | 0.3 ms       | 1.1 ms                     |
| `addMany`, chunk 500   | 265k/s  | 3.0 ms               | 1.4 ms       | 2.5 ms                     |
| `addMany`, chunk 1,000 | 285k/s  | 2.9 ms               | 2.7 ms       | 4.6 ms                     |
| `addMany`, chunk 2,000 | 279k/s  | 3.0 ms               | 5.7 ms       | 8.3 ms                     |

The chunk is 500: past it the CPU per add stays flat and each script only
blocks Valkey longer. A list longer than that goes as several scripts, one
after the other.

## Status

**Beta** (`0.1.0-beta.2`). Extracted from getbots' grouped queue engine, <!-- x-release-please-version -->
where it runs behind flags. Before putting it in production, read
[Going to production](docs/production.md) and
[Where to host Valkey](docs/hosting.md). What changes between versions is
in the [CHANGELOG](CHANGELOG.md).

Still missing:

- per-group numbers in `stats()`.
