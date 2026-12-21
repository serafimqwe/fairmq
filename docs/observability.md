# Observability

What FairMQ tells you about a running queue: how much is pending, held and
failing, who is consuming, which group is behind, how long each item waited
and ran, and per-minute history without Prometheus. Every read is a single
script against Valkey's clock, cheap enough to export every few seconds;
the OpenTelemetry instruments built on them are in the
[metrics reference](metrics.md).

## Queue stats

`queue.stats()` returns `awaiting`, `deferred`, `inflight`,
`oldestAwaitingMs` and `groups`, read from counters kept up to date by every operation,
without scanning the queue, and `counters`: `done`, `dropped`, `retried`, `deferred`,
`reaped` and `stale`, which only grow (the Prometheus counter format; the
rate is the derivative), and `deadLetters`, how many dropped items the dead
letter set holds now. `paused` and `pausedAll` say what
[pause](rate-limits.md#pausing-a-group-or-the-queue) holds, `workers` how many
workers are alive ([below](#who-is-consuming)), and
`schedules` how many [schedules](schedules.md) are set.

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

## Who is consuming

`queue.workers()` lists the live workers, oldest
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

## Single items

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

To look at single items, without reading keys by hand: `queue.get(id)` gives the
item (payload, group, sub, attempts, `enqueuedAt`, `readyAt`, and `trace` when
`add` received one) and its state,
decided by the server's clock: `awaiting`, `deferred`, or `inflight` with the
lease end. `queue.list(state, { cursor, limit })` pages through one state in
score order (ready at, or lease end), read-only and at most 1000 items per call.
It is a live view, not a snapshot: an item that changes state between two pages
may be missed or seen twice.

## Which group is behind

`queue.groupsWaiting(n)` returns up to `n` groups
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

## One group's backlog

`queue.groupStats(group)` returns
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

## Slow items: worker hooks

the worker's `onStart` and `onSettled` hooks measure each item.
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

## OpenTelemetry

`fairmq/otel` exports all of the above
as `fairmq.*` instruments, with `@opentelemetry/api` as an optional peer
dependency. `instrumentQueue(queue, { meter })` runs in one process per queue
(the queue-wide numbers, pauses and dead letters, and the groups waiting
longest, by rank; their names are opt-in through `groupLabel`, at one series
per group that enters the top N);
`workerMetrics(queue, { meter, concurrency })` gives every worker hooks for
item wait, duration and slots, and `dispose()` to call after `worker.stop()`.
The [metrics reference](metrics.md) lists every instrument, its stability and the alerts in PromQL. No dashboards ship.
For traces, `withTrace(input)` stores the producer's `traceparent` in the item
(or `traceProducer(queue, { tracer })` traces each `add` as a producer span
and stores that one), and `traceHooks(queue, { tracer })` traces each handler
run as a consumer span linked to it ([Traces](metrics.md#traces)).

## Charts without Prometheus: per-minute history

`history: {}` on the queue (off by default)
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
[Benchmarks](benchmarks.md#per-minute-history-on-and-off)); each minute is one small hash
that expires on its own when it leaves the retention, so old minutes go
away even when the queue is idle. Every process that settles items (workers,
and any process that calls `ack`, `fail` or `reap`) must pass the same
`history` option: one without it doesn't count in the buckets. A process that
only reads, such as a dashboard, needs no option: `history()` reads whatever
buckets the writers left. With OpenTelemetry, skip it: your backend already keeps the history
([why](metrics.md#per-minute-history-in-valkey)).

## What is missing

Missing: apart from `groupsWaiting`, `groupStats` and the optional
`group_label`, the numbers are for the whole queue, and `list` does not filter by group.
