# Metrics reference

`@jacksonserafim/fairqueue/otel` turns `queue.stats()`, `queue.groupsWaiting(n)`
and the worker hooks into OpenTelemetry instruments. Through the OTel
Collector they reach Prometheus, Grafana, Datadog or any other backend,
without an exporter of your own. fairqueue ships no dashboards: build yours
on the instruments below.

## Setup

`@opentelemetry/api` (1.7 or later) is an optional peer dependency: install
it, and an SDK that exports somewhere, only if you use this entry point. The
core entry (`@jacksonserafim/fairqueue`) never imports it.

```bash
pnpm add @opentelemetry/api @opentelemetry/sdk-metrics
```

```ts
import { metrics } from "@opentelemetry/api";
import { combineHooks, startGroupedWorker } from "@jacksonserafim/fairqueue";
import { instrumentQueue, workerMetrics } from "@jacksonserafim/fairqueue/otel";

const meter = metrics.getMeter("my-service");

// A bounded label for a group: a tier, a region, an allowlisted tenant.
const groupLabel = (group: string) => (vipTenants.has(group) ? group : undefined);

// In exactly ONE process per queue (a dedicated one, or the leader).
instrumentQueue(queue, { meter, groupsWaiting: 10, groupLabel, log });

// In every worker.
startGroupedWorker({
  ...options,
  ...combineHooks(
    workerMetrics(queue, { meter, concurrency: options.concurrency, groupLabel }),
    myHooks,
  ),
});
```

**One `instrumentQueue` per queue.** `stats()` and `groupsWaiting()` read
Valkey, so every process would export the same numbers, and a `sum` across
processes would count the queue once per process. Workers export only what
is theirs: the timings of the items they ran and their slots.

`instrumentQueue` registers one batch callback: each collection reads
`stats()` once and `groupsWaiting(n)` once, for all instruments together.
A read that fails is logged (`log.warn`, or OTel's `diag` without `log`)
and its instruments skip that collection; nothing is thrown into the SDK.
It returns `{ stop() }`, which unregisters the callback.

`workerMetrics` returns `onStart`/`onSettled` hooks; combine them with
yours through `combineHooks`. Several workers of the same queue on the same
`meter` add up into one `fairqueue.worker.slots` series per state. It also
returns `dispose()`: call it after `worker.stop()`, so a stopped worker's
slots leave the gauge (a process that starts and stops workers would
otherwise keep reporting their free slots).

```ts
const metrics = workerMetrics(queue, { meter, concurrency: options.concurrency });
const worker = startGroupedWorker({ ...options, ...combineHooks(metrics, myHooks) });
// On shutdown:
await worker.stop();
metrics.dispose();
```

## Instruments

Every name is under `fairqueue.*`. A **stable** instrument keeps its name,
unit and attributes within a major version; renaming one is a breaking
change. An **experimental** one may still change in a minor version.

| Instrument                      | Type              | Unit         | Attributes                                | Stability    | Exported by     |
| ------------------------------- | ----------------- | ------------ | ----------------------------------------- | ------------ | --------------- |
| `fairqueue.queue.items`         | ObservableGauge   | `{item}`     | `queue`, `state`                          | stable       | the one process |
| `fairqueue.queue.groups`        | ObservableGauge   | `{group}`    | `queue`                                   | stable       | the one process |
| `fairqueue.queue.oldest_wait`   | ObservableGauge   | `s`          | `queue`                                   | stable       | the one process |
| `fairqueue.queue.groups.paused` | ObservableGauge   | `{group}`    | `queue`                                   | experimental | the one process |
| `fairqueue.queue.paused`        | ObservableGauge   | (none)       | `queue`                                   | experimental | the one process |
| `fairqueue.queue.dead_letters`  | ObservableGauge   | `{item}`     | `queue`                                   | experimental | the one process |
| `fairqueue.queue.workers`       | ObservableGauge   | `{worker}`   | `queue`                                   | experimental | the one process |
| `fairqueue.queue.schedules`     | ObservableGauge   | `{schedule}` | `queue`                                   | experimental | the one process |
| `fairqueue.queue.items.settled` | ObservableCounter | `{item}`     | `queue`, `outcome`                        | stable       | the one process |
| `fairqueue.group.turn_wait`     | ObservableGauge   | `s`          | `queue`, `state`, `rank` or `group_label` | experimental | the one process |
| `fairqueue.item.wait`           | Histogram         | `s`          | `queue`, `group_label`?                   | stable       | every worker    |
| `fairqueue.item.duration`       | Histogram         | `s`          | `queue`, `outcome`, `group_label`?        | stable       | every worker    |
| `fairqueue.worker.slots`        | ObservableGauge   | `{slot}`     | `queue`, `state`                          | experimental | every worker    |

`queue` is the queue's `name`. `group_label` is present only when
`groupLabel` returns a value. The pause, dead letter and worker gauges are
experimental because `pause`, the dead letter set and worker liveness are new.

### `fairqueue.queue.items`

Items in the queue, from `stats()`. `state`: `awaiting` (ready to claim),
`deferred` (ready later: a delay, a backoff, a `GroupedDefer`) or
`inflight` (claimed, under a lease).

### `fairqueue.queue.groups`

Groups with work in the queue, from `stats().groups`.

### `fairqueue.queue.oldest_wait`

How long the oldest ready item has waited, in seconds: the queue's lag,
from `stats().oldestAwaitingMs`. 0 when nothing is ready.

### `fairqueue.queue.groups.paused`

Groups paused now by `pause`, with or without work, from `stats().paused`.

### `fairqueue.queue.paused`

`1` while `pauseAll` is in effect, `0` otherwise, from `stats().pausedAll`.
A paused group's items keep aging, so put both pause gauges next to the
lag alert: they say why it fired.

### `fairqueue.queue.dead_letters`

Dropped items kept in the dead letter set now, from `stats().deadLetters`.
A gauge, not a counter: `retryDropped`, `purgeDropped` and the caps remove
items. The drop rate is `items.settled{outcome="dropped"}`.

### `fairqueue.queue.workers`

Live workers, from `stats().workers`: those with a heartbeat in their last
three renewal intervals (`max(3 s, ~leaseMs)`). A worker that stops leaves
at once; one that is killed leaves about one lease later. Workers on a
version without heartbeats are not counted. `queue.workers()` lists them
with host, pid, concurrency and load.

### `fairqueue.queue.schedules`

Schedules set with `queue.schedule`, from `stats().schedules` (O(1)). Each
has one run in the queue, counted in `fairqueue.queue.items` like any item.
`queue.listSchedules()` lists them with their next and last run.

### `fairqueue.queue.items.settled`

Items settled since the queue's keys were created, from `stats().counters`:
a monotonic counter, so the rate is the derivative. `outcome`: `done`,
`dropped`, `retried` (went back with an attempt counted), `deferred` (a
`GroupedDefer` without `countAttempt`), `reaped` (expired lease returned by
the reaper) or `stale` (an `ack`/`fail` from a worker that had lost the
lease). The counters live in Valkey, so they survive a process restart and
reset only when the queue's keys are deleted.

### `fairqueue.group.turn_wait`

The `n` groups waiting longest for their turn, from `groupsWaiting(n)`.
`state: "ready"`: the group has an item due and waits for a worker; the
value is how long. `state: "rate-limited"`: the group waits for its
bucket's next token; the value is the time until that token. `state:
"paused"`: the group is held by `pause(group, untilMs)`; the value is the
time until it resumes. A group paused with no end (`waitingMs: -1`) has no
time to report and is left out: `fairqueue.queue.groups.paused` counts it.
A group with everything in flight, or with only deferred items, is not
waiting for a turn and is not reported.

**By rank, by default.** Each series is a position, not a group: `rank`
counts within each `state`, from the longest value down. Rank 1 of
`ready` is the group that has waited longest for a worker, rank 1 of
`rate-limited` the one furthest from its next token, rank 1 of `paused`
the one furthest from resuming; in every state, rank 1 is the worst. The
group behind a rank changes from one collection to the next; the series
stays. A state has at most `n` ranks, so the instrument has at most `3n`
series (3 states × `n` ranks) however many groups the queue has.
`groupsWaiting` (default 10, `0` turns the instrument off) sets `n`.

The ranks cover only the `n` groups `groupsWaiting(n)` returns: ready
groups first, then rate-limited ones nearest their token, then paused
ones. So with `n` or more groups ready, no other state is reported, and
rate-limited rank 1 is the furthest from its token among those that made
the list, not among every rate-limited group.

**Names, opt in.** `groupLabel(group)` reports a group under
`group_label` instead of its rank; returning `undefined` keeps the rank.
When several groups of the top `n` share a label, the series reports the
longest wait among them. `groupLabel: (group) => group` exports the real
names. A bounded function fits `workerMetrics` too, so both name groups
the same way; don't pass the identity there, where every group would be a
series in every histogram bucket.

The trade-off: rank alone says how bad the top `n` waits are (an alert on
`rank="1"` is the worst group's wait in that state), but not who. Names say who, at the
cost of one series per group that ever enters the top `n`. A cumulative
SDK (the Prometheus exporter, the OTLP default) keeps exporting every
series it has seen until the process restarts; a rank or a label that
leaves the top reports `0`, not its last wait, but the series stays. Over a
long-lived process, named series add up to every distinct group that has
been in the top `n`, times its states. Name only a bounded set (an
allowlist, a tier), or use `queue.groupsWaiting(n)` by hand when an alert
fires to see who is behind.

### `fairqueue.item.wait`

Per item, how long it waited ready before a worker claimed it, from
`onStart.waitMs` (from `readyAt` to the claim, both on Valkey's clock, so a
worker with a skewed clock still reports it right). Recorded when the
handler starts.

### `fairqueue.item.duration`

Per handler run, how long the handler took, from `onSettled.runMs`.
`outcome`: `done`, `retried`, `deferred`, `dropped` or `lost` (the lease
passed to another worker, or Valkey failed the bookkeeping). A `skipped`
run (its schedule was removed or replaced) ran no handler and is not
recorded here; its wait is in `fairqueue.item.wait` and its slot in
`fairqueue.worker.slots`. A retried run whose window already fired runs the
handler normally and is recorded.

Both histograms advise bucket bounds from 5 ms to 10 min (`0.005, 0.01,
0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600`); a View
in your SDK overrides them.

**`group_label`.** `groupLabel(group)` maps a group to a bounded label: a
tier, a region, an allowlisted tenant. Returning `undefined` leaves the label
out. Never return the group itself when the set of groups is open: every
distinct value is a new series in every bucket.

### `fairqueue.worker.slots`

This process's worker slots for a queue. `state: "busy"`: running a
handler. `state: "free"`: `concurrency` minus busy, reported only when
`workerMetrics` receives `concurrency`. Summed over processes, busy + free
is the queue's total capacity.

## Per-minute history in Valkey

The queue's `history` option keeps the counters per minute in Valkey, read
by `queue.history({ from, to })` from any process (a reader needs no
option), for teams that chart the queue without a
metrics stack. The adapter does not export it, on purpose:

- `fairqueue.queue.items.settled` already carries the same counts; the
  backend's rate over it gives the same per-minute series, at any
  resolution and kept as long as the backend keeps it.
- A bucket is complete only when its minute ends, so exporting it would
  report the current minute late or twice.
- It costs a write per settle in Valkey that an OTel user gains nothing from.

With the adapter, leave `history` off.

## Prometheus names

The Prometheus exporter and the Collector's Prometheus exporter turn dots
into underscores, append the unit (`s` → `_seconds`; annotations such as
`{item}` are dropped) and `_total` to counters:

| Instrument                      | Prometheus series                                    |
| ------------------------------- | ---------------------------------------------------- |
| `fairqueue.queue.items`         | `fairqueue_queue_items`                              |
| `fairqueue.queue.groups`        | `fairqueue_queue_groups`                             |
| `fairqueue.queue.oldest_wait`   | `fairqueue_queue_oldest_wait_seconds`                |
| `fairqueue.queue.groups.paused` | `fairqueue_queue_groups_paused`                      |
| `fairqueue.queue.paused`        | `fairqueue_queue_paused`                             |
| `fairqueue.queue.dead_letters`  | `fairqueue_queue_dead_letters`                       |
| `fairqueue.queue.workers`       | `fairqueue_queue_workers`                            |
| `fairqueue.queue.schedules`     | `fairqueue_queue_schedules`                          |
| `fairqueue.queue.items.settled` | `fairqueue_queue_items_settled_total`                |
| `fairqueue.group.turn_wait`     | `fairqueue_group_turn_wait_seconds`                  |
| `fairqueue.item.wait`           | `fairqueue_item_wait_seconds_{bucket,sum,count}`     |
| `fairqueue.item.duration`       | `fairqueue_item_duration_seconds_{bucket,sum,count}` |
| `fairqueue.worker.slots`        | `fairqueue_worker_slots`                             |

A backend that keeps OTel names as they are (UTF-8 names in Prometheus 3,
Datadog) uses the instrument name instead.

## Alerts

The alerts of [Going to production](production.md), §5 "Observing", in
PromQL. The thresholds are examples: set them from your SLA.

```promql
# Lag: the oldest ready item has waited longer than the SLA (60 s).
max by (queue) (fairqueue_queue_oldest_wait_seconds) > 60

# Drops, sustained (use for: 15m on the rule).
sum by (queue) (rate(fairqueue_queue_items_settled_total{outcome="dropped"}[10m])) > 0

# Reaped leases, sustained: processes dying with items in flight.
sum by (queue) (rate(fairqueue_queue_items_settled_total{outcome="reaped"}[10m])) > 0

# Stale acks: short lease or a blocked event loop.
sum by (queue) (increase(fairqueue_queue_items_settled_total{outcome="stale"}[10m])) > 0

# Dead letters near the cap (deadLetter.maxCount, 10 000 here): the oldest are being trimmed.
max by (queue) (fairqueue_queue_dead_letters) > 9000

# No live worker (use for: 2m, longer than a deploy's gap).
max by (queue) (fairqueue_queue_workers) == 0

# Capacity: in flight near every worker slot for a long time (use for: 15m). Needs `concurrency`
# on every workerMetrics: without it the slots gauge has no free series and the ratio stays near 1.
  sum by (queue) (fairqueue_queue_items{state="inflight"})
/ sum by (queue) (fairqueue_worker_slots)
> 0.9
```

Valkey's own memory (> 70% of `maxmemory`) comes from your Valkey exporter
or provider, not from fairqueue.

`queue.groupStats(group)` (one group's backlog and oldest wait) has no
instrument: it answers about a group you already know, so call it when an
alert fires, once `turn_wait` or `groupsWaiting(n)` points at the group.

Queries that help when an alert fires:

```promql
# How far behind the top groups are, and whether for a worker, their rate or a pause.
max by (queue, state, rank) (fairqueue_group_turn_wait_seconds) > 0

# Whether a pause explains the lag.
max by (queue) (fairqueue_queue_paused) > 0 or max by (queue) (fairqueue_queue_groups_paused) > 0

# p99 wait for a worker, and p99 handler time by outcome.
histogram_quantile(0.99, sum by (queue, le) (rate(fairqueue_item_wait_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (queue, outcome, le) (rate(fairqueue_item_duration_seconds_bucket[5m])))
```

## Traces

The same entry point follows one item from the request that produced it to
each handler run. The producer stores the active span's W3C `traceparent`
in the item; the worker opens a span per run, linked to it.

```ts
import { trace } from "@opentelemetry/api";
import { combineHooks, startGroupedWorker } from "@jacksonserafim/fairqueue";
import { traceHooks, withTrace, workerMetrics } from "@jacksonserafim/fairqueue/otel";

// Producer, inside the request's span: `withTrace` copies its traceparent into `trace`.
await queue.add(withTrace({ id: message.id, group: phoneId, sub: conversationId, payload }));
await queue.addMany(items.map((item) => withTrace(item)));

// Worker.
const tracing = traceHooks(queue, { tracer: trace.getTracer("my-service"), groupLabel });
startGroupedWorker({
  ...options,
  handler: tracing.wrap(handler),
  ...combineHooks(tracing, workerMetrics(queue, { meter, concurrency: options.concurrency })),
});
```

**Producer.** `withTrace(input, ctx?)` returns the input with `trace` set
from the active span (or `ctx`'s). Without a valid span, with no SDK
registered for example, it returns the input unchanged and the item stores
nothing extra. It formats the `traceparent` from the span itself, not
through the registered propagator, so it works whatever propagators the
service uses; `tracestate` and baggage are not carried. You can also set
`trace` yourself: `add` and `addMany` accept a version-00 `traceparent`
(`00-<32 hex>-<16 hex>-<2 hex>`) and throw a `TypeError` on anything else,
before writing.

**A span for the send.** `withTrace` links each run to whatever span was
active, usually the request. `traceProducer(queue, { tracer })` returns
`add` and `addMany` that also trace the write itself, as OpenTelemetry's
messaging conventions describe: a `PRODUCER` span `send <queue>`, a child
of the active span, which each item stores instead. A run then links to
the send (or is its child with `producer: "parent"`), and the trace shows
how long the `add` took and whether it failed.

```ts
import { traceProducer } from "@jacksonserafim/fairqueue/otel";

const producer = traceProducer(queue, { tracer: trace.getTracer("my-service") });
await producer.add({ id: message.id, group: phoneId, sub: conversationId, payload });
await producer.addMany(items);
```

The send span replaces any `trace` the input already carries.
`addMany` opens one `send` span per call, whatever the number of chunks
(none for an empty list, which returns `[]`),
and every item of the batch stores that span: the conventions allow the
send span as the items' creation context when there is no `create` span
per item, which on a batch of thousands would cost more than the write.
The span carries the attributes below. A failed write (Valkey down, an
invalid input) records the exception, sets the status to `ERROR` and
rethrows. An item that already existed is not an error: it keeps the
`trace` of its first `add`, and the span says so in `fairqueue.duplicate`.

| Attribute                       | Value                                                                  |
| ------------------------------- | ---------------------------------------------------------------------- |
| `messaging.system`              | `fairqueue`                                                            |
| `messaging.operation.type`      | `send`                                                                 |
| `messaging.operation.name`      | `send`                                                                 |
| `messaging.destination.name`    | the queue's `name`                                                     |
| `fairqueue.queue`               | the queue's `name`                                                     |
| `messaging.message.id`          | `add` only: the item's `id`, only with `recordMessageId: true`         |
| `fairqueue.group`               | `groupLabel(group)`; on `addMany`, only when every item has that label |
| `fairqueue.duplicate`           | `add` only: `true` when the item already existed                       |
| `messaging.batch.message_count` | `addMany` only: the number of items                                    |
| `fairqueue.duplicate_count`     | `addMany` only: how many items already existed                         |

**Worker.** `traceHooks(queue, { tracer })` starts a `CONSUMER` span named
`process <queue>` on `onStart` and ends it on `onSettled`, so it covers the
handler and the item's bookkeeping. `wrap(handler)` runs the handler inside
that span, so the spans the handler starts (HTTP calls, database queries)
nest under it; this needs a context manager, which the Node SDK registers.
The hooks alone still trace each run, but without the nesting.

| Attribute                    | Value                                                                     |
| ---------------------------- | ------------------------------------------------------------------------- |
| `messaging.system`           | `fairqueue`                                                               |
| `messaging.operation.type`   | `process`                                                                 |
| `messaging.operation.name`   | `process`                                                                 |
| `messaging.destination.name` | the queue's `name`                                                        |
| `messaging.message.id`       | the item's `id`, only with `recordMessageId: true`                        |
| `fairqueue.queue`            | the queue's `name`                                                        |
| `fairqueue.attempt`          | this run's attempt, from 1 (`item.attempts + 1`)                          |
| `fairqueue.group`            | `groupLabel(group)`, only when it returns a value                         |
| `fairqueue.outcome`          | `done`, `retried`, `deferred`, `dropped`, `lost` or `skipped`, at the end |

`retried`, `dropped` and `lost` set the span's status to `ERROR` and record
the handler's exception. A `deferred` run is not an error.

**Linked, not nested, by default.** Each run starts its own trace with a
link to the producer's span: an item can run long after the request ended,
and every attempt would otherwise stretch the request's trace. With
`producer: "parent"`, the run is a child of the producer's span instead, in
the same trace.

**Across attempts.** The `traceparent` is stored once, at `add`, so every
attempt, `GroupedDefer` included, links to the same producer span, and each
attempt is its own span. A dropped item keeps it in the dead letter set, and
`retryDropped` puts it back with it. `item.trace` gives the raw value to a
handler that wants it.

**Scheduled runs** have no producer, so they carry no `trace` and their
span has no link. A run whose schedule was removed or replaced runs no
handler and ends with `fairqueue.outcome: "skipped"` and no error status; a
retried run whose window already fired runs the handler normally.

**Finding the trace of a stuck or dropped item.** `queue.get(id)`,
`queue.list(state)` and `queue.listDropped()` return `trace` too, when the
item has one: its trace id is the second field of the `traceparent`.

**Personal data.** Like `fairqueue.group`, the item's id is left out by
default: an id may carry a phone number or an email. `recordMessageId: true`
records it as `messaging.message.id`, so a run can be found by id.

**Cost.** An item added without `trace` stores nothing extra. One with it
stores a 55-byte field in its hash. Valkey does no other work for it.
