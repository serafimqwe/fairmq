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

// In exactly ONE process per queue (a dedicated one, or the leader).
instrumentQueue(queue, { meter, groupsWaiting: 10, log });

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
`meter` add up into one `fairqueue.worker.slots` series per state.

## Instruments

Every name is under `fairqueue.*`. A **stable** instrument keeps its name,
unit and attributes within a major version; renaming one is a breaking
change. An **experimental** one may still change in a minor version.

| Instrument                      | Type              | Unit      | Attributes                         | Stability    | Exported by     |
| ------------------------------- | ----------------- | --------- | ---------------------------------- | ------------ | --------------- |
| `fairqueue.queue.items`         | ObservableGauge   | `{item}`  | `queue`, `state`                   | stable       | the one process |
| `fairqueue.queue.groups`        | ObservableGauge   | `{group}` | `queue`                            | stable       | the one process |
| `fairqueue.queue.oldest_wait`   | ObservableGauge   | `s`       | `queue`                            | stable       | the one process |
| `fairqueue.queue.items.settled` | ObservableCounter | `{item}`  | `queue`, `outcome`                 | stable       | the one process |
| `fairqueue.group.turn_wait`     | ObservableGauge   | `s`       | `queue`, `group`, `state`          | experimental | the one process |
| `fairqueue.item.wait`           | Histogram         | `s`       | `queue`, `group_label`?            | stable       | every worker    |
| `fairqueue.item.duration`       | Histogram         | `s`       | `queue`, `outcome`, `group_label`? | stable       | every worker    |
| `fairqueue.worker.slots`        | ObservableGauge   | `{slot}`  | `queue`, `state`                   | experimental | every worker    |

`queue` is the queue's `name`. `group_label` is present only when
`groupLabel` returns a value.

### `fairqueue.queue.items`

Items in the queue, from `stats()`. `state`: `awaiting` (ready to claim),
`deferred` (ready later: a delay, a backoff, a `GroupedDefer`) or
`inflight` (claimed, under a lease).

### `fairqueue.queue.groups`

Groups with work in the queue, from `stats().groups`.

### `fairqueue.queue.oldest_wait`

How long the oldest ready item has waited, in seconds: the queue's lag,
from `stats().oldestAwaitingMs`. 0 when nothing is ready.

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
bucket's next token; the value is the time until that token. A group with
everything in flight, or with only deferred items, is not waiting for a
turn and is not reported.

**Cardinality.** Only the top `n` groups carry the `group` attribute
(`groupsWaiting`, default 10, `0` turns the instrument off). The top changes
over time, and a cumulative SDK (the Prometheus exporter, the OTLP default)
keeps exporting every series it has seen until the process restarts: a
group that leaves the top reports `0`, not its last wait, but its series
stays. Over a long-lived process the number of series is the number of
distinct groups that have ever been in the top `n`, times their states.
Lower `n` when that is too many; raise it when the groups behind fall
outside it.

### `fairqueue.item.wait`

Per item, how long it waited ready before a worker claimed it, from
`onStart.waitMs` (from `readyAt` to the claim, both on Valkey's clock, so a
worker with a skewed clock still reports it right). Recorded when the
handler starts.

### `fairqueue.item.duration`

Per handler run, how long the handler took, from `onSettled.runMs`.
`outcome`: `done`, `retried`, `deferred`, `dropped` or `lost` (the lease
passed to another worker, or Valkey failed the bookkeeping).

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

## Prometheus names

The Prometheus exporter and the Collector's Prometheus exporter turn dots
into underscores, append the unit (`s` → `_seconds`; annotations such as
`{item}` are dropped) and `_total` to counters:

| Instrument                      | Prometheus series                                    |
| ------------------------------- | ---------------------------------------------------- |
| `fairqueue.queue.items`         | `fairqueue_queue_items`                              |
| `fairqueue.queue.groups`        | `fairqueue_queue_groups`                             |
| `fairqueue.queue.oldest_wait`   | `fairqueue_queue_oldest_wait_seconds`                |
| `fairqueue.queue.items.settled` | `fairqueue_queue_items_settled_total`                |
| `fairqueue.group.turn_wait`     | `fairqueue_group_turn_wait_seconds`                  |
| `fairqueue.item.wait`           | `fairqueue_item_wait_seconds_{bucket,sum,count}`     |
| `fairqueue.item.duration`       | `fairqueue_item_duration_seconds_{bucket,sum,count}` |
| `fairqueue.worker.slots`        | `fairqueue_worker_slots`                             |

A backend that keeps OTel names as they are (UTF-8 names in Prometheus 3,
Datadog) uses the instrument name instead.

## Alerts

The alerts of [Going to production](production.md), §5 "Observing",, in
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

# Capacity: in flight near every worker slot for a long time (use for: 15m).
  sum by (queue) (fairqueue_queue_items{state="inflight"})
/ sum by (queue) (fairqueue_worker_slots)
> 0.9
```

Valkey's own memory (> 70% of `maxmemory`) comes from your Valkey exporter
or provider, not from fairqueue.

Queries that help when an alert fires:

```promql
# Which groups are behind, and whether for a worker or for their rate.
topk(10, max by (queue, group, state) (fairqueue_group_turn_wait_seconds) > 0)

# p99 wait for a worker, and p99 handler time by outcome.
histogram_quantile(0.99, sum by (queue, le) (rate(fairqueue_item_wait_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (queue, outcome, le) (rate(fairqueue_item_duration_seconds_bucket[5m])))
```
