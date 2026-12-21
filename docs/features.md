# What the queue covers

The usual problems of a job queue, one by one: what FairMQ
solves, how, and what is left to the user.

## Concurrency and locks: two workers taking the same job

**Covered.** `claim` is a Lua script, and Valkey runs one script at a
time: two workers never get the same item, without a lock or `WATCH`. Whoever
takes it gets an **owner token** (`item.token`). `ack`, `fail` and `extend`
only work with the current token, so a worker that lost the lease (GC
pause, slow network) can no longer complete or return the item another
worker took: the call returns `false` and counts `stale`. In ordered mode,
each subgroup (the conversation) has at most one item in flight, across any number
of processes.

## Retry and backoff without taking down the external service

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
[Pausing a group or the queue](rate-limits.md#pausing-a-group-or-the-queue). The breaker
itself (when to open, when to probe) is yours: FairMQ gives the brake.

## Dead letter queue (DLQ)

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
"Sensitive data" in [Going to production](production.md).

## Stalled jobs: the worker died mid-job

**Covered.** Every item in flight has a lease (`leaseMs`). The worker renews the
leases of all its items in a single round trip, on a timer. If the process
dies, the lease expires and `reap` returns the item to the queue, counting one
attempt (`reaped` counter). `reap` runs in every worker, but only one per
interval counts across all of them, through a lock in Valkey. A worker that comes back
after that finds the token advanced and does not touch the item.

An item that brings down the PROCESS (out of memory, `process.exit`, the
"poison job") never reaches the handler's `catch`. `reap` returns it with one
more attempt and, when the lease expires on the last one, drops it (`dropped`).

## Scheduling and priority

| What                                       | Status                                                                                                                                                                                                   |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Delay (`delayMs` on `add`, `GroupedDefer`) | Covered, with ms precision: p99 delay of 2–3 ms measured (see [Benchmarks](benchmarks.md))                                                                                                               |
| Rate limit per tenant or key               | Covered: the group is the key (a phone number, a tenant), with its own bucket and a rate that can be changed while the queue runs ([Per-group limits](rate-limits.md#per-group-limits-at-runtime))       |
| Fairness between tenants                   | Covered: the rotation between groups. A tenant with 10k items does not hold back a tenant with one                                                                                                       |
| Deduplication                              | Covered: `add` is idempotent by `id` while the item is in the queue                                                                                                                                      |
| Priority                                   | **Not covered.** Within a queue, rotation applies, not priority. The way is one queue per class (replies in one, campaign in another, as in example 6), each with its own workers and slice of the limit |
| Cron (repeated jobs)                       | Covered: `queue.schedule(key, { every: { cron, tz } \| { ms }, item })` fires one run per window across hosts, with no extra process ([Schedules](schedules.md))                                         |

## Observability: pending, failing, slow

**Partial.** `queue.stats()` counts what is pending, held, recurring and
failing without scanning the queue; `groupsWaiting`, `groupStats`,
`workers()`, the worker hooks, `fairmq/otel` and the per-minute `history`
cover the rest. All of it is in [Observability](observability.md), with
what is still missing.
