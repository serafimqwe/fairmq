# GroupMQ driver

[GroupMQ](https://github.com/Openpanel-dev/groupmq) `1.1.0`, pinned exactly in
`bench/package.json`. It is a per-group FIFO queue on Redis: at most one job in flight per
`groupId`, different groups in parallel. The settings are in [`config.ts`](config.ts), the
mapping in [`driver.ts`](driver.ts). GroupMQ's maintainers are invited to review both.

## Maintenance (checked 2026-12-17)

- `1.1.0` (2025-11-26) is the `latest` dist-tag and the last stable release. The `next` branch
  shipped `2.0.0-next.1` to `2.0.0-next.7` between April and May 2026; nothing was pushed to the
  repository after 2026-05-11.
- 15 open issues, several reporting bugs in `1.1.0` with no maintainer reply yet, among them
  [#20](https://github.com/Openpanel-dev/groupmq/issues/20) (a delayed job runs early when chained
  after a job of the same group), [#16](https://github.com/Openpanel-dev/groupmq/issues/16) (no
  recovery from `NOSCRIPT` after `SCRIPT FLUSH`) and
  [#14](https://github.com/Openpanel-dev/groupmq/issues/14) /
  [#22](https://github.com/Openpanel-dev/groupmq/issues/22) (stalled recovery can block a group).
- Supports Node `>=18` and `ioredis >=5`. Valkey isn't mentioned; its tests run against Redis 7.
  It runs on the bench's Valkey 8 without changes.

Verdict: not abandoned, but quiet for seven months, with bug reports unanswered. #16 can't fire
here: the harness flushes scripts only before a run, and every run opens new clients, whose script
cache is per client. #20 can, in `delayed`, where a group holds several delayed jobs: a job started
early would show as 0 ms latency (the harness clamps negative latencies), not as an error.

## Mapping

GroupMQ has one level of grouping, and its group is the FIFO unit. fairqueue has two: the
`group` (fairness and quota, e.g. a tenant) and the `sub` (order, e.g. a conversation).

| fairqueue queue  | GroupMQ `groupId` | Why                                                                                                                                                                                                                         |
| ---------------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ordered: true`  | `<group>\|<sub>`  | The sub is what must run in order, one at a time: exactly what GroupMQ's group guarantees. The group is kept in the id so the handler gets it back; subs are unique across groups, so the id is as fine-grained as `sub`.   |
| `ordered: false` | `<group>`         | GroupMQ can't run two jobs of a group at once, so any mapping imposes some order. One group per tenant is how its docs model a domain ("user ID, resource ID"), and its `groupId` docs warn against too many unique groups. |

The unordered mapping is a choice the docs leave open, and it costs GroupMQ something fairqueue
doesn't pay: a tenant's items run one at a time. With the current workloads (1,000 groups for
256 slots in `drain-unordered`, 300 for 64 in `delayed`) there are always more groups than slots.
The alternative, one `groupId` per item, removes the constraint but creates 100k groups; in a
laptop smoke run (`--scale 0.1`) it drained `drain-unordered` 2.5× slower (13.9k/s against
34.5k/s), so the per-tenant mapping is the one that favors GroupMQ.

| Workload          | Result          | Notes                                                                      |
| ----------------- | --------------- | -------------------------------------------------------------------------- |
| `drain-unordered` | runs            | `groupId` = group                                                          |
| `drain-ordered`   | runs            | `groupId` = group + sub; order violations are counted like every library's |
| `delayed`         | runs            | `add({ delay })`; see "Delayed jobs" below                                 |
| `idle`            | runs            |                                                                            |
| `group-rate`      | `not supported` | needs `groups` and `groupRate`                                             |

## Features

| Feature     | Supported | Source                                                                                                                                                                                               |
| ----------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ordered`   | yes       | [Key features: per-group FIFO](https://openpanel-dev.github.io/groupmq/docs/key-features)                                                                                                            |
| `delay`     | yes       | [Adding jobs: `delay`, `runAt`](https://openpanel-dev.github.io/groupmq/docs/adding-jobs)                                                                                                            |
| `groups`    | no        | No fairness between tenants: a worker takes the group whose head job is oldest ([README, job reservation flow](https://github.com/Openpanel-dev/groupmq/blob/v1.1.0/README.md#job-reservation-flow)) |
| `groupRate` | no        | No rate limit; its docs send rate limiting to BullMQ ([GroupMQ vs. BullMQ](https://openpanel-dev.github.io/groupmq/docs/groupmq-vs-bullmq))                                                          |
| `batchAdd`  | no        | No batch add call; transactional multi-job enqueue is an open request ([#6](https://github.com/Openpanel-dev/groupmq/issues/6))                                                                      |

The closest thing is `QueueOptions.autoBatch`
([`src/queue.ts`](https://github.com/Openpanel-dev/groupmq/blob/v1.1.0/src/queue.ts#L188)) buffers
`add()` calls in memory and flushes them in one script call, but it is a queue-wide mode, not a
call that adds N items: while a flush is in flight the buffer keeps growing, so the batch size
isn't the caller's. It is documented only in the type, not on the website. Left out until the
`produce` workload (#12) decides whether it counts.

## Configuration

Everything not listed is GroupMQ's default.

| Setting                                     | Value                                                  | Source and reason                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ------------------------------------------- | ------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Queue.namespace`                           | the run's queue name                                   | required                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `Queue.jobTimeoutMs`                        | the workload's `leaseMs` (30 s)                        | the same lease as fairqueue; also GroupMQ's default ([configuration options](https://openpanel-dev.github.io/groupmq/docs/configuration-options))                                                                                                                                                                                                                                                                                                                                                                                              |
| `Queue.keepCompleted` / `keepFailed`        | 0                                                      | the default; fairqueue deletes an item when it is done (methodology, rule 4)                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `Queue.maxAttempts`, `Worker.maxAttempts`   | 3                                                      | the default, and fairqueue's; the handler never throws                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `Worker.concurrency`                        | the workload's                                         | [Scaling workers: single-process concurrency](https://openpanel-dev.github.io/groupmq/docs/scaling-workers); the harness forks the processes, as the same page recommends                                                                                                                                                                                                                                                                                                                                                                      |
| worker's ioredis client                     | `maxRetriesPerRequest: null`                           | from the shared [`../connection.ts`](../connection.ts), the setting every driver's worker shares (methodology, rule 2), and the one in every worker example in [scaling workers](https://openpanel-dev.github.io/groupmq/docs/scaling-workers); the worker duplicates it for its blocking connection                                                                                                                                                                                                                                           |
| producer's ioredis client                   | `enableOfflineQueue: false`, `maxRetriesPerRequest: 1` | from the shared [`../connection.ts`](../connection.ts), the setting every driver's producer shares (methodology, rule 2); GroupMQ's [quick start](https://github.com/Openpanel-dev/groupmq/blob/v1.1.0/README.md#quick-start) uses the defaults, which only differ when Valkey is down                                                                                                                                                                                                                                                         |
| `add({ jobId })`                            | the item's id                                          | idempotent add, as fairqueue's `id` ([key features: idempotence](https://openpanel-dev.github.io/groupmq/docs/key-features))                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `add({ orderMs })`                          | not set (`Date.now()`)                                 | one producer, adding each sub's items in order; `orderMs` is for producers out of sync                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `orderingDelayMs`                           | 0 (default)                                            | [Performance tips](https://openpanel-dev.github.io/groupmq/docs/performance-tips): only when strict ordering across producers is required                                                                                                                                                                                                                                                                                                                                                                                                      |
| `reserveScanLimit`                          | 100                                                    | the type's docs: "Many groups: Increase (50-100) for better job distribution" and "High job volume: Increase for better throughput" ([`src/queue.ts` L86–L89](https://github.com/Openpanel-dev/groupmq/blob/v1.1.0/src/queue.ts#L86-L89)). Every measured workload has hundreds to thousands of groups and a high job volume, so both lines apply: the upper end. A fixed value, not one per workload, because the docs give a category, not a formula of the group count. GroupMQ 1.1.0 reads it only in `reserve()`, not in `reserveBatch()` |
| `schedulerIntervalMs`, `schedulerLockTtlMs` | 1 s, 1.5 s (defaults)                                  | [configuration options](https://openpanel-dev.github.io/groupmq/docs/configuration-options) recommends keeping the lock TTL at its default in production                                                                                                                                                                                                                                                                                                                                                                                       |
| `worker.close(timeout)`                     | 25 s                                                   | fairqueue's `drainTimeoutMs`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| payload                                     | `encodePayload(item)` as `data`                        | the same string as every library; GroupMQ stores it `JSON.stringify`'d, so it carries a few escape characters more                                                                                                                                                                                                                                                                                                                                                                                                                             |

## Delayed jobs

A delayed job waits in a sorted set until the scheduler promotes it. The scheduler takes a lock
for `schedulerLockTtlMs` (1.5 s) and never releases it early, and each run promotes at most 32
jobs (`promoteDelayedJobsBounded(32)` in `runSchedulerOnce`), so with the defaults GroupMQ
promotes about 21 delayed jobs per second for the whole queue. Meanwhile the workers keep
scanning groups whose head job is still delayed. On a laptop, `delayed` at full scale (3,000
jobs due within 4 s) took 157 s, with p50 13 s, p99 75 s and about 3,000 Valkey commands per
job; it still ends inside the harness's 180 s drain timeout. Lowering the lock TTL and the
interval is documented only for sub-second repeats, "not recommended in production", so the
driver keeps the defaults. A question for the maintainers.
