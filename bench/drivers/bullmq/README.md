# BullMQ driver

[BullMQ](https://github.com/taskforcesh/bullmq) open source, pinned to **6.7.15** in
`bench/package.json` (the latest stable release when the driver was written). BullMQ Pro is not
measured: it needs a license (see [METHODOLOGY.md](../../METHODOLOGY.md)).

BullMQ maintainers: please review this mapping and the settings below, and open an issue if a
choice is not what you would recommend in production.

## Workloads → BullMQ features

| Feature (`drivers/types.ts`)           | BullMQ open source                                                                                                                                                                                                                                | How the driver uses it                                                                            |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| `groups`                               | **not supported**: groups are a [BullMQ Pro](https://docs.bullmq.io/bullmq-pro/groups) feature                                                                                                                                                    | the group travels in the job data only; workloads that need no groups run as one plain FIFO queue |
| `ordered` (one at a time per subgroup) | **not supported**: per-group concurrency is [Pro](https://docs.bullmq.io/bullmq-pro/groups/concurrency); open source only has [queue-wide FIFO](https://docs.bullmq.io/guide/jobs/fifo), which runs jobs in parallel                              | —                                                                                                 |
| `groupRate`                            | **not supported**: the open source [rate limiter](https://docs.bullmq.io/guide/rate-limiting) is global per queue ("group keys support is removed" since 3.0); per-group limits are [Pro](https://docs.bullmq.io/bullmq-pro/groups/rate-limiting) | —                                                                                                 |
| `delay`                                | [`delay`](https://docs.bullmq.io/guide/jobs/delayed) job option                                                                                                                                                                                   | `opts.delay = item.delayMs` when it is above 0                                                    |
| `batchAdd`                             | [`Queue.addBulk`](https://docs.bullmq.io/guide/queues/adding-bulks)                                                                                                                                                                               | one `addBulk` per `batch` items                                                                   |

So `drain-ordered` and `group-rate` report `not supported`, never a number from a workaround such
as one queue per group (fairness rule 5). `drain-unordered`, `delayed` and `idle` run.

Each job carries `{ g: group, s: sub, p: payload }`, where `p` is the shared
`encodePayload(item)` (sequence and due time), so latency is measured from the item's due time,
not from when it was added (coordinated omission).

## Settings

In [`config.ts`](config.ts) and [`driver.ts`](driver.ts). Anything not listed is BullMQ's default.

| Setting                                                 | Value                                                                                                                           | Why                                                                                                                                                                       | Source                                                                                                                                            |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `removeOnComplete`                                      | `true`                                                                                                                          | fairqueue deletes an item when it is done; keeping completed jobs would charge BullMQ memory and writes fairqueue doesn't do, and the guide says not to keep them forever | [auto-removal](https://docs.bullmq.io/guide/queues/auto-removal-of-jobs), [going to production](https://docs.bullmq.io/guide/going-to-production) |
| `removeOnFail`                                          | `true`                                                                                                                          | same: fairqueue drops an item after its last attempt                                                                                                                      | same                                                                                                                                              |
| `attempts`, `backoff`                                   | `3`, fixed 50 ms                                                                                                                | the same retry budget as the fairqueue driver; the handler never throws, so it never runs                                                                                 | [retrying failing jobs](https://docs.bullmq.io/guide/retrying-failing-jobs)                                                                       |
| `jobId`                                                 | the item's id                                                                                                                   | fairqueue's `add` is idempotent by id; a custom `jobId` is BullMQ's documented way to get that                                                                            | [job ids](https://docs.bullmq.io/guide/jobs/job-ids)                                                                                              |
| Workers                                                 | one `Worker` per worker process, `concurrency` = the workload's                                                                 | the same processes × concurrency as every library; the docs recommend several processes, each with a high concurrency                                                     | [concurrency](https://docs.bullmq.io/guide/workers/concurrency)                                                                                   |
| `lockDuration`                                          | the workload's `leaseMs` (30 s, BullMQ's default)                                                                               | the lease is the same idea as fairqueue's `leaseMs`                                                                                                                       | [worker options](https://api.docs.bullmq.io/interfaces/v6.WorkerOptions.html)                                                                     |
| Producer connection                                     | ioredis, `enableOfflineQueue: false`, `maxRetriesPerRequest: 1`, from the shared [`../connection.ts`](../connection.ts)         | a `Queue` should fail fast while Redis is down; every driver uses the same setup (fairness rule 2)                                                                        | [going to production](https://docs.bullmq.io/guide/going-to-production), [connections](https://docs.bullmq.io/guide/connections)                  |
| Worker connection                                       | ioredis, `maxRetriesPerRequest: null`, from [`../connection.ts`](../connection.ts); BullMQ duplicates it for its blocking calls | required for a `Worker`                                                                                                                                                   | same                                                                                                                                              |
| `error` listeners                                       | on `Queue` and `Worker`                                                                                                         | so a connection error is logged, not unhandled                                                                                                                            | [going to production](https://docs.bullmq.io/guide/going-to-production)                                                                           |
| Shutdown                                                | `worker.close()`                                                                                                                | waits for the jobs in flight, like fairqueue's `stop()`                                                                                                                   | [graceful shutdown](https://docs.bullmq.io/guide/workers/graceful-shutdown)                                                                       |
| `drainDelay`, `stalledInterval`, events stream `maxLen` | defaults (5 s, 30 s, 10,000)                                                                                                    | the docs leave them at their defaults; the events stream is part of what BullMQ costs per job; `drainDelay` does not change the delayed latency (see below)               | [worker options](https://api.docs.bullmq.io/interfaces/v6.WorkerOptions.html)                                                                     |

Both drivers use the same ioredis (5.10.1, BullMQ's optional peer dependency) and the same Valkey.

## Delayed jobs and Valkey's `hz`

On `delayed`, BullMQ starts items up to ~100 ms after their due time (p99 ≈ 90 ms), where
fairqueue stays under 10 ms. That is how BullMQ 6.7.15 waits for a delayed job, not a setting of
this driver:

1. Adding a delayed job sets the score of the queue's `marker` key to the next due time
   ([`addDelayMarkerIfNeeded.lua`](https://github.com/taskforcesh/bullmq/blob/v6.7.15/src/commands/includes/addDelayMarkerIfNeeded.lua)).
2. An idle worker's `BZPOPMIN marker` returns that time; the worker then blocks again on
   `BZPOPMIN` with a timeout that ends at the due time, and on wake-up its `moveToActive` script
   promotes the due jobs (`Worker.getBlockTimeout` and `waitForJob` in
   [`worker.ts`](https://github.com/taskforcesh/bullmq/blob/v6.7.15/src/classes/worker.ts),
   [`promoteDelayedJobs.lua`](https://github.com/taskforcesh/bullmq/blob/v6.7.15/src/commands/includes/promoteDelayedJobs.lua)).
3. Valkey unblocks a client whose timeout passed only when its event loop wakes
   ([`timeout.c`](https://github.com/valkey-io/valkey/blob/8.0/src/timeout.c)); with no other
   traffic that is every `1000 / hz` ms, 100 ms at the default `hz 10`
   ([`valkey.conf`](https://github.com/valkey-io/valkey/blob/8.0/valkey.conf): "timeouts may be
   handled with more precision" with a higher `hz`).

Checked on the bench Valkey with one delayed job at a time and idle workers: max lateness 99 ms
at `hz 10`, 15 ms at `hz 100`; `drainDelay: 1` instead of 5 changed nothing. BullMQ's docs set no
`hz` and say a delayed job is "not guaranteed" to run at the exact time
([delayed jobs](https://docs.bullmq.io/guide/jobs/delayed)), so the bench keeps Valkey's default
for every library (fairness rule 1).
