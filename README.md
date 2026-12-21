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

## Install

```bash
pnpm add fairmq@beta ioredis
```

Node 22+, Redis 6.2+ or Valkey, standalone or in cluster mode. Optional peers:
`cron-parser@5`, only for `cron` schedules, and `@opentelemetry/api` >= 1.7,
only for `fairmq/otel`. Before production:
[Going to production](docs/production.md) and
[Where to host Valkey](docs/hosting.md). An agent wiring the queue
into a project starts with [AGENTS.md](AGENTS.md).

## Quick start

One producer, one worker, and a shutdown that waits for the items in flight.
The full version, with bulk adds and every option, is in the
[usage guide](docs/guide.md).

```ts
import { Redis } from "ioredis";
import { defineGroupedCommands, GroupedQueue, startGroupedWorker } from "fairmq";

const redis = defineGroupedCommands(new Redis(url));
const queue = new GroupedQueue(redis, {
  name: "replies",
  ordered: true, // one item in flight per subgroup
  ratePerSecond: 80, // bucket per group
  leaseMs: 30_000,
});

await queue.add({ id: "msg-1", group: "phone-1", sub: "conversation-9", payload: "{}" });

const worker = startGroupedWorker({
  queue,
  blocking: new Redis(url, { maxRetriesPerRequest: null }), // the idle BZPOPMIN holds the connection
  concurrency: 10,
  maxAttempts: 5,
  backoffMs: (attempts) => 1000 * 2 ** (attempts - 1),
  log: console,
  handler: async (item) => {
    // idempotent by item.id: it may run more than once
  },
});

process.once("SIGTERM", () => void worker.stop());
```

## Feature comparison

This is BullMQ Pro's "Groups" pattern, built as a small, open
engine: about 4,000 lines of TS and Lua (about 3,000 without comments and
blank lines), with `ioredis` as the only required dependency.
[`cron-parser`](https://www.npmjs.com/package/cron-parser) (cron schedules)
and [`@opentelemetry/api`](https://www.npmjs.com/package/@opentelemetry/api)
(the `/otel` entry point) are optional peers.

| Feature                        | FairMQ                         | BullMQ (open source)         | GroupMQ                    |
| ------------------------------ | ------------------------------ | ---------------------------- | -------------------------- |
| Fair rotation between groups   | ✅                             | ❌ (Pro only)¹               | ❌²                        |
| Order per group / subgroup     | ✅ per subgroup, within groups | ❌ queue-level FIFO only³    | ✅ per group, no subgroup⁴ |
| Per-group rate limit           | ✅ changeable at runtime       | ❌ (Pro only)¹               | ❌⁵                        |
| Global (queue-wide) rate limit | ❌                             | ✅⁶                          | ❌⁵                        |
| Delayed items                  | ✅                             | ✅                           | ✅                         |
| Retries with backoff           | ✅                             | ✅                           | ✅                         |
| Dead letters                   | ✅ capped set, list and retry  | Partial: failed set, no DLQ⁷ | Partial⁸                   |
| Pause: queue / group           | ✅ / ✅                        | ✅ / ❌ (Pro only)¹          | ✅⁹ / not documented       |
| Cron / repeat schedules        | ✅                             | ✅                           | ✅                         |
| Priorities                     | ❌                             | ✅                           | ❌⁵                        |
| Batch add                      | ✅ `addMany`                   | ✅ `addBulk`                 | not documented             |
| OpenTelemetry                  | ✅ `fairmq/otel`               | ✅ via `bullmq-otel`¹⁰       | not documented             |
| Cluster mode (Redis Cluster)   | ✅                             | ✅ with a hash-tag prefix¹¹  | not documented             |
| Valkey support                 | ✅                             | ✅¹²                         | not documented¹³           |
| Runtime dependencies           | 0¹⁴                            | 5¹⁴                          | 1 (`cron-parser`)¹⁴        |

Checked on 2026-12-20 against BullMQ 6.9.0 ([docs](https://docs.bullmq.io/)) and
GroupMQ 1.1.0 ([README](https://github.com/Openpanel-dev/groupmq/blob/v1.1.0/README.md),
[docs](https://openpanel-dev.github.io/groupmq/)). "Not documented" means
their docs don't say; it may still work.

1. BullMQ Pro, the commercial edition, has [groups](https://docs.bullmq.io/bullmq-pro/groups/)
   processed round-robin, with [per-group rate limits](https://docs.bullmq.io/bullmq-pro/groups/rate-limiting),
   [concurrency](https://docs.bullmq.io/bullmq-pro/groups/concurrency) and
   [pause](https://docs.bullmq.io/bullmq-pro/groups/pausing-groups).
2. A worker takes the group whose waiting job is oldest, and after a job it reserves the next one from the
   same group ([job reservation flow](https://github.com/Openpanel-dev/groupmq/blob/v1.1.0/README.md#job-reservation-flow)).
3. With more than one worker or concurrency above 1, jobs ["may be completed in a slightly different order"](https://docs.bullmq.io/guide/jobs/fifo).
   BullMQ Pro groups get order per group with `group: { concurrency: 1 }`.
4. One job in flight per group ([key features](https://openpanel-dev.github.io/groupmq/key-features/)).
5. [GroupMQ vs BullMQ](https://openpanel-dev.github.io/groupmq/groupmq-vs-bullmq/) points to BullMQ for
   priorities and rate limiting.
6. The worker's `limiter` is global, and so is
   [`queue.setGlobalRateLimit`](https://docs.bullmq.io/guide/queues/global-rate-limit) ([rate limiting](https://docs.bullmq.io/guide/rate-limiting)).
7. Failed jobs stay in the `failed` set, kept or trimmed by
   [`removeOnFail`](https://docs.bullmq.io/guide/queues/auto-removal-of-jobs), and can be retried.
8. `keepFailed` (default 0) keeps failed jobs for `getFailedJobs` and `queue.retry`;
   [`deadLetter`](https://openpanel-dev.github.io/groupmq/api-queue/) is on the docs site, not in the README.
9. [`pause()` / `resume()`](https://openpanel-dev.github.io/groupmq/api-queue/) on the docs site, not in the README.
10. [Telemetry](https://docs.bullmq.io/guide/telemetry/), through the separate `bullmq-otel` package.
11. [Redis Cluster](https://docs.bullmq.io/patterns/redis-cluster): the prefix must be a hash tag, e.g. `{myprefix}`.
12. ["Redis™ (or a compatible server such as Valkey or Dragonfly)"](https://docs.bullmq.io/guide/connections).
13. Its docs name only Redis; it runs on Valkey 8 in our benchmark below.
14. From `npm view <package> dependencies`. FairMQ takes `ioredis` as a peer, with `cron-parser` and
    `@opentelemetry/api` as optional peers; BullMQ depends on `tslib`, `semver`, `msgpackr`, `cron-parser`
    and `node-abort-controller`, with `ioredis` an optional peer; GroupMQ takes `ioredis` as a peer.

### Benchmark

Valkey 8.1, medians of 5 interleaved rounds, on a 12-vCPU Proxmox VM with the server, the workers and
the orchestrator pinned to separate cores; each library with its own documented defaults (BullMQ 6.7.15,
GroupMQ 1.1.0, FairMQ at `47ee39e`). Every table, the other servers and the notes:
[Benchmarks](docs/benchmarks.md).

| Scenario                                            | FairMQ          | BullMQ             | GroupMQ         |
| --------------------------------------------------- | --------------- | ------------------ | --------------- |
| Drain 100k unordered items, 1,000 groups (items/s)  | 27,026          | 19,689             | **30,398**      |
| Drain 100k ordered items, 5,000 subgroups (items/s) | 23,142          | not supported      | **29,390**      |
| Add one by one (adds/s)                             | **55,447**      | 35,115             | 42,928          |
| Delayed items, p99 lateness                         | **1.67 ms**     | 82.8 ms            | 77 s†           |
| Noisy neighbor: small tenants' p99 (throughput)     | 17 ms (9,543/s) | 1,080 ms (8,986/s) | 1.8 ms (195/s)† |
| Memory per queued 100-byte item (bytes)             | 711             | **673**            | 944             |
| Idle, 4 processes × 64 slots (server commands/s)    | 7.4             | **1**              | 32              |

† With its documented defaults: in the delayed run, some items started early and 3 of 5 rounds didn't
complete; in the noisy-neighbor run, the big tenant's p99 was 54 s. To be confirmed with its maintainers.

GroupMQ drains a backlog faster: FairMQ claims one item per script call, which #51 targets.

## Documentation

- [Usage guide](docs/guide.md): the producer and worker in full, `addMany`, `GroupedDefer`, and how the worker waits.
- [What the queue covers](docs/features.md): concurrency and locks, retries, dead letters, stalled jobs, scheduling and priority, one by one.
- [Rate limits and pausing](docs/rate-limits.md): per-group limits at runtime, `splitBudget`, sizing the burst, pausing a group or the queue.
- [Schedules](docs/schedules.md): cron and interval schedules, with no extra process.
- [Observability](docs/observability.md): `stats`, `groupStats`, `groupsWaiting`, `workers`, `get`/`list`, hooks and per-minute history.
- [Metrics reference](docs/metrics.md): every OpenTelemetry instrument and trace, with PromQL alerts.
- [Going to production](docs/production.md): what to check before customers depend on the queue, with a short checklist.
- [Where to host Valkey](docs/hosting.md): what FairMQ needs from the server and which managed services meet it.
- [Benchmarks](docs/benchmarks.md): the official run against BullMQ and GroupMQ, the ceiling of one queue, `addMany`.
- [Examples](examples/README.md): seven runnable examples, one behavior each.
- [AGENTS.md](AGENTS.md): wiring the queue into a service, step by step, for coding agents.
- [Contributing](CONTRIBUTING.md): repo setup, tests, Lua scripts and pull requests.

## Where this came from

FairMQ was extracted from [getbots](https://getbots.com.br), where it runs the
WhatsApp pipeline for many tenants on one Valkey. Each number has its own send
rate from Meta, so one tenant firing a 10,000-contact campaign must not delay
another tenant's live replies — and inside a single conversation, messages
still have to go out in order.

That is the whole shape of the problem: fair rotation between groups so no
tenant starves, a token bucket per group so each number stays under its Meta
limit, and order per subgroup so a conversation reads right. Nothing in the
queue is specific to WhatsApp, though — the same shape fits any per-tenant,
rate-limited, partly-ordered workload.

## Status

**Beta** (`0.1.0-beta.2`). Runs behind flags in production. <!-- x-release-please-version -->
The API can still change in a minor version. Before you depend on it, read
[Going to production](docs/production.md) and
[Where to host Valkey](docs/hosting.md). What changes between versions is
in the [CHANGELOG](CHANGELOG.md).

Still missing:

- per-group numbers in `stats()`.

## License

[MIT](LICENSE)
