# fairqueue for agents

How to install `@jacksonserafim/fairqueue` and wire it into a project. To
work on fairqueue itself, start from the "Development" section of the
[README](README.md) and [CONTRIBUTING](CONTRIBUTING.md), and write commit
messages, docs and code comments in English. Comments say why, in one line:
see "Comments" in CONTRIBUTING.

## Install the latest version

The latest version is on the `beta` dist-tag. Check it before installing,
because the version you remember may be stale:

```bash
npm view @jacksonserafim/fairqueue dist-tags   # { beta: '0.1.0-beta.N', ... }
pnpm add @jacksonserafim/fairqueue@<beta version> ioredis
```

Pin the exact version in `package.json` (no `^`): in a `0.x` beta, a minor
version can change the API. Before upgrading or rolling back, read the
[CHANGELOG](CHANGELOG.md) between the two versions; an entry marked
**keys** requires draining the queue before the deploy ("Upgrades and
rollbacks" in [docs/production.md](docs/production.md)).

Requires Node 22+, `ioredis` 5 (peer dependency), and Redis 6.2+ or Valkey,
standalone or in cluster mode. Two optional peers, needed only when used:
`cron-parser@5` for `cron` schedules, and `@opentelemetry/api` >= 1.7 for
the `@jacksonserafim/fairqueue/otel` entry point. In cluster mode, pass an
ioredis `Cluster` wherever a `Redis` appears below, the blocking one included ("Cluster" in
[docs/production.md](docs/production.md)).

## Wire it into a service

Each step ends in a state you can check.

1. **Choose the queue mode.** `ordered: true` when the items of a `sub`
   must run in order, one at a time (the messages of a conversation);
   `ordered: false` when not. The `group` is the key for fairness and quota
   (the WhatsApp phone number, the tenant); `ratePerSecond`/`burst` is each
   group's quota. Done when every queue has `name`, `ordered`, `leaseMs`
   and, if there is an external limit, `ratePerSecond` and `burst`.

2. **Create the connections and check the server at startup.**

   ```ts
   import { Redis } from "ioredis";
   import {
     defineGroupedCommands,
     GroupedQueue,
     loadGroupedScripts,
     startGroupedWorker,
   } from "@jacksonserafim/fairqueue";

   const redis = defineGroupedCommands(new Redis(process.env.VALKEY_URL!));
   redis.on("error", (err) => log.warn({ err }, "valkey connection error"));
   await loadGroupedScripts(redis);
   const policy = /maxmemory_policy:(\S+)/.exec(await redis.info("memory"))?.[1];
   if (policy !== undefined && policy !== "noeviction") {
     throw new Error(`Valkey maxmemory-policy is ${policy}; fairqueue needs noeviction`);
   }

   const queue = new GroupedQueue(redis, {
     name: "replies",
     ordered: true,
     ratePerSecond: 80,
     burst: 2,
     leaseMs: 30_000,
   });
   ```

   Done when the process starts without errors against the environment's
   Valkey.

3. **Produce.** `add` is idempotent by `id`: use a stable id of the thing
   (the message id), never a fresh UUID per attempt. The `payload` is a
   string; store ids, not content or personal data.

   ```ts
   await queue.add({
     id: message.id,
     group: phoneId,
     sub: conversationId,
     payload: JSON.stringify({ messageId: message.id }),
   });
   ```

   A bulk producer (a campaign, a backfill, a webhook with a batch) uses
   `queue.addMany(items)`: the same rules per item, one script run per 500
   items, and a `boolean[]` in input order. It is not all-or-nothing; on an
   error, retry the whole list, since `add` is idempotent.

   In an HTTP route, the producer's client uses
   `new Redis(url, { enableOfflineQueue: false, maxRetriesPerRequest: 1 })`,
   so the route fails fast while Valkey is down.

4. **Consume.** One **dedicated** blocking connection per worker, with
   `maxRetriesPerRequest: null`.

   ```ts
   const blocking = new Redis(process.env.VALKEY_URL!, { maxRetriesPerRequest: null });
   blocking.on("error", (err) => log.warn({ err }, "valkey connection error"));
   const worker = startGroupedWorker({
     queue,
     blocking,
     concurrency: 10,
     maxAttempts: 5,
     backoffMs: (n) => Math.min(60_000, 1000 * 2 ** (n - 1)) * (0.5 + Math.random() / 2),
     isTerminal: (err) => err instanceof InvalidRecipientError,
     log, // a pino logger works as is
     handler: async (item) => {
       // idempotent by item.id: it may run more than once
     },
   });
   ```

   In the handler: throwing = retry after `backoffMs`; `throw new
   GroupedDefer(ms)` = defer without spending an attempt (a `429` with
   `Retry-After`); `isTerminal` = drop right away. A dropped item goes to
   the dead letter set with its payload, the reason and the last error
   (`name: message`): `queue.listDropped`, `queue.retryDropped(id)`,
   `queue.purgeDropped`. It is capped (`deadLetter: { maxCount, maxAgeMs }`,
   default 10,000 and 7 days), so if a dropped item must be kept longer than
   that, save it to your database when `item.attempts + 1 >= maxAttempts`.

5. **Shut down.** Done when SIGTERM waits for the items in flight:

   ```ts
   process.once("SIGTERM", async () => {
     await worker.stop(); // drainTimeoutMs (25 s) + 2 s below the orchestrator's grace period
     await Promise.all([blocking.quit(), redis.quit()]);
     process.exit(0);
   });
   ```

6. **Observe.** Export `queue.stats()` every 10–30 s; alert on
   `oldestAwaitingMs`, on the rate of `counters.dropped` and on `workers`
   at 0 (no live worker); `deadLetters` is how many dropped items wait in
   the dead letter set, and `queue.workers()` lists the live workers. With
   OpenTelemetry, use `@jacksonserafim/fairqueue/otel` (install
   `@opentelemetry/api`): `instrumentQueue(queue, { meter })` in exactly one
   process per queue, and `combineHooks(workerMetrics(queue, { meter,
   concurrency }), yourHooks)` in every worker, calling its `dispose()`
   after `worker.stop()`. Instruments and PromQL alerts:
   [docs/metrics.md](docs/metrics.md). To follow a message from the request
   to the handler, wrap each `add` input in `withTrace(input)`
   (or add through `traceProducer(queue, { tracer })`, which also traces
   the send as a span) and give the worker `traceHooks(queue, { tracer })`: its hooks through
   `combineHooks`, and `handler: tracing.wrap(handler)` ("Traces" in the
   same doc).

The integration is ready when all six steps hold and every item of the
"Short checklist" in [docs/production.md](docs/production.md) is ticked.

## When deciding

- **Where to host Valkey**, or the provider refuses a command:
  [docs/hosting.md](docs/hosting.md). ElastiCache Serverless does not work.
- **A limit shared between queues** (campaign and replies on the same
  phone number), or a limit that changes while the queue runs:
  `splitBudget`, `setGroupRate`, and examples 6 and 7 in
  [`examples/`](examples/).
- **Batched writes** (delivery receipts): `createMicroBatcher`, example 4.
- **Multi-step items** that keep their step: `GroupedDefer` with
  `payload`, example 5.
- **Charts without Prometheus or OTel**: the `history` queue option and
  `queue.history()` ("Observability" in the README); with OTel, leave it off.
- **Burst size**: `burst ≥ ceil(ratePerSecond × 0.01) + 1` ("Sizing the
  burst" in the README).
- **Debugging a stuck item** without reading keys by hand: `queue.get(id)`
  and `queue.list(state, { cursor, limit })`.
- **One queue is not fast enough** (it runs on one Valkey core, ~58k
  items/s on a laptop: "Ceiling of one queue" in the README): split it into
  N names on separate instances, the shard picked by a stable hash of the
  group. "Sharding a queue across names" in
  [docs/production.md](docs/production.md).
- **Inspecting or reprocessing dropped items**: `queue.listDropped`,
  `queue.retryDropped(id)`, `queue.purgeDropped({ olderThanMs })`; "Dead
  letter queue (DLQ)" in the README.
- **Stopping a group while its service is down** (a breaker, an
  operator's brake): `queue.pause(group, untilMs?)` / `resume`, or
  `pauseAll` / `resumeAll` for the whole queue; "Pausing a group or the
  queue" in the README.
- **Recurring work** (a daily report, a sync every 5 minutes):
  `queue.schedule(key, { every, item })`, leaving `item.sub` to its default
  (a subgroup per schedule); a `cron` rule needs `cron-parser` installed.
  "Schedules (repeated items)" in the README.
- **What does not exist yet** (priority):
  "What the queue covers" and "Status" in the README.
