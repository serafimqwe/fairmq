# Going to production

What to check before putting a FairMQ queue in front of customers. Each
item says what to do and what happens if you don't. Where to host Valkey
is in [hosting.md](hosting.md).

## 1. Valkey

### `maxmemory-policy noeviction`

**Required.** With any other policy, Valkey deletes keys when memory fills
up, and the queue does not survive that: the `item:<id>` hash disappears but
the id stays in `inflight`, `enq` and the subgroup's list. The item is lost
without counting as `dropped`, and in ordered mode its conversation can get stuck.

With `noeviction`, full memory makes `add` fail with `OOM command not
allowed`. That is the right error: the producer sees it, and nothing already
in the queue disappears.

```
maxmemory-policy noeviction
```

Don't share the instance with a cache that needs `allkeys-lru`: the policy
applies to the whole instance. Cache and queue on separate instances.

### Persistence

Without persistence, a Valkey restart empties the queue: waiting, deferred
and in-flight items, the counters and the rates set with `setGroupRate`.
The worker carries on without restarting; a handler that was running
finishes, its `ack` finds no item and counts `stale`. For real
at-least-once:

```
appendonly yes
appendfsync everysec
```

`everysec` loses up to ~1 s of writes if the process crashes. A managed
service doesn't always let you turn on AOF (ElastiCache with Valkey doesn't):
then a replica in another zone with automatic failover is what covers losing
the machine. What each provider offers is in [hosting.md](hosting.md).

The replica is asynchronous. On failover, whatever the primary acknowledged
but did not replicate is lost: a recent `add` can disappear, and a recent
`ack` can be undone (the item runs again). The idempotent handler already
covers the second case (section 4); the first, only a producer that checks
what it wrote.

### Version

Redis 6.2+ or any Valkey (the scripts use `ZADD ... LT`). The tests and the
bench run on `valkey/valkey:8-alpine`.

### Memory

Measured on Valkey 8, with a 200-byte payload: **~650 bytes per waiting
item** (~450 of structure plus the payload), in both free mode and ordered
mode with 50 thousand conversations. One million idle items ≈ 650 MB. Plan
for the worst backlog (a whole campaign enqueued at once) and leave headroom
for the AOF rewrite fork, which can double the pages touched during the
rewrite.

The `history` option adds one 128-byte hash per minute with settles, ~1.1 MB
per queue for the full 7 days.

A large payload costs memory and network on every `claim`: store the id of
the thing (the message, the contact) and read the rest from the database in
the handler.

### Cluster

All keys of a queue live under `gq:{<name>}:`, in a single slot, so every
script runs on one node. Pass an ioredis `Cluster` wherever a `Redis` goes:

```ts
const redis = defineGroupedCommands(new Cluster(nodes));
await loadGroupedScripts(redis); // on every master
const blocking = new Cluster(nodes, { redisOptions: { maxRetriesPerRequest: null } });
startGroupedWorker({ queue, blocking /* , ... */ });
```

- **One queue lives on one node**, the master that owns its slot. Different
  queue names spread across the masters, and so do the shards of one
  logical queue ([sharding](#sharding-a-queue-across-names)): a cluster is
  how N shards get N cores without running N instances.
- **The blocking `Cluster` is dedicated to one worker**, like the standalone
  connection. The worker waits on its link to the node serving the queue,
  sends `CLIENT UNBLOCK` to that same node through the command client, and
  follows the slot after a failover or a resharding.
- **Failover:** a script that the new master lacks runs anyway (ioredis
  resends it with `EVAL` on `NOSCRIPT`). Commands fail for the seconds the
  election takes (`cluster-node-timeout` plus the vote); the worker logs and
  retries, and items whose `ack` was lost come back through `reap`.
  Replication is asynchronous, as on a standalone primary with a replica:
  an `add` acknowledged by a master that dies before its replica copied it
  is lost. A handover (`CLUSTER FAILOVER`, or a managed service's planned
  maintenance) waits for the replica and loses nothing.
- The tests run against a 3-master Valkey cluster with a replica each,
  including a graceful failover and a `kill -9` of the queue's master.

## 2. Connections

Each process uses:

| Connection                                | What for                                                                     | Options                      |
| ----------------------------------------- | ---------------------------------------------------------------------------- | ---------------------------- |
| Commands (`defineGroupedCommands`)        | `add`, `claim`, `ack`, `stats`… One client serves every queue in the process | ioredis defaults             |
| Blocking (`blocking`), **one per worker** | the idle `BZPOPMIN`, which holds the whole connection                        | `maxRetriesPerRequest: null` |

The worker also uses the queue's command connection for the `CLIENT UNBLOCK`
that cuts the wait short.

**Producer in an HTTP route:** prefer failing fast to holding the request
while Valkey is down:

```ts
const producer = defineGroupedCommands(
  new Redis(url, { enableOfflineQueue: false, maxRetriesPerRequest: 1 }),
);
```

`add` throws immediately, and the route responds 503 or stores the item to
retry later. `add` is idempotent by `id`: retrying with the same id does
not duplicate.

**Worker:** ioredis reconnects on its own, with backoff. The worker loop logs
`grouped queue claim failed` and retries every 500 ms; a blocking connection
that doesn't come back is considered stuck and reconnected (see
`blockingGraceMs`). Nothing to do beyond logging.

**Connection count:** `processes × (1 + workers per process)`. Check the
managed plan's `maxclients`.

### Errors

Attach an `error` handler to every connection. Without one, ioredis prints
`Unhandled error event` on every reconnection attempt and the log has no
context:

```ts
for (const c of [redis, blocking])
  c.on("error", (err) => log.warn({ err }, "valkey connection error"));
```

And a last-resort handler on the process, so it doesn't die silently:

```ts
process.on("unhandledRejection", (err) => log.error({ err }, "unhandled rejection"));
process.on("uncaughtException", (err) => {
  log.error({ err }, "uncaught exception");
  process.exit(1); // reap returns whatever was in flight
});
```

### At startup

```ts
await loadGroupedScripts(redis);
```

Runs `SCRIPT LOAD` for every script: a server that refuses Lua (or a plan
that blocks `EVAL`) fails here, at deploy, and not on the first item.

## 3. Shutting down without losing anything

```ts
const shutdown = async () => {
  await worker.stop(); // stops claiming, waits for in-flight items up to drainTimeoutMs
  await Promise.all([blocking.quit(), redis.quit()]);
  process.exit(0);
};
process.once("SIGTERM", shutdown);
process.once("SIGINT", shutdown);
```

`stop` stops claiming items, waits for the running ones up to
`drainTimeoutMs` (default 25 s), then takes up to 2 s more to unlist the
worker from `queue.workers()`, and returns. **Keep `drainTimeoutMs + 2 s`
below the orchestrator's deadline** between SIGTERM and SIGKILL
(`terminationGracePeriodSeconds`, 30 s on Kubernetes; 30 s on ECS via
`stopTimeout`), with headroom to close the connections.

What doesn't finish in time isn't lost: the lease expires and another
worker's `reap` returns the item, counting an attempt. The price is the item
running again, perhaps having already done part of the work — the reason for
section 4.

### Upgrades and rollbacks

Each version runs its own scripts (ioredis calls them by the SHA of their
content), so two versions can share a queue only while their key layouts
agree. Before any upgrade or rollback, read the [CHANGELOG](../CHANGELOG.md)
between the two versions: an entry marked **keys** changes the layout, and
the queue must be drained before the deploy. Rolling back crosses the same
entries in reverse.

**beta.2 → beta.3.** No drain needed, and a rolling deploy is safe: `reap` on
a beta.3 worker gives back the deferred items a beta.2 worker strands. Don't
call `schedule()` until every worker runs beta.3: a beta.2 worker would run a
schedule's item as a plain one and never fire the next window. If one did,
calling `schedule()` again once every worker runs beta.3 moves the schedule
on to its next window, without running the one that already ran.

**beta.3 → beta.2 (rollback)** is not safe for:

- **unordered queues with delayed or retried items:** beta.2 doesn't read
  the `later:` sets, so the items there wait forever. Stop producing delayed
  items and wait until `deferred` is 0 in `stats()` and the items it held
  have run before rolling back;
- **schedules:** beta.2 doesn't fire windows. `unschedule` every schedule
  (`listSchedules` lists them) before rolling back, and set them again after
  the next upgrade.

## 4. The handler

### Idempotent

Delivery is **at-least-once**: an item can run more than once (worker
crashed after sending and before the `ack`, lease expired, Valkey failover).
The handler has to tolerate that. For a send to Meta, store
`item.id` → `wamid` before the `ack` and skip the send if it already exists.

### `leaseMs`

The lease is renewed every `leaseMs / 3` while the handler runs, so it does
**not** limit how long the handler takes. It is how long an item stays stuck
when the process dies. 30 s is a good start.

Below ~3 s, a long event loop pause (GC, heavy synchronous code) can let the
lease expire with the handler still alive: another worker claims the item,
both run, and the first gets `false` from `ack` (the `stale` counter). If
`stale` grows, the lease is too short or the event loop is blocking. Valkey
frozen for longer than `leaseMs` (a stalled VM, a paused container) does the
same to every item in flight: the first `reap` after it returns them all.

A worker never runs two copies of an item at once itself: when it claims an
item that is still running in one of its own slots, it puts the item back for
500 ms (`DUPLICATE_DEFER_MS`) without spending an attempt, until the first run
ends. A put-back counts as `deferred`; it fires no `onStart`/`onSettled`,
calls no handler and fires no schedule window. The first put-back while that
run goes on is logged at `debug` (`grouped item claimed while still running
here; putting it back until that run ends`), when the logger has `debug`.
If the first run has been going for more than 5 × `leaseMs`
(`STUCK_RUN_LEASES`), the worker treats it as stuck, logs a warning
(`grouped item still running after 5 leases; running it again`) and runs the
new copy alongside it, so a hung handler delays its item by about 5 leases
at most. Two **different** workers can still run the same item at once.

### `maxAttempts`, `backoffMs` and `isTerminal`

- Network error or 5xx: throw, and the item comes back after `backoffMs`. Use
  jitter (see [Retry and backoff](features.md#retry-and-backoff-without-taking-down-the-external-service)) so retries of many items don't land together.
- `429` with `Retry-After`: `throw new GroupedDefer(ms)`, which doesn't use
  up an attempt.
- An error that won't get better (invalid phone number, rejected template):
  `isTerminal` recognizes it and the item is dropped right away.
- An item that **crashes the process** (out of memory, `process.exit`)
  never reaches the `catch`. `reap` returns it with one more attempt and, on
  the last one, drops it (`dropped`), like an ordinary error.

### Dropped items go to the dead letter set

A dropped item, including one `reap` dropped because it crashed the process,
goes to the queue's dead letter set: list it with `queue.listDropped`, put it
back with `queue.retryDropped(id)`, delete it with `queue.purgeDropped`. The
set is capped by `deadLetter: { maxCount, maxAgeMs }` (default 10,000 items
and 7 days), oldest first, so under a failure storm the oldest dead letters
go. Size the cap from the memory budget: a dead letter costs about what a
waiting item does (see [Memory](#memory)), so 10,000 of them with a 200-byte
payload are ~7 MB.

If an item must outlive the cap, write it to your own database in the
handler, on the last attempt:

```ts
handler: async (item) => {
  try {
    await send(item);
  } catch (err) {
    if (item.attempts + 1 >= MAX_ATTEMPTS) await deadLetters.insert(item, err);
    throw err;
  }
},
```

An item dropped by `reap` doesn't go through the handler, so only the dead
letter set (reason `reaped`) and the `dropped` counter record it.

### Sensitive data

The payload is stored in plain text in Valkey, in the AOF and in snapshots.
Use TLS and a password (or IAM) on Valkey, and prefer storing ids over storing
message content or personal data.

The dead letter set keeps a dropped item's payload and its last error as
`name: message` (never the stack, the cause or other fields), for up to
`maxAgeMs`. An error message can carry personal data (an exception that
quotes the phone number): keep messages free of it, shorten `maxAgeMs`, or
turn the set off with `deadLetter: false`.

## 5. Observing

`queue.stats()` is O(1): call it every 10–30 s and export it. The
OpenTelemetry adapter (`fairmq/otel`) does it for you; the
[metrics reference](metrics.md) lists its instruments and has these alerts
in PromQL. Alerts worth having:

| Signal             | Alert when                                             | Usually means                                                         |
| ------------------ | ------------------------------------------------------ | --------------------------------------------------------------------- |
| `oldestAwaitingMs` | exceeds the SLA (e.g. 60 s for conversations)          | worker stopped, too few workers, or group rate too low                |
| `dropped` rate     | > 0 sustained                                          | external service refusing, bad payload, item that crashes the process |
| `reaped` rate      | > 0 sustained                                          | processes dying with items in flight (OOM, deploy without `stop`)     |
| `stale` rate       | > 0                                                    | short lease or blocked event loop                                     |
| `deadLetters`      | near `deadLetter.maxCount`                             | drops outpace triage: the oldest dead letters are being trimmed       |
| `inflight`         | near `processes × concurrency` for a long time         | slow handler: more workers or more concurrency                        |
| `workers`          | 0 for longer than a deploy, or below the count you run | no live worker: crashed, scaled to zero, or can't reach Valkey        |
| Valkey memory      | > 70% of `maxmemory`                                   | backlog; `add` is going to fail with OOM                              |

When `oldestAwaitingMs` fires, `queue.groupsWaiting(10)` names the groups
behind and whether they wait for a worker (`ready`), for their rate
(`rate-limited`) or for a pause to end (`paused`). A paused group's items
keep aging, so a long pause trips this alert by design; export
`stats().paused` and `pausedAll` next to it so the alert says why.

To drill into one of those groups, `queue.groupStats(group)` gives its
`oldestAwaitingMs`, its `awaiting` count and whether it or the queue is paused.
It reads at most 1,000 subgroups (under 1 ms of Valkey time), so call it on
demand for a suspect group, not in a loop over every group.

"No live workers" catches the stopped consumer before the backlog does:
`stats().workers` counts the workers with a heartbeat in their last three
renewal intervals (`max(3 s, ~leaseMs)`), so a killed worker leaves the count
about one lease after it dies, and `queue.workers()` says which host and
pid are missing. Only workers send heartbeats: a producer-only process never
counts.

### Emergency brake and circuit breaker

When the service behind a group is down, every item of the group would
spend its attempts one by one and end up dropped. Pause the group instead:

```ts
handler: async (item) => {
  try {
    await send(item);
  } catch (err) {
    if (err instanceof ServiceDownError) {
      // Open the breaker: the group waits 30 s, no attempts spent by the items behind it.
      await queue.pause(item.group, Date.now() + 30_000);
      throw new GroupedDefer(0);
    }
    throw err;
  }
},
```

- With an `untilMs`, the group comes back on its own (the half-open probe
  is simply the next item); without one, it stays paused until someone calls
  `resume`. Prefer an end: a pause with no end that nobody resumes holds
  the group forever.
- `untilMs` is compared with Valkey's clock: keep hosts on NTP.
- `pauseAll()` is the brake for the whole queue (a bad deploy of the
  handler, an incident on a shared dependency). Items in flight finish;
  nothing new starts until `resumeAll()` or the `untilMs`.
- `resume` and `resumeAll` wake an idle worker at once.

The counters only grow (Prometheus counter format); the rate is the
derivative. For latency, record the worker's `onSettled` hook: `waitMs` (time
ready in the queue, on Valkey's clock) and `runMs` (handler duration) per
`outcome`.

## Sharding a queue across names

Every key of a queue shares one hash tag (`gq:{<name>}:`), and every
operation is a Lua script, which Valkey runs on its single main thread. So
one queue is served by **one Valkey core**, however many workers you add.
The measured ceiling is in the benchmarks, under
[Ceiling of one queue](benchmarks.md#ceiling-of-one-queue). Past it, split
the logical queue into N queues with their own names: `replies-0` …
`replies-3`.

**The shards must live on different Valkey instances.** All the queues of
one instance share that instance's main thread, so four shards on one
instance still fit in one core. One instance per shard (each one a primary
with its replica, `noeviction`, and the rest of section 1), or one
[cluster](#cluster): each name has its own hash tag, so the shards fall in
different slots. Check with `CLUSTER KEYSLOT gq:{replies-0}:` that the
slots of your shard names land on different masters; with few shards, two
names can hash to the same one.

### A group stays in one shard

Pick the shard from a **stable** hash of the group, never at random or round
robin. Then everything the queue promises per group still holds: the
group's rate, the order of each `sub` (a `sub` belongs to one group), and
`add`'s idempotency by `id` (the same item always reaches the same shard).
The hash must give the same answer in every process and every deploy, so
not one seeded per process; FNV-1a is enough:

```ts
/** FNV-1a: the same group lands in the same shard in every process and deploy. */
export function shardOf(group: string, shards: number): number {
  let hash = 0x811c9dc5;
  for (const byte of Buffer.from(group)) {
    hash = Math.imul(hash ^ byte, 0x01000193) >>> 0;
  }
  return hash % shards;
}

// One Valkey instance per shard; N is urls.length.
const urls = [process.env.VALKEY_0_URL!, process.env.VALKEY_1_URL!, process.env.VALKEY_2_URL!];
const shards = await Promise.all(
  urls.map(async (url, i) => {
    const redis = defineGroupedCommands(new Redis(url));
    await loadGroupedScripts(redis);
    return new GroupedQueue(redis, {
      name: `replies-${i}`,
      ordered: true,
      ratePerSecond: 80,
      burst: 2,
      leaseMs: 30_000,
    });
  }),
);
const repliesFor = (group: string) => shards[shardOf(group, shards.length)];

await repliesFor(phoneId).add({ id: message.id, group: phoneId, sub: conversationId, payload });
```

FairMQ doesn't ship this helper: the hash, N and where each shard lives
are your deployment's choices.

### Workers

A worker serves one queue. Either run one set of processes per shard, sized
for that shard's load, or have every process start one worker per shard,
each with its own blocking connection to that shard's instance:

```ts
const workers = shards.map((queue, i) =>
  startGroupedWorker({
    queue,
    blocking: new Redis(urls[i], { maxRetriesPerRequest: null }),
    concurrency: 10,
    handler,
  }),
);
// on SIGTERM: await Promise.all(workers.map((w) => w.stop()));
```

With one worker per shard in every process, a process's concurrency is the
sum of its workers', and its connections are one command connection plus one
blocking connection per shard. Check `maxclients` on each instance.

### What it costs

- **Fairness holds within a shard, not across shards.** Rotation is between
  the groups of one shard. A busy shard's groups wait for each other while a
  quiet shard's workers sit idle, unless every process also works the busy
  shard. A hash spreads groups evenly by count, not by load: one huge group
  fills its shard alone.
- **Rates hold per group, as before**, because a group is in one shard.
  Call `setGroupRate`, `groupRate` and `clearGroupRate` on that shard:
  `repliesFor(phone).setGroupRate(phone, rate)`.
- **`splitBudget` doesn't change.** It splits a group's outside limit
  between logical queues (replies and campaign on one phone number). Each
  slice goes to the shard of that group in each logical queue; don't divide
  it by N, since the group is only in one of them.
- **`stats()`, `groupsWaiting()`, `get()` and `list()` are per shard.** Sum
  `awaiting`, `deferred`, `inflight`, `groups` and the counters; take the
  largest `oldestAwaitingMs`; merge the `groupsWaiting(n)` lists, longest
  wait first, and keep `n`. `get(id)` needs the shard, so the group, or a
  look in every shard.
- **Changing N moves groups.** With a new N, most groups map to another
  shard, and a group with items in both runs at up to twice its rate, can
  run a `sub` out of order, and loses `add`'s deduplication across the two.
  For an ordered queue, stop producing, wait until every old shard is empty
  (`awaiting`, `deferred` and `inflight` at 0), then produce with the new N.
  For an unordered queue, if a brief double rate is acceptable, produce with
  the new N and keep workers on the old shards until they are empty. Pick N
  with headroom so it rarely changes.

## Short checklist

- [ ] `maxmemory-policy noeviction`, instance dedicated to queues
- [ ] AOF `everysec` or a replica with automatic failover
- [ ] A service other than ElastiCache Serverless (see [hosting.md](hosting.md))
- [ ] `loadGroupedScripts` at startup
- [ ] Dedicated blocking connection per worker, `maxRetriesPerRequest: null`
- [ ] Producer with `enableOfflineQueue: false` in routes
- [ ] `on("error")` on every connection
- [ ] SIGTERM → `worker.stop()` with `drainTimeoutMs + 2 s` < orchestrator deadline
- [ ] Before an upgrade or rollback, the CHANGELOG's **keys** entries read ([Upgrades and rollbacks](#upgrades-and-rollbacks))
- [ ] Handler idempotent by `item.id`
- [ ] `deadLetter` caps sized for the memory budget, or the item stored on the last attempt if it must outlive them
- [ ] `stats()` exported (`instrumentQueue` in one process), alerts on delay,
      on `dropped` (with `paused` and `pausedAll` next to the delay) and on
      `workers` at 0
- [ ] TLS and password on Valkey; ids in the payload, not personal data
- [ ] If one queue is past its ceiling: shards on separate instances, picked by a stable hash of the group
