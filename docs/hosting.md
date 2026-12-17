# Where to host Valkey

What fairqueue needs from the server, and how each managed service
meets it. Checked against the providers' documentation in December 2026;
the links are in each section, and providers can change.

## What fairqueue needs

| Needs                                             | Why                                                                                          | Without it                                                     |
| ------------------------------------------------- | -------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| Lua (`EVALSHA`, `SCRIPT LOAD`) with `TIME` inside | every operation is a script                                                                  | doesn't run                                                    |
| `BZPOPMIN` on a dedicated connection              | the idle wait                                                                                | doesn't run                                                    |
| `maxmemory-policy noeviction`                     | an evicted item corrupts the queue ([production](production.md#maxmemory-policy-noeviction)) | loses items silently                                           |
| Persistence or a replica with failover            | at-least-once across restarts                                                                | a restart empties the queue                                    |
| An instance **without** cluster mode              | this beta's client is ioredis's `Redis`                                                      | doesn't connect                                                |
| `CLIENT ID` and `CLIENT UNBLOCK`                  | cut the wait at the right time                                                               | **works**, with deferred items and the bucket in ~100 ms steps |

About the last row: Valkey's blocking timeout advances in steps of `hz`
(10 by default, ~100 ms), and no managed service lets you change `hz`.
Where `CLIENT UNBLOCK` is refused, the worker logs `CLIENT UNBLOCK
refused; idle waits fall back to the server timeout` once and carries on.
What changes: a deferred item or a bucket token can start up to ~100 ms
late, and a high per-group rate with a small burst yields less (raise the
burst; see "Sizing the burst" in the README). For conversation replies,
100 ms rarely matters; for a steady 80/s per phone number, it does.

## Summary

| Service                               | Usable?                        | `CLIENT UNBLOCK`                       | `noeviction`                 | Durability                                                    |
| ------------------------------------- | ------------------------------ | -------------------------------------- | ---------------------------- | ------------------------------------------------------------- |
| **AWS ElastiCache, node-based**       | **Yes, the choice on AWS**     | yes                                    | custom parameter group       | asynchronous Multi-AZ replica; Valkey 9+ has a durability log |
| AWS MemoryDB                          | After the beta: always cluster | yes                                    | default                      | synchronous Multi-AZ log: nothing acknowledged is lost        |
| AWS ElastiCache Serverless            | **No**                         | blocked (and `CLIENT ID`)              | no (fixed at `volatile-lru`) | —                                                             |
| **Google Memorystore for Valkey**     | Yes, without precise wait      | **blocked**                            | configurable                 | AOF or RDB, plus HA                                           |
| Azure Managed Redis                   | To be tested                   | likely, to be checked behind the proxy | to be checked                | per-second AOF on replicas                                    |
| Azure Cache for Redis                 | Yes, but being retired         | yes                                    | configurable                 | RDB/AOF only on Premium                                       |
| **Redis Cloud** (paid Pro/Essentials) | Yes, without cluster mode      | yes                                    | configurable                 | per-second AOF                                                |
| Upstash                               | Not recommended                | not listed                             | default                      | always persisted                                              |
| **DigitalOcean Managed Valkey**       | Yes                            | not documented; test it                | default                      | RDB                                                           |
| Railway (container)                   | Yes, you configure it          | yes                                    | you configure it             | AOF with a volume                                             |
| Render Key Value                      | Likely                         | to be checked                          | chosen at creation           | disk on paid plans                                            |

For getbots, which runs on AWS: **node-based ElastiCache**, cluster mode
disabled, a Multi-AZ replica and `noeviction`, with the idempotent handler.
If losing an acknowledged `add` on failover isn't acceptable, Valkey 9 with
synchronous durability. MemoryDB would be the natural fit, but it is always
cluster, and the cluster client is left for after the beta.

## AWS ElastiCache, node-based (not Serverless)

- Commands: only administrative ones are restricted
  ([list](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/SupportedCommands.html)).
- **The default is `volatile-lru`.** Create a parameter group (the default
  one can't be edited) with `maxmemory-policy noeviction` and apply it to the
  cluster ([parameter groups](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/ParameterGroups.Engine.html)).
  fairqueue uses keys with a TTL (`reaping`, `armed`, the aliases), which
  `volatile-lru` would evict; and evicting any of the queue's keys
  corrupts it.
- **Cluster mode disabled**, with a replica in another AZ and automatic
  failover. Use the primary endpoint.
- AOF is not available for Valkey on ElastiCache. Durability comes from the
  replica, which is **asynchronous**: on failover (a few seconds, the primary
  endpoint's DNS changes) "a small amount of data might be lost"
  ([failover](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/AutoFailover.html)).
  If every node goes down, the queue only comes back from a snapshot.
- Valkey 9+ has the durability option: a Multi-AZ log, synchronous (nothing
  acknowledged is lost, a few ms of write latency) or asynchronous (up to
  10 s). In asynchronous mode, the node refuses writes when the lag exceeds
  10 s, and the producer has to retry with backoff
  ([durability](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/Durability.Options.html)).
  Even with it, the default policy is still `volatile-lru`.
- TLS in transit is optional; turn it on.

## AWS MemoryDB — after the beta

AWS's best fit for an at-least-once queue, once fairqueue
speaks `Cluster`:

- Every command fairqueue uses is allowed; the restricted ones are
  administrative ([list](https://docs.aws.amazon.com/memorydb/latest/devguide/restrictedcommands.html)).
- `noeviction` is the default ([parameters](https://docs.aws.amazon.com/memorydb/latest/devguide/parametergroups.redis.html)).
- A write is only acknowledged after it is written to the Multi-AZ
  transaction log, and the primary stays consistent on failover
  ([consistency](https://docs.aws.amazon.com/memorydb/latest/devguide/consistency.html)):
  an acknowledged `add` or `ack` is never undone.

But it is always cluster, with TLS, and needs a cluster client. In this beta
the client is ioredis's `Redis`, and `CLIENT UNBLOCK` has to reach the same
node as the blocking connection: not tested.

## AWS ElastiCache Serverless — do not use

It refuses `CLIENT ID` and `CLIENT UNBLOCK`, fixes `maxmemory-policy volatile-lru`,
requires a cluster client with TLS and may disconnect clients to balance
load, which drops the blocking connection
([configuration](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/RedisConfiguration.html)).
The eviction policy alone is enough: BullMQ recommends the same for the
same reason ([BullMQ](https://docs.bullmq.io/guide/redis-tm-hosting/aws-elasticache)).

## Google Memorystore for Valkey

- `CLIENT UNBLOCK` is refused (`NOPERM`); `CLIENT ID`, Lua and `BZPOPMIN`
  work ([commands](https://docs.cloud.google.com/memorystore/docs/valkey/supported-commands)).
  The worker falls back to the ~100 ms wait described above.
- The default is `volatile-lru`; change it to `noeviction`
  ([configurations](https://docs.cloud.google.com/memorystore/docs/valkey/supported-instance-configurations)).
- AOF (per second or on every write) or RDB, not both; Google
  recommends HA together with persistence
  ([persistence](https://docs.cloud.google.com/memorystore/docs/valkey/persistence-overview)).
- Use the non-cluster mode.

## Azure

**Azure Cache for Redis** is being retired; Microsoft points to
Azure Managed Redis. Until then: no `CLIENT` subcommand is blocked, the
default is `volatile-lru` (change it to `noeviction` in the portal), and RDB/AOF
exist only on Premium. TLS on by default
([configuration](https://learn.microsoft.com/en-us/azure/azure-cache-for-redis/cache-configure)).

**Azure Managed Redis** is always clustered. With the Enterprise policy, a
proxy exposes a single endpoint, which may work with ioredis's `Redis`; behind
the proxy, there is no guarantee `CLIENT UNBLOCK` reaches the right connection.
Per-second AOF, only on replicas, and it requires HA
([persistence](https://learn.microsoft.com/en-us/azure/redis/how-to-persistence),
[architecture](https://learn.microsoft.com/en-us/azure/redis/architecture)).
**Test before using it.** Confirm the eviction policy, and run the example
`05-defer-and-steps.ts` watching whether the worker logs the `UNBLOCK` refusal.

## Redis Cloud

`CLIENT UNBLOCK` works. The default is `volatile-lru`; choose "no
eviction" ([eviction](https://redis.io/docs/latest/operate/rc/databases/configuration/data-eviction-policies/)).
Per-second AOF on paid plans; the free one doesn't persist
([persistence](https://redis.io/docs/latest/operate/rc/databases/configuration/data-persistence/)).
Create the database without the OSS Cluster API. There is a proxy here too:
confirm that `UNBLOCK` cuts the wait short.

## Upstash — not recommended

It works (Lua, `BZPOPMIN`, `CLIENT ID`; no eviction by default; always
persisted; `rediss://` required), but `CLIENT UNBLOCK` isn't in the
command list, and per-command billing punishes the design: each `EVALSHA`
costs 1 plus one per `redis.call` inside it, and a `claim` makes dozens
([billing](https://upstash.com/docs/redis/overall/billing.md)). On a
pay-per-command plan, a busy queue gets expensive. If you use it, pick a fixed plan.

## DigitalOcean Managed Valkey

`noeviction` is the default, Lua works on every plan and persistence is
RDB ([limits](https://docs.digitalocean.com/products/databases/valkey/details/limits/),
[eviction](https://docs.digitalocean.com/products/databases/valkey/how-to/choose-eviction-policies/)).
The documentation doesn't mention `CLIENT UNBLOCK`: check the worker log.

## Railway, or your own container

You control everything. Mount a volume at `/data` and start with:

```
valkey-server --appendonly yes --appendfsync everysec --maxmemory-policy noeviction --hz 100
```

`--hz 100` makes even the wait without `UNBLOCK` run in ~10 ms steps, at a
small idle CPU cost. Configuration changed via `CONFIG SET` reverts on
restart: put it on the command line
([Railway](https://docs.railway.com/guides/redis-cache-vs-store)).

## Render Key Value

Valkey 8, disk on paid plans, policy chosen at creation: choose
`noeviction` ([Render](https://render.com/docs/key-value)). The rest is
still to be checked.

## Checking at startup

The service may hide `CONFIG`, but `INFO` usually answers. A
check worth putting in the worker's boot:

```ts
const info = await redis.info("memory");
const policy = /maxmemory_policy:(\S+)/.exec(info)?.[1];
if (policy !== undefined && policy !== "noeviction") {
  throw new Error(`Valkey maxmemory-policy is ${policy}; fairqueue needs noeviction`);
}
```
