# Benchmarks

What FairMQ costs and how fast it runs, next to BullMQ and GroupMQ on the
same server. The official run below is the reference; the sections after it
are older laptop measurements, kept for the comparisons they make (before
and after a change, `history` off and on, `add` against `addMany`). How the
numbers are taken is in [the methodology](../bench/METHODOLOGY.md), and how
to run the bench in [`bench/README.md`](../bench/README.md).

## Official run (commit `47ee39e`)

Commit 47ee39e on `next` (before the rename; the driver was still called `fairqueue`, shown here as FairMQ).
Machine `homelab-vm`: Proxmox VM, 12 vCPU, 8 GB, Debian 13, Docker. Roles pinned: server cpuset 0-1,
workers 2-9 (taskset), orchestrator 10-11. 5 interleaved rounds per workload, `--full` scale, median (min–max).
Every session calibrated within 10% of its baseline:

| Server  | Version       | Calibration (SET / GET ops/s) |
| ------- | ------------- | ----------------------------- |
| valkey8 | Valkey 8.1.13 | 983,284 / 1,138,952           |
| redis7  | Redis 7.4.12  | 998,004 / 1,091,703           |
| redis8  | Redis 8.12.2  | 1,020,408 / 1,194,743         |

Same settings on every server: maxmemory 4 GiB, noeviction, no persistence, hz 10, io-threads 1.
Libraries: BullMQ and GroupMQ at the versions pinned in bench/package.json; each with its own documented defaults.

### Valkey 8 (medians)

| Scenario                                                                                | FairMQ                  | BullMQ          | GroupMQ                                                              |
| --------------------------------------------------------------------------------------- | ----------------------- | --------------- | -------------------------------------------------------------------- |
| drain-unordered: 100k items, 1,000 groups, 4 proc × 64 — items/s                        | 27,026                  | 19,689          | 30,398                                                               |
| drain-unordered — Valkey CPU ms / 1k items                                              | 37.0                    | 51.0            | 33.0                                                                 |
| drain-unordered — network bytes / item                                                  | 446                     | 1,403           | 477                                                                  |
| drain-ordered: 100k items, 5,000 subgroups in 500 groups — items/s                      | 23,142                  | not supported   | 29,390                                                               |
| drain-ordered — order violations                                                        | 0                       | —               | 0                                                                    |
| produce-single: 100k adds one by one — adds/s                                           | 55,447                  | 35,115          | 42,928                                                               |
| produce-batch-100 — adds/s                                                              | 94,552                  | 41,277          | not supported                                                        |
| produce-batch-1000 — adds/s (longest command)                                           | 93,054 (9.5 ms)         | 34,891 (0.4 ms) | not supported                                                        |
| delayed: 3,000 items delayed 0–1 s — p99 lateness                                       | 1.67 ms                 | 82.8 ms         | 77 s; 464 items started up to 948 ms early; 3 of 5 rounds incomplete |
| noisy-neighbor: 1 tenant with 10k backlog + 20 small tenants at 1/s — small tenants p99 | 17 ms                   | 1,080 ms        | 1.8 ms (but throughput 195 items/s, big tenant p99 54 s)             |
| noisy-neighbor — items/s                                                                | 9,543                   | 8,986           | 195                                                                  |
| steady-latency-50: open loop at 50% of own drain rate — p99                             | 5.1 ms                  | 45.9 ms         | 351 ms                                                               |
| group-rate: 20 groups at 30/s, burst 2 — achieved rate                                  | 30.19/s (max 31 in 1 s) | not supported   | not supported                                                        |
| memory: bytes per queued 100-byte item                                                  | 711                     | 673             | 944                                                                  |
| idle: 4 proc × 64 slots — server commands/s                                             | 7.4                     | 1               | 32                                                                   |

steady-latency-80 is excluded: at 80% of drain rate all three saturate (p99 6–10 s) because the producer shares the server core; the scenario is being fixed.

### Across servers (items/s or adds/s, medians)

| Scenario          | Driver  | valkey8 | redis7 | redis8 |
| ----------------- | ------- | ------- | ------ | ------ |
| drain-unordered   | FairMQ  | 27,026  | 26,297 | 25,062 |
| drain-unordered   | BullMQ  | 19,689  | 19,144 | 19,044 |
| drain-unordered   | GroupMQ | 30,398  | 28,777 | 27,348 |
| drain-ordered     | FairMQ  | 23,142  | 22,410 | 22,347 |
| drain-ordered     | GroupMQ | 29,390  | 28,008 | 27,165 |
| produce-single    | FairMQ  | 55,447  | 54,747 | 56,960 |
| produce-single    | BullMQ  | 35,115  | 34,260 | 35,014 |
| produce-single    | GroupMQ | 42,928  | 40,666 | 41,578 |
| produce-batch-100 | FairMQ  | 94,552  | 83,532 | 94,891 |
| produce-batch-100 | BullMQ  | 41,277  | 39,960 | 39,901 |
| delayed p99 (ms)  | FairMQ  | 1.67    | 1.66   | 1.68   |
| delayed p99 (ms)  | BullMQ  | 82.8    | 90.2   | 89.8   |
| memory bytes/item | FairMQ  | 711     | 972    | 672    |
| memory bytes/item | BullMQ  | 673     | 842    | 733    |
| memory bytes/item | GroupMQ | 944     | 1,263  | 985    |

### Notes for the reader

- GroupMQ drains a backlog faster (+12% unordered, +27% ordered on Valkey 8). FairMQ claims one item per script call; #51 (ack batching) targets that.
- BullMQ's ~85 ms delayed lateness comes from the server's default `hz 10` (blocked-client timeouts are checked on that timer); with `hz 100` it drops to ~15 ms. Defaults kept for every library.
- GroupMQ's delayed result (items early, incomplete rounds) is with its documented defaults and should be confirmed with its maintainers before being presented as a ranking.
- Methodology: [bench/METHODOLOGY.md](../bench/METHODOLOGY.md). Raw results will be committed under `bench/results/2026-12-20-official-47ee39e/` (pending VM access).

## Laptop measurements, before #66

> **Laptop numbers, not the official run.** Everything below was measured on
> a laptop (M5 Pro, Valkey 8 in Docker, other containers running, no
> pinning), before unordered queues held delayed items in `later:` sets
> (#66). Compare rows within one table, not with the official run above.

`pnpm bench` ([`bench/`](../bench/README.md)) starts worker
processes against an empty Valkey and measures, from outside, throughput, commands per item, Valkey
and client CPU, latency from the due time, order and per-group rate, following
[the methodology](../bench/METHODOLOGY.md). Every figure in this section was measured before
unordered queues held delayed items in `later:` sets (#66) and has not been re-measured since.
The table below was measured with the previous harness: median of three alternating rounds,
Valkey 8 in Docker on an M5 Pro, 4 processes × 64 slots:

| Scenario                           | Before (`d8b0b36`)      | Now                                      |
| ---------------------------------- | ----------------------- | ---------------------------------------- |
| 100k unordered items, 1,000 groups | 62.8k/s · 13.4 ms CPU/k | 54.3k/s · 16.9 ms CPU/k                  |
| 100k ordered, 5,000 conversations  | 50.3k/s · 17.4 ms CPU/k | 49.2k/s · 19.6 ms CPU/k · 0 out of order |
| Deferred item, p99 / max delay     | 117–174 ms / ~200 ms    | 2–3 ms / 4–14 ms                         |
| 20 groups at 30/s, burst 2         | 12.9–15.4/s             | 30.2/s                                   |
| 256 idle slots, calls/s            | ~61                     | 0.8 (before the heartbeat)               |

The cost shows up in draining the unordered queue: −14% throughput and +26% CPU
per item. A profile (#28) shows the owner token, the counters and the
rotation's microsecond clock cost little; most of it is claiming one item per
script (`ackAndPoll`) where `d8b0b36` claimed a batch per free slot set, so the
claim's fixed cost is paid per item. #28 cut three commands per item, about
6% of that CPU. A deferred item costs ~4 scripts, versus 3.3 before: waking
at the right time is one more round trip than waking every 100 ms. The raw
results are in `bench/results/` (`before-*.json`, `after-*.json`).

The idle row predates the worker heartbeat: an idle worker now also calls `extend` once per
renewal interval (`leaseMs / 3`, at least 1 s) to stay listed in `workers()`, on top of its
idle wait and its `reap` timer, so the idle calls are higher than 0.8/s; they have not been
re-measured.

### Ceiling of one queue

All of a queue's keys share one hash tag and every operation is a Lua script, so one queue runs on
one Valkey core however many workers it has. `pnpm bench --sweep-workers` adds worker processes
(64 slots each) to `drain-unordered` until the median throughput grows less than 5% over the best
step so far.

**Laptop placeholder**, until the reference runner (#7) measures it: M5 Pro, Valkey 8 in Docker
with other containers running, no pinning, no calibration baseline, 5 rounds per step, median
(min–max). [Raw results](../bench/results/2026-12-17-a8005cb/).

| Worker processes × 64 | items/s             | Gain | Valkey CPU, % of one core |
| --------------------- | ------------------- | ---- | ------------------------- |
| 1                     | 28.2k (27.5k–29.7k) | —    | 58%                       |
| 2                     | 41.1k (38.1k–43.0k) | +46% | 81%                       |
| **4**                 | 57.9k (52.7k–61.7k) | +41% | 92%                       |
| 6                     | 53.9k (51.3k–61.3k) | −7%  | 95%                       |

The ceiling here is about **58k items/s**, with Valkey's core at 92–95%: the server, not the
workers, is the limit. The spread is wide (other containers shared the laptop), and the
authoritative number comes from the reference runner:

```bash
BENCH_MACHINE=homelab-vm BENCH_GIT_SHA=$(git rev-parse HEAD) docker compose -f bench/compose.yml \
  run --rm bench --drivers fairmq --workloads drain-unordered \
  --sweep-workers 1,2,4,6,8,12,16,24 --rounds 5
```

Past the ceiling, split the queue into several names on separate Valkey instances, a group always
in the same one: [Sharding a queue across names](production.md#sharding-a-queue-across-names).

### Per-minute history, on and off

`drain-unordered` (100k items, 1,000 groups, 4 processes × 64) with the `history` option off and
on, `pnpm bench --drivers fairmq --workloads drain-unordered --rounds 3`, six sessions
alternating off and on (`BENCH_FAIRMQ_HISTORY=1` turns it on in the bench's driver). Median
(min–max) of the 9 rounds each; laptop (M5 Pro, Valkey 8.1 in Docker, other containers running):

| `history` | items/s             | Valkey CPU / 1k items | Valkey commands / item |
| --------- | ------------------- | --------------------- | ---------------------- |
| off       | 47.4k (43.7k–53.8k) | 18.8 ms (17.1–21.3)   | 18                     |
| on        | 48.1k (42.5k–51.1k) | 18.8 ms (18.1–21.5)   | 19                     |

The one extra command per item (`HINCRBY` on the minute's hash; the `EXPIREAT` runs once per
counter per minute) is below this laptop's noise: neither throughput nor CPU moved beyond the
spread between rounds ([raw results](../bench/results/2026-12-18-history-20/)). Kept for 7 days, the buckets take ~1.1 MB per queue (128 bytes a minute).

### Producing in bulk: `addMany`

`addMany` runs one script per chunk: `TIME` is read once and `wake` touched
once for the whole chunk. 100k items into an ordered queue (1,000 groups,
10,000 subgroups), from one connection, median of three rounds. Measured on
a laptop (M5 Pro, Valkey 8 in Docker, other containers running); it will be
redone on the reference runner:

| Producer               | adds/s  | Valkey CPU / 1k adds | Script, mean | Longest script (`SLOWLOG`) |
| ---------------------- | ------- | -------------------- | ------------ | -------------------------- |
| `add`, one at a time   | 11.2k/s | 15.0 ms              | 10 µs        | 3.2 ms                     |
| `add`, 64 in flight    | 87.4k/s | 8.8 ms               | 9 µs         | 0.6 ms                     |
| `addMany`, chunk 100   | 214k/s  | 3.3 ms               | 0.3 ms       | 1.1 ms                     |
| `addMany`, chunk 500   | 265k/s  | 3.0 ms               | 1.4 ms       | 2.5 ms                     |
| `addMany`, chunk 1,000 | 285k/s  | 2.9 ms               | 2.7 ms       | 4.6 ms                     |
| `addMany`, chunk 2,000 | 279k/s  | 3.0 ms               | 5.7 ms       | 8.3 ms                     |

The chunk is 500: past it the CPU per add stays flat and each script only
blocks Valkey longer. A list longer than that goes as several scripts, one
after the other.
