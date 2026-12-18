# Benchmark methodology

## Goal

Know where fairqueue ranks against the alternatives, on the same hardware, with a method anyone can rerun and every library's maintainers can audit. Before this harness, `bench/` only compared fairqueue with earlier versions of itself.

This file is the **methodology**, first written in [#6](https://github.com/serafimqwe/fairqueue/issues/6) and now kept here: change the method in a pull request that edits this file. When the code and this file disagree, this file wins until it is updated.

## Libraries

| Library                                                       | Why                                     | Version policy                                                                          |
| ------------------------------------------------------------- | --------------------------------------- | --------------------------------------------------------------------------------------- |
| fairqueue                                                     | the subject                             | the commit under test                                                                   |
| [BullMQ](https://github.com/taskforcesh/bullmq) (open source) | the default choice in Node              | latest stable, pinned exactly                                                           |
| [GroupMQ](https://github.com/Openpanel-dev/groupmq)           | closest design: per-group FIFO on Redis | latest stable, pinned exactly; last release 1.1.0 (May 2026), so check it is maintained |
| BullMQ Pro Groups                                             | the same job as fairqueue               | only if a license is available; not required                                            |

## Prior art we copy

- **[OpenMessaging Benchmark](https://github.com/openmessaging/benchmark)** (Linux Foundation; compares Kafka, Pulsar, RabbitMQ…): each system is a **driver** behind one interface, each scenario is a **workload file**, every driver runs every workload, and results are saved with the configuration that produced them. We copy the design, not the tool (it is Java).
- **`valkey-benchmark`** (`redis-benchmark` on Redis, same arguments): measures the raw speed of the server on the machine, before every session, so a change in the machine is visible.
- **HdrHistogram** ([`hdr-histogram-js`](https://github.com/HdrHistogram/HdrHistogramJS)): latency percentiles without losing the tail.
- **Coordinated omission** (Gil Tene): latency is measured from when an item **should** have started (its due time), never from when the producer happened to add it. `bench/` already stores the due time in the payload (`d`); every driver must keep that.
- **Interleaved rounds** (A B C, B C A, C A B…), not A A A B B B: heat and background drift hit every library alike. `bench/` already alternates rounds.

## Fairness rules

1. **Same server for everyone:** within a session, one server image pinned by digest, `--maxmemory-policy noeviction --save "" --appendonly no`, a fixed `maxmemory`, every other setting at its default, and a fresh state before every run (`FLUSHALL SYNC`, `SCRIPT FLUSH`, `CONFIG RESETSTAT`). Sessions on different servers use the same flags (see [Servers](#servers)).
2. **Same client side:** the same Node image, the same number of worker processes and total concurrency, the same payload size, and the same handler (`workMs` of sleep).
3. **Separate cores per role:** Valkey, workers and the producer/orchestrator each get their own `cpuset`, so a heavy client can't steal Valkey's CPU.
4. **Each library as its own docs recommend.** Where docs leave a choice, pick what matches fairqueue's semantics and write down why (e.g. BullMQ `removeOnComplete: true`, `removeOnFail: true`, because fairqueue deletes an item when it is done). Every library's configuration is committed next to its driver.
5. **No emulation.** A workload a library has no documented feature for is reported as **not supported**, with a link to its docs, never as a number from a workaround (e.g. one queue per group).
6. **Warm-up:** each run starts with a discarded warm-up (10% of the workload), so the JIT and the script cache are warm.
7. **Repeat and show spread:** 5 interleaved rounds; report the median and the min–max. A result whose spread is over 10% of its median is flagged in the report, not hidden.
8. **Maintainers review:** before the first public ranking, open a discussion or issue on each competitor's repo inviting review of its driver and configuration.

## Servers

fairqueue supports Redis 6.2+ and Valkey, and users run both, so a session can run on any of three servers: **Valkey 8** (`valkey8`, the default and the reference), **Redis 7.4** (`redis7`) and **Redis 8** (`redis8`). Each is a file in `bench/servers/` that pins the image by digest.

- **Identical settings.** Every server starts with the same flags (`maxmemory` 4 GB, `noeviction`, no RDB, no AOF), with `hz` and `io-threads` left at their defaults (10 and 1 on all three). It runs its binary directly, not through the image's entrypoint, so Redis 8 loads none of its bundled modules: the three run the same core engine features. `env.json` records each setting, and the side-by-side summary flags any that differ.
- **One server per session.** A session is one server; running the three is three sessions, in sequence, on the same machine (`servers.ts`), with a summary that puts them side by side per workload and driver. The metric names keep "Valkey" (e.g. "Valkey CPU ms / 1k items") and mean the server under test.
- **Calibration per server.** The calibration baseline is keyed by machine and server: Redis and Valkey run the same `-benchmark` arguments at different speeds, so each server is checked only against its own baseline.
- **No cross-server regressions.** `compare.ts` refuses to compare sessions on different servers; a difference there measures the server, not the code. Comparing servers is what the side-by-side summary is for.

## Metrics

Normalized metrics come first in every report: they depend much less on the machine.

| Metric                   | Definition                                                                                                                                                                                                                  |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Valkey CPU ms / 1k items | Δ(`used_cpu_user` + `used_cpu_sys`) from `INFO cpu` × 1000 / items                                                                                                                                                          |
| Valkey commands / item   | Δ of **all** `cmdstat_*` calls from `INFO commandstats` / items (not only scripts: libraries use different commands)                                                                                                        |
| Network bytes / item     | Δ(`total_net_input_bytes` + `total_net_output_bytes`) from `INFO stats` / items                                                                                                                                             |
| Client CPU ms / 1k items | Σ `process.cpuUsage()` of the worker processes / items × 1000                                                                                                                                                               |
| Throughput               | items done / (last handler end − first handler start)                                                                                                                                                                       |
| Latency                  | handler start − due time of the items started on time or late, HdrHistogram: p50, p90, p99, p99.9, max                                                                                                                      |
| Early starts             | items whose handler started more than 1 ms before their due time (the processes' clocks agree to about that), and the earliest one in ms: a correctness failure like an order violation, never folded into the latency as 0 |
| Memory / item            | Δ `used_memory` with the backlog loaded and no workers / items                                                                                                                                                              |
| Order violations         | items of one subgroup whose start came before the previous item's end                                                                                                                                                       |
| Rate accuracy            | per group: achieved rate min/avg/max vs target, and the largest count in any 1 s window                                                                                                                                     |

## Workloads

| Key               | What                                                                                      | Main metric                      |
| ----------------- | ----------------------------------------------------------------------------------------- | -------------------------------- |
| `drain-unordered` | 100k items, 1,000 groups, 4 processes × 64, `workMs` 1                                    | throughput, CPU / 1k             |
| `drain-ordered`   | 100k items, 5,000 subgroups in 500 groups                                                 | throughput, order violations     |
| `noisy-neighbor`  | 1 tenant with a 10k backlog; 20 small tenants adding 1 item/s each; workers saturated     | p99 latency of the small tenants |
| `group-rate`      | 20 groups at 30/s, burst 2, full queue, 6 s                                               | rate accuracy                    |
| `delayed`         | 3,000 items delayed 0–1 s arriving over 3 s                                               | latency p99, max                 |
| `idle`            | 4 processes × 64, nothing to do, 5 s                                                      | Valkey commands/s, CPU ms/s      |
| `memory`          | 1M items, 100-byte payload, no workers                                                    | memory / item                    |
| `produce`         | 100k adds, one by one (2,000 in flight) and with the library's batch API at 100 and 1,000 | adds/s, CPU / 1k adds            |
| `steady-latency`  | open loop at 50% and 80% of the library's own `drain-unordered` throughput, 30 s          | latency percentiles              |

### What each new workload shows, and what a good result looks like

- **`noisy-neighbor`**: one tenant (`big`) keeps 10k items waiting for the whole run (the producer tops its backlog back up every 50 ms, so the workers stay saturated), while 20 small tenants add 1 item/s each for 20 s on an open-loop schedule. 4 processes × 16, `workMs` 5. The small tenants' latency (p50, p99, max) is reported apart from the big tenant's (`tenants.small`, `tenants.big`), and the run ends once every small item is done. **Good:** the small tenants' p99 stays near `workMs` plus a claim round trip (tens of ms), whatever the size of the big backlog. **A FIFO queue** (one list, no groups) serves every small item after the backlog queued before it: its small tenants wait about as long as the big tenant, backlog ÷ throughput (10k ÷ ~10k/s ≈ 1 s on a laptop), on every item, not only in the tail. The workload needs no feature: a library without groups runs it and shows that FIFO result, which is the point.
- **`memory`**: the backlog is added with no worker running, each payload padded to 100 bytes; memory / item = Δ `used_memory` / items, and `used_memory_peak` is recorded. 100k items by default so a laptop runs it in seconds; `--full` runs the methodology's 1M on the reference runner. 1M items at under 1 KB each stay far below the fixed `maxmemory` (4 GB); with `noeviction`, a `maxmemory` too small fails the adds loudly instead of evicting. **Good:** a few hundred bytes per item over the payload, and about the same figure at 100k and 1M: Valkey's hash tables grow in steps, so 10% apart is normal, while a per-item cost that keeps growing with the backlog is not.
- **`produce`**: 100k adds with no workers, in three variants: `produce-single` (one add per item, 2,000 in flight), `produce-batch-100` and `produce-batch-1000` (the library's batch API, that many items per call, still 2,000 items in flight). The batched variants require `batchAdd`; a library without a documented batch API reports them as not supported. Reported: adds/s, Valkey CPU ms / 1k adds, commands / add, and the longest single command (`SLOWLOG`, threshold 0.1 ms; "none over 0.1 ms" when nothing reached it). **Good:** batching cuts Valkey CPU / 1k adds several times over without a single command long enough to stall other clients (a few ms at most).
- **`steady-latency`**: an open loop at a fixed rate for 30 s, in two variants: 50% (`steady-latency-50`) and 80% (`steady-latency-80`) of the library's own median `drain-unordered` throughput in the same session (when the session doesn't include `drain-unordered`, one unrecorded calibration run of it). The producer sends each item at its scheduled time without waiting for earlier adds, and latency is measured from that scheduled time, so a queue that falls behind shows it in the latency instead of slowing the producer down (coordinated omission). The run ends once every scheduled item is done; `schedule.maxLagMs` is how late the producer itself ever was. **Good:** at 50%, p99 within a few times `workMs`; at 80%, a p99 that is higher but bounded, not growing for the whole run.

### One queue's ceiling

Every key of a queue shares one hash tag, so a queue is served by one Valkey core whatever the
number of workers. `--sweep-workers` measures where that stops: `drain-unordered` with 1, 2, 4,
6, 8, 12, 16, 24 worker processes (64 slots each), 5 rounds per step, stopping at the first step
whose median throughput is under 5% above the best median so far: "stops growing" is a gain
smaller than the rounds' usual spread. The ceiling is the best step; it is reported with Valkey's
CPU (Δ `used_cpu_*` / the run's wall time, as % of one core), which says whether the server or
the client machine is the limit.

## Layout

```
bench/                      # a pnpm workspace package, so competitor libraries stay out of the root package
  METHODOLOGY.md            # this file
  ENVIRONMENT.md            # the reference machine
  compose.yml               # roles pinned to cpusets
  servers/<name>.env        # each server: image pinned by digest, binaries
  drivers/<library>/        # driver + committed configuration
  workloads/<key>.json
  run.ts                    # calibrate → for each workload, interleaved rounds → raw results
  servers.ts                # one session per server → side-by-side summary
  report.ts                 # raw results → report.md
  results/<date>-<sha>/     # env.json, raw JSON per run, report.md
```

## Reporting

- `report.md` per session: the environment first (CPU, cores per role, kernel, governor, Docker, the server and its version, Node, every library's version, git SHA, calibration result), then one table per workload: library, median, min–max, supported.
- Every workload is published, including the ones fairqueue loses. Each claim in the README links the raw results it comes from.
- `not supported` cells link the library's docs.

## Sub-issues

- [#7](https://github.com/serafimqwe/fairqueue/issues/7) bench: set up the homelab VM as the reference runner
- [#8](https://github.com/serafimqwe/fairqueue/issues/8) bench: driver interface, orchestrator and the fairqueue driver
- [#9](https://github.com/serafimqwe/fairqueue/issues/9) bench: calibrate the machine with valkey-benchmark before each session
- [#10](https://github.com/serafimqwe/fairqueue/issues/10) bench: BullMQ driver
- [#11](https://github.com/serafimqwe/fairqueue/issues/11) bench: GroupMQ driver
- [#12](https://github.com/serafimqwe/fairqueue/issues/12) bench: workloads for fairness, memory, producer and steady latency
- [#13](https://github.com/serafimqwe/fairqueue/issues/13) bench: comparison report and nightly run on the reference runner
