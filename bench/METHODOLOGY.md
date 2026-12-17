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
- **`valkey-benchmark`**: measures the raw speed of the server on the machine, before every session, so a change in the machine is visible.
- **HdrHistogram** ([`hdr-histogram-js`](https://github.com/HdrHistogram/HdrHistogramJS)): latency percentiles without losing the tail.
- **Coordinated omission** (Gil Tene): latency is measured from when an item **should** have started (its due time), never from when the producer happened to add it. `bench/` already stores the due time in the payload (`d`); every driver must keep that.
- **Interleaved rounds** (A B C, B C A, C A B…), not A A A B B B: heat and background drift hit every library alike. `bench/` already alternates rounds.

## Fairness rules

1. **Same server for everyone:** one Valkey image pinned by digest, `--maxmemory-policy noeviction --save "" --appendonly no`, a fixed `maxmemory`, and a fresh state before every run (`FLUSHALL`, `SCRIPT FLUSH`, `CONFIG RESETSTAT`).
2. **Same client side:** the same Node image, the same number of worker processes and total concurrency, the same payload size, and the same handler (`workMs` of sleep).
3. **Separate cores per role:** Valkey, workers and the producer/orchestrator each get their own `cpuset`, so a heavy client can't steal Valkey's CPU.
4. **Each library as its own docs recommend.** Where docs leave a choice, pick what matches fairqueue's semantics and write down why (e.g. BullMQ `removeOnComplete: true`, `removeOnFail: true`, because fairqueue deletes an item when it is done). Every library's configuration is committed next to its driver.
5. **No emulation.** A workload a library has no documented feature for is reported as **not supported**, with a link to its docs, never as a number from a workaround (e.g. one queue per group).
6. **Warm-up:** each run starts with a discarded warm-up (10% of the workload), so the JIT and the script cache are warm.
7. **Repeat and show spread:** 5 interleaved rounds; report the median and the min–max. A result whose spread is over 10% of its median is flagged in the report, not hidden.
8. **Maintainers review:** before the first public ranking, open a discussion or issue on each competitor's repo inviting review of its driver and configuration.

## Metrics

Normalized metrics come first in every report: they depend much less on the machine.

| Metric                   | Definition                                                                                                           |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------- |
| Valkey CPU ms / 1k items | Δ(`used_cpu_user` + `used_cpu_sys`) from `INFO cpu` × 1000 / items                                                   |
| Valkey commands / item   | Δ of **all** `cmdstat_*` calls from `INFO commandstats` / items (not only scripts: libraries use different commands) |
| Network bytes / item     | Δ(`total_net_input_bytes` + `total_net_output_bytes`) from `INFO stats` / items                                      |
| Client CPU ms / 1k items | Σ `process.cpuUsage()` of the worker processes / items × 1000                                                        |
| Throughput               | items done / (last handler end − first handler start)                                                                |
| Latency                  | handler start − due time, HdrHistogram: p50, p90, p99, p99.9, max                                                    |
| Memory / item            | Δ `used_memory` with the backlog loaded and no workers / items                                                       |
| Order violations         | items of one subgroup whose start came before the previous item's end                                                |
| Rate accuracy            | per group: achieved rate min/avg/max vs target, and the largest count in any 1 s window                              |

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

## Layout

```
bench/                      # a pnpm workspace package, so competitor libraries stay out of the root package
  METHODOLOGY.md            # this file
  ENVIRONMENT.md            # the reference machine
  compose.yml               # roles pinned to cpusets
  drivers/<library>/        # driver + committed configuration
  workloads/<key>.json
  run.ts                    # calibrate → for each workload, interleaved rounds → raw results
  report.ts                 # raw results → report.md
  results/<date>-<sha>/     # env.json, raw JSON per run, report.md
```

## Reporting

- `report.md` per session: the environment first (CPU, cores per role, kernel, governor, Docker, Valkey, Node, every library's version, git SHA, calibration result), then one table per workload: library, median, min–max, supported.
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
