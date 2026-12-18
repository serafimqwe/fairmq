# fairqueue benchmark

Every queue library behind one driver interface, every scenario in one workload file, every run
saved with the configuration that produced it. The method, its fairness rules and its metrics are
in [METHODOLOGY.md](METHODOLOGY.md); this page says how to run it and how the code is laid out.

`bench/` is its own pnpm workspace package (`fairqueue-bench`), so the libraries it compares
against never enter fairqueue's `package.json`. It runs fairqueue's source through the
`workspace:*` link (the root `tsconfig.json` maps the package name to `src/`).

## Run it

On a laptop, with Valkey in Docker and the harness on the host (no pinning on macOS):

```bash
docker compose -f bench/compose.yml up -d valkey   # Valkey 8, pinned by digest, on 127.0.0.1:6390
pnpm bench                                          # all drivers, all workloads, 5 rounds
pnpm bench --workloads drain-ordered --rounds 1 --scale 0.1   # a quick smoke run
docker compose -f bench/compose.yml down
```

With every role on its own cores (Linux, or best-effort inside Docker's VM on macOS):

```bash
BENCH_GIT_SHA=$(git rev-parse HEAD) docker compose -f bench/compose.yml run --rm bench
```

| Option               | Default                                                                 | What                                                                                             |
| -------------------- | ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| `--drivers`          | every driver                                                            | comma-separated driver names                                                                     |
| `--workloads`        | every file in `workloads/`                                              | comma-separated workload keys                                                                    |
| `--rounds`           | 5                                                                       | interleaved rounds per workload                                                                  |
| `--scale`            | 1                                                                       | multiplies item counts and durations (for smoke runs)                                            |
| `--full`             | off                                                                     | the methodology's counts where a workload keeps a smaller default (`memory`: 1M instead of 100k) |
| `--out`              | `results/<date>-<sha>/`                                                 | the session directory                                                                            |
| `--url`              | `$REDIS_URL` or `:6390`                                                 | the Valkey to measure; it is flushed before every run                                            |
| `--skip-calibration` | off                                                                     | skip `valkey-benchmark`; `env.json` records `calibration: { "status": "skipped" }`               |
| `--force`            | off                                                                     | run on a machine more than 10% off its calibration baseline, and mark the session uncalibrated   |
| `--update-baseline`  | off                                                                     | calibrate, write the numbers as this machine's baseline, and stop                                |
| `--valkey-container` | `$BENCH_VALKEY_CONTAINER`, else the container publishing the URL's port | where `docker exec` runs `valkey-benchmark`                                                      |
| `--sweep-workers`    | off                                                                     | one driver and one workload with more and more worker processes: the [ceiling](#ceiling)         |

| Variable                  | Default in `compose.yml` | What                                    |
| ------------------------- | ------------------------ | --------------------------------------- |
| `BENCH_VALKEY_CPUS`       | `0-1`                    | Valkey's cpuset                         |
| `BENCH_CLIENT_CPUS`       | `2-7`                    | the bench container's cpuset            |
| `BENCH_WORKER_CPUS`       | `2-5`                    | worker processes, pinned with `taskset` |
| `BENCH_ORCHESTRATOR_CPUS` | `6-7`                    | the orchestrator and producer           |
| `BENCH_VALKEY_MAXMEMORY`  | `4gb`                    | Valkey's fixed `maxmemory`              |
| `BENCH_VALKEY_PORT`       | `6390`                   | the host port Valkey listens on         |

Pinning needs Linux and `taskset`; elsewhere the session still runs and `env.json` records
`pinning.applied: false`.

## Calibration

Before the first workload, `run.ts` measures the server on this machine, so a slower machine (a
noisy neighbour, a governor reset, a smaller cpuset) stops the session instead of passing for a
code regression. It runs, 3 times, inside the Valkey container (so on Valkey's cpuset):

```bash
valkey-benchmark -h 127.0.0.1 -p 6379 -t set,get -n 1000000 -P 16 -c 50 -d 3 -r 100000 --seed 1 -q
```

and keeps each command's median ops/s (about 5 s on a laptop). On the host it runs through
`docker exec`; in `compose.yml` the `calibrate` service runs it on Valkey's network and cpuset and
the harness reads its output (`BENCH_CALIBRATION_FILE`).

The numbers are checked against `calibration-baseline.json`, keyed by machine name
(`BENCH_MACHINE`, else the hostname; set it under compose, where the hostname changes every run).
If SET or GET is more than 10% off the baseline, faster or slower, the session stops with both
numbers; `--force` runs it anyway and marks it uncalibrated. A machine without a baseline runs and
says so; `--update-baseline` records one, on a quiet machine:

```bash
BENCH_MACHINE=homelab-vm pnpm bench --update-baseline
```

`env.json` keeps the result (`calibration.set`, `calibration.get`, each run, the baseline and the
change), `summary.md` shows it under the session title, and `compare.ts` warns, without failing,
when the two sessions' calibrations are more than 10% apart.

## Ceiling

A queue's keys share one hash tag, so one queue lives in one slot and runs on one Valkey core
(#29). `--sweep-workers` finds where that stops scaling: it runs one workload with each process
count in turn (concurrency per process unchanged), `--rounds` rounds per step, and stops at the
first step whose median items/s is less than 5% above the best median so far.

```bash
BENCH_MACHINE=homelab-vm BENCH_GIT_SHA=$(git rev-parse HEAD) docker compose -f bench/compose.yml \
  run --rm bench --drivers fairqueue --workloads drain-unordered \
  --sweep-workers 1,2,4,6,8,12,16,24 --rounds 5
```

The workers share `BENCH_WORKER_CPUS` at every step: give them enough cores that the client is not
what runs out first.

Each step's runs are saved as `drain-unordered-p<processes>`; `ceiling.json` and the end of
`summary.md` hold, per step, the median (min–max) items/s, the gain over the previous step,
Valkey's CPU over the run's wall time as % of one core, and the client CPU per 1k items. The
best step is the ceiling. If the steps run out before the gain falls under 5%, the summary says
it is not a ceiling yet; a step that does not finish every round also ends the sweep. A ceiling
with Valkey near 100% of a core is the server's; one well below it is the client machine's.

## Results

A session writes `results/<date>-<sha>/`:

- `env.json`: git SHA, Node, Valkey version and settings, the calibration, every driver's
  version, the cores given to each role and whether pinning was applied, and the machine (from
  `env/check.sh` when it exists, otherwise what the harness can see).
- `runs/<workload>.<driver>.r<round>.json`: one raw result per run, every metric below.
- `summary.md`: the calibration, then per workload and driver, the median and min–max of each
  headline metric; a spread over 10% of the median is marked ⚠.

| Field                                        | Metric (see METHODOLOGY.md)                                                                 |
| -------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `valkey.cpuMsPer1k`                          | Valkey CPU ms / 1k items                                                                    |
| `valkey.commandsPerItem`, `valkey.calls`     | every `cmdstat_*` call, including the ones a Lua script makes                               |
| `valkey.scriptsPerItem`                      | `EVAL`/`EVALSHA`/`FCALL` calls: round trips for a script library                            |
| `valkey.netBytesPerItem`                     | network bytes / item                                                                        |
| `client.cpuMsPer1k`                          | Σ `process.cpuUsage()` of the worker processes                                              |
| `throughput`, `seconds`                      | items / (last handler end − first handler start)                                            |
| `latencyMs` (`p50` … `max`, `hdr`)           | handler start − due time; `hdr` is the HdrHistogram, base64                                 |
| `orderViolations`                            | ordered workloads                                                                           |
| `earlyStarts` (`count`, `maxMs`)             | items started over 1 ms before their due time; left out of `latencyMs`, and CI fails on any |
| `rate` (`min`/`avg`/`max`, `maxIn1s`)        | rate-limited workloads                                                                      |
| `valkey.commandsPerSecond`, `cpuMsPerSecond` | per wall-clock second, for `idle`                                                           |
| `adds` (`perSecond`, `valkeyCpuMsPer1k`…)    | runs without workers: adds/s, Valkey CPU / 1k adds, `slowest` command (`SLOWLOG`)           |
| `memory` (`bytesPerItem`, `peak`)            | Δ `used_memory` / items with no workers, and `used_memory_peak`                             |
| `tenants` (`small`, `big`)                   | `noisy-neighbor`: latency of the small tenants and of the big one, apart                    |
| `schedule` (`ratePerSecond`, `maxLagMs`…)    | open-loop feeds: the rate, its baseline, and the producer's own lag                         |

A workload a driver lacks a feature for is written as `{ "supported": false, "missing": [...],
"docs": {...} }`, never measured through a workaround.

CI (`.github/workflows/bench.yml`) runs a fairqueue-only session into `results/ci/` and
`compare.ts` fails it when a median regresses past its tolerance against the previous run on
`main`, or on any order violation, missed rate or unfinished drain.

## How a run goes

After the [calibration](#calibration), for each workload, `run.ts` runs every driver in 5 rounds, rotating the order (A B, B A…). Each
run:

1. resets Valkey (`FLUSHALL`, `SCRIPT FLUSH`, `CONFIG RESETSTAT`);
2. forks the worker processes, which load the driver;
3. warms up on a separate queue with 10% of the workload, then stops the workers' queue but keeps
   the processes, so the JIT and the script cache stay warm;
4. queues the backlog (if any), snapshots `INFO`, starts the workers on the measured queue, feeds
   the live items (if any), and waits for the duration or for every item to finish;
5. snapshots `INFO` again, stops the workers and collects their CPU time and item timings.

Without a backlog, the first snapshot comes after the workers start, so `idle` measures waiting,
not connecting.

A workload's `feed` says how items arrive: `backlog` (all before the workers start; `batch` adds
through the library's batch API), `live` (a batch every tick), `open` (an open loop at a fixed rate,
or at a `share` of the driver's own throughput on another workload, then the rest drains) and
`noisy` (a big tenant's backlog kept full while small tenants add on an open loop). A workload with
`workers.processes: 0` runs the producer alone and measures adds and memory instead of handling. A
file with `variants` becomes one workload per variant (`produce-single`, `produce-batch-100`…);
`--workloads produce` selects them all.

## Layout

| Path                        | What                                                              |
| --------------------------- | ----------------------------------------------------------------- |
| `drivers/types.ts`          | the `Driver` interface: features, producer, worker                |
| `drivers/index.ts`          | every driver by name: `DRIVER_NAMES` and a `case` in `loadDriver` |
| `drivers/payload.ts`        | the payload all drivers store (sequence and due time)             |
| `drivers/<library>/`        | the driver and its committed configuration                        |
| `drivers/bullmq/README.md`  | BullMQ: the feature mapping and every setting, with its source    |
| `workloads/<key>.json`      | one scenario each; `requires` lists the features it needs         |
| `run.ts`                    | the command line: a session → `results/`                          |
| `lib/session.ts`            | the orchestrator: rounds, fresh state, warm-up, metrics per run   |
| `lib/feed.ts`               | the open-loop producer (`steady-latency`, `noisy-neighbor`)       |
| `lib/worker.ts`, `procs.ts` | the forked worker process and the orchestrator's handle on it     |
| `lib/metrics.ts`            | INFO deltas, HdrHistogram latency, order, rate                    |
| `lib/env.ts`, `pinning.ts`  | `env.json` and `taskset` pinning                                  |
| `lib/calibration.ts`        | `valkey-benchmark` before the session, against its baseline       |
| `calibration-baseline.json` | each machine's calibration baseline (`--update-baseline`)         |
| `compare.ts`                | CI's regression gate                                              |
| `compose.yml`               | Valkey and the harness on separate cpusets                        |

### Adding a driver

1. Add the library to this package's `package.json` with an exact version (never to the root).
2. Write `drivers/<library>/driver.ts` exporting a `Driver`: map `QueueSpec` to the library's
   options, store `encodePayload(item)` and call `handle(decodePayload(...))` for every item, so
   every library runs the same handler and is timed the same way.
3. Declare only the features the library documents in `supports`, with a link per feature in
   `docs`; commit its settings next to it, with the reason for each choice the docs leave open.
   With `batchAdd`, `produce(items, { batch })` must add through the library's batch API, `batch`
   items per call; without it, `produce` is only called without options.
4. Register it in `drivers/index.ts`: its name in `DRIVER_NAMES` and a `case` in `loadDriver`.
