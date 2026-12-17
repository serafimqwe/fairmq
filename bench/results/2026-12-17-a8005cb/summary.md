# Session 2026-12-17-a8005cb

## Calibration

Machine `10.10.10.74`: no baseline for this machine yet (`--update-baseline` records one).

| Command | ops/s (median) | runs | baseline | change |
|---|---:|---|---:|---:|
| SET | 1941748 | 1953125, 1941748, 1552795 | — | — |
| GET | 2298851 | 2304148, 2298851, 2141328 | — | — |

`valkey-benchmark -h 127.0.0.1 -p 6379 -t set,get -n 1000000 -P 16 -c 50 -d 3 -r 100000 --seed 1 -q` × 3, via docker exec fairqueue-ceiling-29.

## Results

### drain-unordered-p1: Ceiling sweep of drain-unordered: 1 processes × 64

| Driver | items/s | Valkey CPU ms / 1k items | Valkey commands / item | scripts / item | network bytes / item | client CPU ms / 1k items | latency p99 (ms) | Extra |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| fairqueue | 28201 (27463–29741) | 21.25 (18.94–23.04) ⚠ | 17 | 1 | 379 (379–379) | 12.94 (12.46–13.04) | 3533 (3357–3637) | early starts 0 |

### drain-unordered-p2: Ceiling sweep of drain-unordered: 2 processes × 64

| Driver | items/s | Valkey CPU ms / 1k items | Valkey commands / item | scripts / item | network bytes / item | client CPU ms / 1k items | latency p99 (ms) | Extra |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| fairqueue | 41078 (38096–43025) ⚠ | 20.45 (19.46–21.97) ⚠ | 17 | 1 | 380 (380–380) | 13.69 (13.27–14.97) ⚠ | 2441 (2327–2628) ⚠ | early starts 0 |

### drain-unordered-p4: Ceiling sweep of drain-unordered: 4 processes × 64

| Driver | items/s | Valkey CPU ms / 1k items | Valkey commands / item | scripts / item | network bytes / item | client CPU ms / 1k items | latency p99 (ms) | Extra |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| fairqueue | 57898 (52661–61691) ⚠ | 16.42 (15.77–17.31) | 17 | 1 | 382 (382–382) | 18.11 (17.18–18.46) | 1730 (1636–1930) ⚠ | early starts 0 |

### drain-unordered-p6: Ceiling sweep of drain-unordered: 6 processes × 64

| Driver | items/s | Valkey CPU ms / 1k items | Valkey commands / item | scripts / item | network bytes / item | client CPU ms / 1k items | latency p99 (ms) | Extra |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| fairqueue | 53852 (51283–61268) ⚠ | 18.41 (16.09–19.31) ⚠ | 17.01 (17–17.01) | 1 | 383 (383–383) | 22.35 (21.03–22.52) | 1865 (1645–1951) ⚠ | early starts 0 |

### Ceiling: drain-unordered, fairqueue

Sweep stopped because the last step added under 5% to the best median.

| Processes | items/s | Gain | Valkey CPU, % of a core | Client CPU ms / 1k items |
|---:|---:|---:|---:|---:|
| 1 | 28201 (27463–29741) | — | 57.94 (55.76–61.69) ⚠ | 12.94 (12.46–13.04) |
| 2 | 41078 (38096–43025) ⚠ | 46% | 80.88 (80.45–81.86) | 13.69 (13.27–14.97) ⚠ |
| 4 **ceiling** | 57898 (52661–61691) ⚠ | 41% | 91.92 (88.31–94.46) | 18.11 (17.18–18.46) |
| 6 | 53852 (51283–61268) ⚠ | -7% | 94.64 (92.76–96.71) | 22.35 (21.03–22.52) |
