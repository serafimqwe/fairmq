# Session off-1

Server `valkey8`: Valkey 8.1.13, `valkey/valkey:8-alpine@sha256:bed06242130285d540e3ab29a3a4128b72a05aeef0753d89320d5c1bd9a3998f`. maxmemory 4294967296, policy noeviction, save "", appendonly no, hz 10, io-threads 1.

## Calibration

Machine `laptop-m5pro`, server `valkey8`: no baseline for this machine and server yet (`--update-baseline` records one).

| Command | ops/s (median) | runs | baseline | change |
|---|---:|---|---:|---:|
| SET | 1923077 | 1941748, 1848429, 1923077 | — | — |
| GET | 2217295 | 2028398, 2247191, 2217295 | — | — |

`valkey-benchmark -h 127.0.0.1 -p 6379 -t set,get -n 1000000 -P 16 -c 50 -d 3 -r 100000 --seed 1 -q` × 3, via docker exec fq20-server-1.

## Results

### drain-unordered: 100k unordered items, 1,000 groups, 4 processes × 64

| Driver | items/s | Valkey CPU ms / 1k items | Valkey commands / item | scripts / item | network bytes / item | client CPU ms / 1k items | latency p99 (ms) | Extra |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| fairqueue | 45274 (44536–51295) ⚠ | 19.65 (17.72–20.46) ⚠ | 18 | 1 | 437 | 19.08 (17.76–20.06) ⚠ | 2224 (1965–2257) ⚠ | early starts 0 |
