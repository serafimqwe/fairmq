# Session on-3

Server `valkey8`: Valkey 8.1.13, `valkey/valkey:8-alpine@sha256:bed06242130285d540e3ab29a3a4128b72a05aeef0753d89320d5c1bd9a3998f`. maxmemory 4294967296, policy noeviction, save "", appendonly no, hz 10, io-threads 1.

## Calibration

Skipped (`--skip-calibration`): numbers from this session can't be checked against the machine's baseline.

## Results

### drain-unordered: 100k unordered items, 1,000 groups, 4 processes × 64

| Driver | items/s | Valkey CPU ms / 1k items | Valkey commands / item | scripts / item | network bytes / item | client CPU ms / 1k items | latency p99 (ms) | Extra |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| fairqueue | 50711 (46833–51093) | 18.29 (18.06–19.32) | 19 | 1 | 441 (440–441) | 18.61 (17.94–20.77) ⚠ | 1989 (1958–2142) | early starts 0 |
