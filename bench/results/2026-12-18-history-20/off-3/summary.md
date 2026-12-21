# Session off-3

Server `valkey8`: Valkey 8.1.13, `valkey/valkey:8-alpine@sha256:bed06242130285d540e3ab29a3a4128b72a05aeef0753d89320d5c1bd9a3998f`. maxmemory 4294967296, policy noeviction, save "", appendonly no, hz 10, io-threads 1.

## Calibration

Skipped (`--skip-calibration`): numbers from this session can't be checked against the machine's baseline.

## Results

### drain-unordered: 100k unordered items, 1,000 groups, 4 processes × 64

| Driver | items/s | Valkey CPU ms / 1k items | Valkey commands / item | scripts / item | network bytes / item | client CPU ms / 1k items | latency p99 (ms) | Extra |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| fairqueue | 48261 (47437–48719) | 18.52 (18.43–18.76) | 18 | 1 | 436 (436–437) | 18.65 (18.39–19.67) | 2082 (2063–2124) | early starts 0 |
