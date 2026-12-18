# Changelog

Versions follow [semver](https://semver.org). While on `0.x`, a minor
version may break the API; a change to the key layout in Valkey is always
marked here with **keys**, because it requires draining the queue (or
using a new one) before the deploy.

## [0.1.0-beta.2](https://github.com/serafimqwe/fairqueue/compare/v0.1.0-beta.1...v0.1.0-beta.2) (2026-12-18)

**keys**: the dead letter set (`dead`, `dead:<id>`) and pause (`paused`,
`paused-all`) add keys in Valkey. Drain the queue (or use a new one) before
deploying this version. Dropped items are now kept in the dead letter set by
default (10,000 items, 7 days); `deadLetter: false` keeps the old behavior.


### Features

* addMany, a batched add ([#32](https://github.com/serafimqwe/fairqueue/issues/32)) ([205cc3f](https://github.com/serafimqwe/fairqueue/commit/205cc3fb9b8bf3c57a3a7e121b60d6d87f5e3609))
* **bench:** BullMQ driver ([#40](https://github.com/serafimqwe/fairqueue/issues/40)) ([543ac5f](https://github.com/serafimqwe/fairqueue/commit/543ac5f5deeb0bff21b46191edac0294533d6e53))
* **bench:** calibrate the machine with valkey-benchmark ([#43](https://github.com/serafimqwe/fairqueue/issues/43)) ([bfece27](https://github.com/serafimqwe/fairqueue/commit/bfece27718845b024493206b2b918640ad88ff13)), closes [#9](https://github.com/serafimqwe/fairqueue/issues/9)
* **bench:** driver interface, orchestrator and the fairqueue driver ([#37](https://github.com/serafimqwe/fairqueue/issues/37)) ([b9ced6d](https://github.com/serafimqwe/fairqueue/commit/b9ced6d5eef4710fba083f3da7a66c06a76d7ba1))
* **bench:** GroupMQ driver ([#41](https://github.com/serafimqwe/fairqueue/issues/41)) ([7039d77](https://github.com/serafimqwe/fairqueue/commit/7039d77b7ca96d59c046d649f9576c1e347f4de9))
* **bench:** workloads for fairness, memory, producer and steady latency ([#42](https://github.com/serafimqwe/fairqueue/issues/42)) ([dac39ee](https://github.com/serafimqwe/fairqueue/commit/dac39eee8de8447e514b35d813d3896cf2b7b961))
* **keys** dead letter set for dropped items (list, retry, purge) ([#46](https://github.com/serafimqwe/fairqueue/issues/46)) ([d88ab7c](https://github.com/serafimqwe/fairqueue/commit/d88ab7c84c93a29cc5c8d810ad15a05896454ff9)), closes [#25](https://github.com/serafimqwe/fairqueue/issues/25)
* groupsWaiting(n), the groups waiting longest for their turn ([#31](https://github.com/serafimqwe/fairqueue/issues/31)) ([3d2bf09](https://github.com/serafimqwe/fairqueue/commit/3d2bf09a44a04da498d17d479f6f1a60c1853d86))
* ioredis Cluster support ([#49](https://github.com/serafimqwe/fairqueue/issues/49)) ([0c69a67](https://github.com/serafimqwe/fairqueue/commit/0c69a6771110f3d6071a04528cf5fe931c671322))
* **keys** pause and resume a group or the whole queue ([#48](https://github.com/serafimqwe/fairqueue/issues/48)) ([4d8a52b](https://github.com/serafimqwe/fairqueue/commit/4d8a52bc8f26aae8129730e4fff3174718fc6925))
* queue.get(id) and list(state) to inspect queued items ([#34](https://github.com/serafimqwe/fairqueue/issues/34)) ([bdb629a](https://github.com/serafimqwe/fairqueue/commit/bdb629a34458857e86cf5edc67dabb2e3a8c05f6))
* worker hooks onStart and onSettled, with wait time on Valkey's clock ([#33](https://github.com/serafimqwe/fairqueue/issues/33)) ([d00004b](https://github.com/serafimqwe/fairqueue/commit/d00004bc97fbfc12884865ca3d565737f06808b0)), closes [#14](https://github.com/serafimqwe/fairqueue/issues/14)
* **worker:** group in every log line about an item ([#36](https://github.com/serafimqwe/fairqueue/issues/36)) ([988b7a9](https://github.com/serafimqwe/fairqueue/commit/988b7a9e6cfd3c52b2f3133f045154df79694817)), closes [#15](https://github.com/serafimqwe/fairqueue/issues/15)
* **worker:** GroupedDefer.is recognizes a defer across installed copies ([4b9f3ec](https://github.com/serafimqwe/fairqueue/commit/4b9f3ec0ef59540ef0f1c883a0943322bb342ca3))


### Bug Fixes

* **examples:** sleep called itself ([17f134c](https://github.com/serafimqwe/fairqueue/commit/17f134c72b745c3c152f0c369ec4b78b525cbbfe))
* recover the worker from a Valkey outage, with outage tests (fix [#22](https://github.com/serafimqwe/fairqueue/issues/22)) ([#38](https://github.com/serafimqwe/fairqueue/issues/38)) ([3fa63bf](https://github.com/serafimqwe/fairqueue/commit/3fa63bfa1606ea41d8761e21d531e9782ac90647))


### Performance Improvements

* three fewer Valkey commands per drained item ([#28](https://github.com/serafimqwe/fairqueue/issues/28)) ([#44](https://github.com/serafimqwe/fairqueue/issues/44)) ([638bcf4](https://github.com/serafimqwe/fairqueue/commit/638bcf433da7f5a4c37c43cc1bdbed01f9d79fea))

## 0.1.0-beta.1

First release for use outside getbots.

- Grouped queue on Valkey/Redis: fair rotation between groups, order per
  subgroup, a token bucket per group at admission, a per-group rate that
  can change at runtime (`setGroupRate`), `splitBudget`/`checkBudget`.
- Worker with leases and owner tokens, batched renewal, precise idle wait
  (`BZPOPMIN` + `CLIENT UNBLOCK`), `ackAndPoll`, `GroupedDefer`.
- `createMicroBatcher` to write receipts in batches.
- The `reap` drops an item whose lease expires on its last attempt: an item
  that crashes the process no longer comes back forever (`reap(max,
  guardMs, maxAttempts)`; the worker passes its own `maxAttempts`).
- `drainTimeoutMs` on the worker: how long `stop` waits for the items in
  flight (default 25 s, previously fixed at 30 s).
- [Going to production](docs/production.md) and [Where to host
  Valkey](docs/hosting.md) guides, and [AGENTS.md](AGENTS.md) for coding
  agents.

Known limits of this beta: no DLQ, no `pause(group)`, no handler duration
or per-group numbers in `stats()`, client tested only without cluster mode.
