# Changelog

Versions follow [semver](https://semver.org). While on `0.x`, a minor
version may break the API; a change to the key layout in Valkey is always
marked here with **keys**, because it requires draining the queue (or
using a new one) before the deploy.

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
