# The Lua scripts

Each `*.lua` file here is a command (`ack-claim.lua` → `gqAckClaim`), and
`lib/` holds the functions they share. `pnpm lua` builds, checks and
writes `src/generated/scripts.ts`; do not edit the generated file. Each
script's header declares what it includes and what it receives:

```lua
--- @include "common"   -- from lib/, only once per script
--- @arg id             -- ARGV[1]; Lua reads ARG.id, TS passes { id }
--- @rest leases        -- the rest of ARGV, starting at ARGV[REST]
```

The check (`tools/lua.ts`) runs in `pnpm lua`, in `pnpm build` and in the
tests. It parses each built script as Lua 5.1, Valkey's version, and
rejects globals outside the Valkey API (a mistyped name, an assignment without
`local`), an undeclared `ARG.x`, an argument declared and never read, and `ARGV`
read directly outside a `@rest`. What it does not see is behavior: that is
what the tests against a real Valkey are for.

## The model

The scripts of the grouped engine. Each operation is ONE
Lua script: Valkey runs it atomically, so "take the next one in turn" has
no race between workers and needs no lock at all.

The keys, all under `gq:{<queue>}:` (the hash tag keeps the queue in a single slot).
A script declares only the prefix (`KEYS[1]`) and builds every key from it; a
cluster accepts undeclared keys in the declared key's slot, and the hash tag
guarantees that one (`tests/cluster.test.ts`). Never build a key from `ARGV`
without the prefix:

- `item:<id>` hash — payload (`p`), group (`g`), subgroup (`s`), attempts
  (`att`), cost (`c`), when it was added (`enq`) and when it is ready (`nb`,
  "not before": `add`'s delay, a retry's backoff or a defer, all on `TIME`);
  the lease token (`tk`, from the first `claim` on); the producer's
  `traceparent` (`tr`) only when `add` received one; a schedule's run also
  has `sk` and `sp` (see `sched:<key>`)
- `sub:<g>:<s>` FIFO list of the subgroup's ids
- `later:<g>:<s>` zset of an unordered subgroup's items not yet due, score
  = ready at. While it exists, `sub:<g>:<s>` holds one marker (`\0later`)
  at its head in place of those items: each turn of the subgroup pops it,
  moves the due items to the head, serves the next entry and puts the marker
  back on top, so a deferred item runs on the subgroup's next turn once due
- `later` zset indexing those subgroups, member `<g>\0<s>`, score = when to
  check it (its earliest deferred item). `reap` checks at most 100 due entries
  per run (reading the list's head) and gives back the marker and the score a
  version without `later:` dropped; a healthy entry is checked again 5 s
  later, so a rolling deploy delays those items by a few seconds at most
- `subs:<g>` zset of the group's subgroups with work, score = ready at
- `ready` zset of groups, score = when the group can be served; a
  paused group scores at its pause's end, or is absent when the pause
  has no end
- `bucket:<g>` hash of the group's token bucket: tokens (`t`) at the last
  refill (`at`)
- `rate:<g>` hash of the group's OWN rate (`r`) and burst (`b`); without it,
  the queue's apply (what `claim` receives)
- `inflight` zset of items in flight, score = lease end
- `enq` zset of awaiting items, score = ready at (metrics, `get`, `list`)
- `wake` zset that wakes idle workers (BZPOPMIN): `now`
  with score 0 when there is work ready, `next` with the
  time of the next deferred item. Two members at most
- `count` hash of the counters (done, dropped, retried, deferred,
  reaped, stale), which only grow
- `hist:<minute>` hash of the counters settled in that minute (epoch
  minutes on `TIME`), only with the `history` option; it expires
  `retention` minutes after the minute starts
- `dead` zset of the dead letters, score = when the item was dropped
- `dead:<id>` hash of a dead letter — the item's `p`, `g`, `s`, `att`, `c`,
  `enq`, `tr` if it had one and `sk` if it was a schedule's run; dropped at (`at`), reason
  (`why`: attempts, terminal, reaped) and the last error (`err`, `name: message`, at most 200 chars).
  `ack` with outcome `dropped` moves `item:<id>` here; every drop and every
  `reap` trims at most 10 of the oldest past the count or age cap, so the
  work per call stays bounded
- `reaping` short lock that allows one `reap` per interval
- `paused` zset of paused groups, score = when the pause ends (`+inf` =
  until `resume`). Read only when a group is (re)scheduled, never by
  `claim`'s loop; ended entries stay until the next `pause`/`resume`
- `paused-all` `inf` or `<until ms>` (with `PXAT`, so it ends on its
  own): `claim` reads it once per call and hands out nothing while it exists
- `workers` zset of live workers, score = when each counts as gone (last
  heartbeat + three renewal intervals). Written by `extend`'s heartbeat,
  trimmed by every heartbeat, `reap` and `workers`; it expires with its
  last live worker
- `worker:<id>` hash — host, pid, concurrency (`conc`), items in flight
  (`busy`), first (`start`) and last (`seen`) heartbeat; expires at the
  same deadline as its `workers` entry
- `sched` zset of the schedules, score = the pending run's window
- `sched:<key>` hash of a schedule — the rule (`every`, JSON), the run's
  group, subgroup, payload and cost, the pending window (`next`) and the last
  fired one (`last`). The pending run is `item:<key>:<next>`, with `sk` (the
  schedule's key) and `sp` (`1` until its window fires); `startRun` clears `sp`,
  sets `next` and queues the following run in one script, and `reap` never
  drops or charges a run with `sp`
- `alias:<key>` string, the id of the item the key points to, with a TTL.
  The one key written from TS, not Lua (`alias`, read by `hasAlias`); no
  script reads it
- `armed` `<time>|<worker>`: an idle worker is already waiting until that
  time, so a deferred item due later needs no
  signal; expires on its own if the worker disappears

Owner: `claim` gives each item a token (`tk` in the hash, a per-item
counter). `ack`, `fail` and `extend` only work with the current token; `reap` and
`fail` advance it. A worker that lost the lease can no longer touch the item
someone else took.

ORDERED mode: the subgroup's head stays in the list until `ack`, and the
subgroup leaves `subs:<g>` while it is in flight — concurrency 1 per
subgroup. Invariant: a non-empty subgroup is scheduled in `subs:<g>` OR
has its head in flight. UNORDERED mode: the head leaves on `claim`, and
the subgroup scores at its earliest due item. An item due later goes to
`later:<g>:<s>` when the subgroup holds others; alone, it stays in the list
and its subgroup's score holds it. `claim` moves an item it pops before its
`nb` there too, so no item leaves before its time. A retry due at once goes
first, under the marker, as in beta.2.

The rotation: serving a group re-scores it to "now", with the
microsecond fraction of `TIME` (plus 1 µs per item served in the same `claim`,
which remains eligible within it), so whoever had been waiting longest comes
first — a group with 10k items does not hold back the one that has one, not even when
the `claim`s are one item each (`ackAndPoll`).

Pause: `pause` moves the group's `ready` score to the pause's end (or
removes it), and `schedule` (via `placeReady`) never scores a paused group
before that end. So `claim` simply doesn't see a paused group: no tokens
spent, no per-claim check. `resume` puts it back at its first subgroup's
score and `wake`s.

The clock is the server's `TIME`, the only one all hosts share.
