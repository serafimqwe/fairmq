# Rate limits and pausing

How FairMQ keeps each group within an outside limit (a phone number's send
rate, a tenant's API quota): the per-group token bucket and changing it at
runtime, dividing one limit between several queues, sizing the burst, and
pausing a group or the whole queue while the service behind it is down.

## Per-group limits at runtime

The queue's rate (`ratePerSecond`, `burst`) is the default. A group can have
its own, stored in Valkey and read by every `claim`, without restarting a worker:

```ts
await queue.setGroupRate("phone-a", { ratePerSecond: 100, burst: 2 });
await queue.groupRate("phone-a"); // { ratePerSecond: 100, burst: 2 }
await queue.clearGroupRate("phone-a"); // back to the queue's default
```

When several queues draw from the same outside limit (campaign and conversation on the
same phone number), `splitBudget` divides the limit by weights and returns the rate and
burst of each slice already within both rules; `checkBudget` checks a
hand-picked split and throws `BudgetExceededError` if it does not add up:

```ts
const slices = splitBudget(
  [
    { name: "response", weight: 4 },
    { name: "campaign", weight: 3 },
  ],
  { limitPerSecond: 200, headroomPerSecond: 25 },
); // response 100/s (burst 2), campaign 75/s (burst 2)
for (const s of slices) await queues[s.name].setGroupRate(phone, s);
```

Example 7 is that loop: a phone number's limit comes from outside, is divided and
applied, and the phone number's throughput changes the next second.

## Sharing a limit between queues

[Example 6](../examples/06-split-campaign-and-replies.ts) splits a `campaign` queue from a `replies` queue that share one number's send budget. In a
single queue, rotation is between GROUPS (phone numbers); within the phone number, campaign and
conversation compete for the same bucket, and the 1,000 sends were ready before the
first reply. Separated, each queue has its own bucket PER PHONE NUMBER, and the
phone number's limit is divided between the two:

```
campaign per minute / 60 + replies per second            ≤ budget (e.g. 70)
… + campaign burst + reply burst                         ≤ Meta limit (e.g. 80)
```

The steady state fits in the budget; the worst second, with the bursts of both buckets,
fits in the limit. The example checks both before starting.

## Sizing the burst

The burst is the size of the bucket: how many tokens it holds while idle. The worker
waits for the next token with ms precision, but between the token existing and the
`claim` arriving a few ms pass (timer, `UNBLOCK`, round trip). The bucket
must hold what comes in during that interval plus the fraction left over from the
last `claim`; what does not fit is lost. Rule:
**`burst ≥ ceil(ratePerSecond × 0.01) + 1`**. Measured at the floor: 30/s
(burst 2), 80/s (2), 300/s (4) and 1,000/s (11) hit the rate exactly. With burst 1,
300/s ran at 194/s. `splitBudget` already returns the burst this way, and
`checkBudget` points out the slice below the floor in `slowSlices`.

## Pausing a group or the queue

The operator's brake and the base for a circuit breaker: when the service
behind a group is down, pause the group instead of letting each item spend
its attempts.

```ts
await queue.pause("phone-a", Date.now() + 60_000); // back on its own in a minute
await queue.pause("phone-b"); // until resume
await queue.resume("phone-b"); // true if it was paused

await queue.pauseAll(); // the whole queue, until resumeAll (or pauseAll(untilMs))
await queue.resumeAll();
```

- `claim` skips a paused group without spending its bucket's tokens; the
  other groups keep flowing. Items in flight finish normally and their
  leases are untouched; `add` still queues, and `get`/`list` show the items
  as `awaiting`.
- `untilMs` is epoch ms on Valkey's clock. The group comes back on its own
  then, and an idle worker wakes for it: no operator, no poll interval.
  `resume`, `resumeAll` and a pause whose `untilMs` already passed wake an
  idle worker at once.
- On resume, the group re-enters the rotation at its oldest due item, so
  the group that waited through the pause is served first.
- Pausing again replaces the end. `pauseAll` and a group's own pause are
  independent: `resumeAll` leaves paused groups paused.
- `oldestAwaitingMs` keeps counting a paused group's items: it is the
  queue's lag, and a pause is lag. `groupsWaiting` names those groups with
  `state: "paused"`.

The cost: `claim` reads one key per call for `pauseAll`, and scheduling a
group (an `add`, a retry, the next item of an ordered subgroup) reads its
pause, one O(1) lookup. `claim` never scans the paused groups.
