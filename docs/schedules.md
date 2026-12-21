# Schedules (repeated items)

A schedule adds an item on every window of a rule: a cron rule, or a fixed
interval in ms.

```ts
await queue.schedule("daily-report", {
  every: { cron: "0 9 * * *", tz: "America/Sao_Paulo" }, // or { ms: 300_000 }
  item: { group: "reports", payload: "{}" }, // sub defaults to "schedule:daily-report"
});
await queue.listSchedules(); // [{ key, every, nextRunAt, lastRunAt }]
await queue.unschedule("daily-report"); // true if it existed
```

- **No extra process.** Each schedule keeps one item queued for its next
  window, and the worker loop already wakes on time. The worker that claims
  the run computes the window after it and, before the handler runs, fires
  this window and queues the next one in one script, checked against the
  schedule's pending window. Two workers can't fire the same window, not
  even after the earlier run finished.
- **The run is an item like any other**: id `<key>:<run time>` (keep the
  handler idempotent by `item.id`), `item.schedule` is the key, and it
  follows its group's rotation, rate limit, pause, retries and dead
  letters. A run that fails or is dropped doesn't stop the schedule.
- **Missed windows fire once.** With every worker down, or the group paused,
  across several windows, the run that was pending fires once on recovery and
  the next window is the first one after that. An `ms` schedule keeps its phase.
- **Calling `schedule` again** with the same key and rule keeps the pending
  run, so a service can call it on every start; a new payload, group or sub
  replaces the pending run's item. Another rule replaces the pending run.
  `unschedule` removes the pending run; a run already started finishes.
- **Cron** needs the optional peer dependency
  [`cron-parser`](https://www.npmjs.com/package/cron-parser) (`pnpm add
  cron-parser@5`), loaded only when a schedule uses `cron`; `{ ms }` needs
  nothing. It is loaded with a dynamic `import()`: if you bundle your
  service (esbuild, webpack) without installing it, mark it external.
  `tz` is an IANA time zone, `UTC` by default. Across a daylight saving
  change, a time that doesn't exist that day fires an hour later, and
  a time that happens twice fires once. A 6-field rule has seconds.
- **Each schedule gets a subgroup of its own** by default,
  `schedule:<key>`. A pending run sits in its subgroup until its time: in an
  ordered queue it would hold back the items queued behind it. Pass
  `item.sub` only to put runs in a subgroup on purpose, e.g. to order them
  with other work.
- A consumer that claims with `queue.claim` instead of `startGroupedWorker`
  calls `queue.startScheduledRun(item)` before the handler and skips the item
  unless it returns `run`; without that, the schedule stops after this run.

The cost: one hash per schedule and its entry in one zset, two fields on each run; `claim` reads one
more field per item. Nothing scans the schedules except `listSchedules`.
