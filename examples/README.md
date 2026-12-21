# Examples

Runnable examples, each one demonstrating a single behavior of FairMQ. The
guides they illustrate are listed in the [README](../README.md#documentation).

Each one runs on its own against a Valkey/Redis (`REDIS_URL`, default
`redis://localhost:6379`) and prints what it demonstrates:

```bash
docker run -d --rm -p 6379:6379 valkey/valkey:8-alpine
pnpm example examples/04-batching.ts
```

| Example                            | What it shows                                                                                         | Output of one run                                                                                                                                           |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `01-fair-groups.ts`                | A customer with 1,000 items does not hold back the one that arrives with 5                            | the 5 come out at positions 2, 4, 6, 8 and 10 of 1,005; in FIFO they would be the last                                                                      |
| `02-ordered-subgroups.ts`          | 50 conversations in parallel, each in arrival order                                                   | 1,000 messages, 16 in parallel, 0 conversations out of order                                                                                                |
| `03-rate-per-group.ts`             | Quota of 20/s per phone number, applied in `claim`                                                    | ~20 per second per phone number after the burst; 200 sends in ~4 s                                                                                          |
| `04-batching.ts`                   | Batched receipts with `createMicroBatcher`: one write per batch, retry per item                       | 2,000 receipts, 41 round trips to the database (20 batches of up to 100 + the `failed` ones, one by one)                                                    |
| `05-defer-and-steps.ts`            | `GroupedDefer`: `Retry-After` without spending an attempt, and a sequence that keeps its step         | three bubbles with a 0.5 s pause and a 429 in the middle, without resending anything                                                                        |
| `06-split-campaign-and-replies.ts` | Campaign and conversation in separate queues, each with its own slice of the phone number's limit     | single queue: the reply waits ~26 s behind 1,000 templates; two queues (30/s + 40/s): reply p50 164 ms, campaign at 30/s, phone number peak 75/s (limit 80) |
| `07-dynamic-number-limits.ts`      | Each phone number's limit changes while the queue runs: `splitBudget` divides, `setGroupRate` applies | phone-a goes up from 80 to 200/s at second 5 and goes from 70 to 175/s the next second; phone-b drops from 200 to 20/s at second 10 and goes to ~16/s       |

Example 6's design, and the budget rule it checks, is explained in
[Sharing a limit between queues](../docs/rate-limits.md#sharing-a-limit-between-queues);
example 7 in [Per-group limits at runtime](../docs/rate-limits.md#per-group-limits-at-runtime).

## Batching delivery receipts

The batch in example 4 is the pattern for delivery receipts: the handler hands the
item to the batch and waits for ITS outcome. The common case is written in a single round trip;
what has its own rule goes back to the handler and takes the one-by-one path.
If the batch write fails, each item fails with it and goes back to the queue with
its own retry.
