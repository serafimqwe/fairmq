/** The open-loop producer: items go out on a fixed schedule, whatever the queue's speed. */
import { setTimeout as sleep } from "node:timers/promises";
import type { BenchItem, Producer } from "../drivers/types.js";
import { now } from "./workload.js";

export interface OpenLoop {
  ratePerSecond: number;
  durationMs: number;
  /** Item `k`, due at its scheduled time: latency is measured from there (coordinated omission). */
  item: (k: number, scheduledAt: number) => BenchItem;
  /** The schedule's time zero, in epoch ms; defaults to the call. */
  startAt?: number;
  /** The longest sleep between two checks of the schedule. */
  tickMs?: number;
}

export interface OpenLoopResult {
  produced: number;
  /** The longest time between an item's scheduled time and the call that sent it. */
  maxLagMs: number;
}

/**
 * Sends every item due so far, then sleeps until the next one is due. It never waits for an add
 * to finish before sending the next ones, so a slow queue delays the items, not the schedule.
 */
export async function feedOpenLoop(producer: Producer, loop: OpenLoop): Promise<OpenLoopResult> {
  const startAt = loop.startAt ?? now();
  const total = Math.floor((loop.ratePerSecond * loop.durationMs) / 1000);
  const interval = 1000 / loop.ratePerSecond;
  const tickMs = loop.tickMs ?? 5;
  const scheduledAt = (k: number) => Math.round((startAt + k * interval) * 1000) / 1000;
  const inFlight: Array<Promise<void>> = [];
  let next = 0;
  let maxLagMs = 0;
  while (next < total) {
    const t = now();
    const due = Math.min(total, Math.floor((t - startAt) / interval) + 1);
    if (due > next) {
      maxLagMs = Math.max(maxLagMs, t - scheduledAt(next));
      const items: Array<BenchItem> = [];
      for (; next < due; next++) {
        items.push(loop.item(next, scheduledAt(next)));
      }
      const sent = producer.produce(items);
      // Rejections surface in the `Promise.all` below; until then they must not crash the process.
      sent.catch(() => undefined);
      inFlight.push(sent);
    }
    if (next < total) {
      await sleep(Math.max(0, Math.min(tickMs, scheduledAt(next) - now())));
    }
  }
  await Promise.all(inFlight);
  return { produced: total, maxLagMs: Math.round(maxLagMs * 1000) / 1000 };
}
