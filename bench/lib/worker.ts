/**
 * A forked worker process: loads the driver named by `BENCH_DRIVER`, runs the shared handler and
 * streams each item's timings back to the orchestrator.
 */
import { setTimeout as sleep } from "node:timers/promises";
import { loadDriver } from "../drivers/index.js";
import type { HandledItem, RunningWorker } from "../drivers/types.js";
import type { ItemRecord } from "./metrics.js";
import { now } from "./workload.js";
import type { ParentMessage, ChildMessage } from "./procs.js";

const driver = await loadDriver(process.env.BENCH_DRIVER ?? "");

let records: Array<ItemRecord> = [];
let running: RunningWorker | null = null;
let cpuAtStart = process.cpuUsage();

function send(message: ChildMessage): void {
  process.send?.(message);
}

function flush(): void {
  if (records.length > 0) {
    send({ type: "records", records });
    records = [];
  }
}

const flushTimer = setInterval(flush, 100);

process.on("message", (message: ParentMessage) => {
  void handle(message).catch((error: unknown) => {
    console.error(error);
    process.exit(1);
  });
});

async function handle(message: ParentMessage): Promise<void> {
  switch (message.type) {
    case "start": {
      const { workMs } = message;
      cpuAtStart = process.cpuUsage();
      running = await driver.work(message.config, async (item: HandledItem) => {
        const startedAt = now();
        if (workMs > 0) {
          await sleep(workMs);
        }
        records.push([item.group, item.sub, item.seq, item.dueAt, startedAt, now()]);
      });
      send({ type: "started" });
      return;
    }
    case "stop": {
      await running?.stop();
      running = null;
      const cpu = process.cpuUsage(cpuAtStart);
      flush();
      send({ type: "stopped", cpuMs: (cpu.user + cpu.system) / 1000 });
      return;
    }
    case "exit": {
      clearInterval(flushTimer);
      process.exit(0);
    }
  }
}

send({ type: "ready" });
