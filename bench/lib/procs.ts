/** The orchestrator's side of a forked worker process, and the messages they exchange. */
import { fork } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import type { WorkerConfig } from "../drivers/types.js";
import type { ItemRecord } from "./metrics.js";
import { pin } from "./pinning.js";

export type ParentMessage =
  | { type: "start"; config: WorkerConfig; workMs: number }
  | { type: "stop" }
  | { type: "exit" };

export type ChildMessage =
  | { type: "ready" }
  | { type: "started" }
  | { type: "records"; records: Array<ItemRecord> }
  | { type: "stopped"; cpuMs: number };

export interface WorkerProcess {
  /** Items reported since the last `start`. */
  readonly records: Array<ItemRecord>;
  /** Whether the process was pinned to `BENCH_WORKER_CPUS`. */
  readonly pinned: boolean;
  start(config: WorkerConfig, workMs: number): Promise<void>;
  /** Waits for the items in flight; resolves with the process's CPU time since `start`. */
  stop(): Promise<{ cpuMs: number }>;
  exit(): Promise<void>;
}

const WORKER_ENTRY = new URL("./worker.ts", import.meta.url).pathname;

export async function spawnWorker(driver: string, cpus?: string): Promise<WorkerProcess> {
  const child = fork(WORKER_ENTRY, {
    execArgv: ["--import", "tsx"],
    env: { ...process.env, BENCH_DRIVER: driver },
  });
  const pinned = cpus !== undefined && child.pid !== undefined && pin(child.pid, cpus);
  const records: Array<ItemRecord> = [];
  const waiting = new Map<ChildMessage["type"], (message: ChildMessage) => void>();
  const next = <T extends ChildMessage["type"]>(type: T) =>
    new Promise<Extract<ChildMessage, { type: T }>>((resolve, reject) => {
      waiting.set(type, (message) => resolve(message as Extract<ChildMessage, { type: T }>));
      child.once("exit", (code) => reject(new Error(`worker exited with ${code} before ${type}`)));
    });
  child.on("message", (message: ChildMessage) => {
    if (message.type === "records") {
      for (const r of message.records) {
        records.push(r);
      }
      return;
    }
    waiting.get(message.type)?.(message);
    waiting.delete(message.type);
  });

  await next("ready");
  const send = (message: ParentMessage) => child.send(message);
  return {
    records,
    pinned,
    async start(config, workMs) {
      records.length = 0;
      const started = next("started");
      send({ type: "start", config, workMs });
      await started;
    },
    async stop() {
      const stopped = next("stopped");
      send({ type: "stop" });
      return { cpuMs: (await stopped).cpuMs };
    },
    exit: () => exitChild(child, send),
  };
}

function exitChild(child: ChildProcess, send: (message: ParentMessage) => void): Promise<void> {
  if (child.exitCode !== null) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    child.once("exit", () => resolve());
    send({ type: "exit" });
  });
}
