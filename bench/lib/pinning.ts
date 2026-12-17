/**
 * Pins processes to cores with `taskset` (Linux). Elsewhere, e.g. macOS, pinning is skipped and the
 * session records that it was not applied: the numbers are still valid, only noisier.
 */
import { execFileSync } from "node:child_process";

/** Which cores each role was given, from the environment (`bench/compose.yml` sets them). */
export interface Pinning {
  valkey: string | null;
  workers: string | null;
  orchestrator: string | null;
  /** Whether `taskset` pinned the orchestrator and every worker process to their cores. */
  applied: { orchestrator: boolean; workers: boolean };
}

export function pinningFromEnv(env: NodeJS.ProcessEnv = process.env): Pinning {
  return {
    valkey: env.BENCH_VALKEY_CPUS || null,
    workers: env.BENCH_WORKER_CPUS || null,
    orchestrator: env.BENCH_ORCHESTRATOR_CPUS || null,
    applied: { orchestrator: false, workers: false },
  };
}

/** Returns whether the process (all its threads) now runs only on `cpus`. */
export function pin(pid: number, cpus: string): boolean {
  if (process.platform !== "linux") {
    return false;
  }
  try {
    execFileSync("taskset", ["--all-tasks", "--cpu-list", "--pid", cpus, String(pid)], {
      stdio: "ignore",
    });
    return true;
  } catch {
    return false;
  }
}
