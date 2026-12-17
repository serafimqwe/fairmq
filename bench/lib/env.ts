/**
 * The session's `env.json`: what produced the numbers. `bench/env/check.sh`, when present, describes
 * the machine; otherwise the harness records what it can see from here.
 */
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import os from "node:os";
import type { Redis } from "ioredis";
import type { Calibration } from "./calibration.js";
import { parseInfo } from "./metrics.js";
import type { Pinning } from "./pinning.js";

const CHECK_SCRIPT = new URL("../env/check.sh", import.meta.url).pathname;

function run(command: string, args: Array<string>): string | null {
  try {
    return execFileSync(command, args, {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    }).trim();
  } catch {
    return null;
  }
}

export interface GitInfo {
  sha: string;
  short: string;
  dirty: boolean | null;
}

/** `BENCH_GIT_SHA` stands in where git can't run, e.g. inside the compose container. */
export function gitInfo(): GitInfo {
  const sha = run("git", ["rev-parse", "HEAD"]) ?? (process.env.BENCH_GIT_SHA || "unknown");
  const status = run("git", ["status", "--porcelain", "--untracked-files=no"]);
  return { sha, short: sha.slice(0, 7), dirty: status === null ? null : status !== "" };
}

function readFile(path: string): string | null {
  try {
    return readFileSync(path, "utf8").trim();
  } catch {
    return null;
  }
}

export type Json = string | number | boolean | null | Array<Json> | { [key: string]: Json };

export interface BestEffortMachine {
  source: "best-effort";
  platform: string;
  arch: string;
  kernel: string;
  cpuModel: string | null;
  cores: number;
  /** After pinning: the cores this process may run on. */
  usableCores: number;
  memoryBytes: number;
  governor: string | null;
  docker: string | null;
  hostname: string;
}

/** `check.sh`'s output, kept as it printed it (JSON when it parses). */
export interface CheckedMachine {
  source: "check.sh";
  report: Json;
}

export interface ValkeyInfo {
  version: string | null;
  maxmemory: string | null;
  maxmemoryPolicy: string | null;
  save: string | null;
  appendonly: string | null;
}

export interface SessionArgs {
  rounds: number;
  scale: number;
  /** `--full`: the methodology's item counts instead of the laptop-sized ones. */
  full: boolean;
  workloads: Array<string>;
  url: string;
  /** `--sweep-workers`: the process counts tried, in order; null for a regular session. */
  sweepWorkers: Array<number> | null;
}

/** The best-effort record when there is no `check.sh`. */
export function machine(): BestEffortMachine {
  const cpus = os.cpus();
  return {
    source: "best-effort",
    platform: process.platform,
    arch: process.arch,
    kernel: os.release(),
    cpuModel: cpus[0]?.model ?? null,
    cores: cpus.length,
    usableCores: os.availableParallelism(),
    memoryBytes: os.totalmem(),
    governor: readFile("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
    docker: run("docker", ["version", "--format", "{{.Server.Version}}"]),
    hostname: os.hostname(),
  };
}

function machineFromCheck(): CheckedMachine | null {
  if (!existsSync(CHECK_SCRIPT)) {
    return null;
  }
  const out = run("sh", [CHECK_SCRIPT]);
  if (out === null) {
    return null;
  }
  try {
    return { source: "check.sh", report: JSON.parse(out) as Json };
  } catch {
    return { source: "check.sh", report: out };
  }
}

export async function valkeyInfo(admin: Redis): Promise<ValkeyInfo> {
  const server = parseInfo(await admin.info("server"));
  const config = async (name: string) =>
    ((await admin.config("GET", name)) as Array<string>)[1] ?? null;
  return {
    version: server.get("valkey_version") ?? server.get("redis_version") ?? null,
    maxmemory: await config("maxmemory"),
    maxmemoryPolicy: await config("maxmemory-policy"),
    save: await config("save"),
    appendonly: await config("appendonly"),
  };
}

export interface SessionEnv {
  startedAt: string;
  git: GitInfo;
  node: string;
  machine: BestEffortMachine | CheckedMachine;
  valkey: ValkeyInfo;
  pinning: Pinning;
  drivers: Record<string, string>;
  /** `valkey-benchmark` on this machine before the first workload; see `lib/calibration.ts`. */
  calibration: Calibration;
  args: SessionArgs;
}

export async function sessionEnv(opts: {
  admin: Redis;
  git: GitInfo;
  pinning: Pinning;
  drivers: Record<string, string>;
  calibration: Calibration;
  args: SessionArgs;
}): Promise<SessionEnv> {
  return {
    startedAt: new Date().toISOString(),
    git: opts.git,
    node: process.version,
    machine: machineFromCheck() ?? machine(),
    valkey: await valkeyInfo(opts.admin),
    pinning: opts.pinning,
    drivers: opts.drivers,
    calibration: opts.calibration,
    args: opts.args,
  };
}
