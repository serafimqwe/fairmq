/**
 * Runs a benchmark session: every driver on every workload, in interleaved rounds, and writes
 * `results/<date>-<sha>/` (env.json, one JSON per run, summary.md). See README.md.
 *   pnpm bench [--drivers a,b] [--workloads a,b] [--rounds 5] [--scale 1] [--out dir]
 */
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { parseArgs } from "node:util";
import { Redis } from "ioredis";
import { DRIVERS, loadDriver } from "./drivers/index.js";
import { gitInfo, sessionEnv } from "./lib/env.js";
import { pin, pinningFromEnv } from "./lib/pinning.js";
import { runSession } from "./lib/session.js";
import type { RunResult } from "./lib/session.js";
import { summaryMarkdown } from "./lib/summary.js";
import { loadWorkloads } from "./lib/workload.js";

const { values } = parseArgs({
  options: {
    drivers: { type: "string", default: Object.keys(DRIVERS).join(",") },
    workloads: { type: "string" },
    rounds: { type: "string", default: "5" },
    scale: { type: "string", default: "1" },
    out: { type: "string" },
    url: { type: "string", default: process.env.REDIS_URL ?? "redis://127.0.0.1:6390" },
  },
});

const list = (s: string | undefined) => (s ?? "").split(",").filter((x) => x !== "");
const rounds = Number(values.rounds);
const scale = Number(values.scale);
if (!(Number.isInteger(rounds) && rounds > 0 && scale > 0)) {
  throw new Error("--rounds must be a positive integer and --scale a positive number");
}

const allWorkloads = loadWorkloads();
const only = list(values.workloads);
const unknown = only.filter((k) => !allWorkloads.some((w) => w.key === k));
if (unknown.length > 0) {
  throw new Error(`unknown workloads: ${unknown.join(", ")}`);
}
const workloads = only.length > 0 ? allWorkloads.filter((w) => only.includes(w.key)) : allWorkloads;
const drivers = await Promise.all(list(values.drivers).map(loadDriver));

const git = gitInfo();
// pnpm runs the script from bench/; a relative --out means the caller's directory.
const callerDir = process.env.INIT_CWD ?? process.cwd();
const outDir = values.out
  ? path.resolve(callerDir, values.out)
  : freshDir(
      new URL("./results/", import.meta.url).pathname,
      `${new Date().toISOString().slice(0, 10)}-${git.short}${git.dirty ? "-dirty" : ""}`,
    );
mkdirSync(path.join(outDir, "runs"), { recursive: true });

const pinning = pinningFromEnv();
if (pinning.orchestrator) {
  pinning.applied.orchestrator = pin(process.pid, pinning.orchestrator);
}

const admin = new Redis(values.url);
const policy = (await admin.config("GET", "maxmemory-policy")) as Array<string>;
if (policy[1] !== "noeviction") {
  throw new Error(`Valkey maxmemory-policy is ${policy[1]}; the benchmark needs noeviction`);
}
const env = await sessionEnv({
  admin,
  git,
  pinning,
  drivers: Object.fromEntries(drivers.map((d) => [d.name, d.version])),
  args: { rounds, scale, workloads: workloads.map((w) => w.key), url: values.url },
});
const writeEnv = () => writeFileSync(path.join(outDir, "env.json"), json(env));
writeEnv();
console.log(`session → ${outDir}`);

const results = await runSession({
  drivers,
  workloads,
  rounds,
  ctx: { url: values.url, admin, scale, workerCpus: pinning.workers ?? undefined },
  onResult: (result) => {
    if (result.supported) {
      pinning.applied.workers = result.workers.pinned;
    }
    const file = `${result.workload}.${result.driver}.r${result.round}.json`;
    writeFileSync(path.join(outDir, "runs", file), json(result));
    console.log(line(result));
  },
});
writeEnv();

const summary = summaryMarkdown(results);
writeFileSync(path.join(outDir, "summary.md"), `# Session ${path.basename(outDir)}\n${summary}\n`);
console.log(summary);
admin.disconnect();
process.exit(0);

function json(value: unknown): string {
  return `${JSON.stringify(value, null, 2)}\n`;
}

function freshDir(parent: string, name: string): string {
  let dir = path.join(parent, name);
  for (let n = 2; existsSync(dir); n++) {
    dir = path.join(parent, `${name}-${n}`);
  }
  return dir;
}

function line(r: RunResult): string {
  const head = `[${r.workload}] ${r.driver} round ${r.round}`;
  if (!r.supported) {
    return `${head}: not supported (missing ${r.missing.join(", ")})`;
  }
  const parts = [
    `${r.items} items in ${r.seconds}s`,
    `${r.throughput}/s`,
    `Valkey ${r.valkey.cpuMsPer1k ?? "-"} ms CPU/1k, ${r.valkey.commandsPerItem ?? "-"} cmd/item`,
    `client ${r.client.cpuMsPer1k ?? "-"} ms CPU/1k`,
    `p99 ${r.latencyMs?.p99 ?? "-"} ms`,
  ];
  if (r.orderViolations !== undefined) {
    parts.push(`${r.orderViolations} out of order`);
  }
  if (r.rate) {
    parts.push(`rate ${r.rate.avg}/s (max in 1 s ${r.rate.maxIn1s})`);
  }
  if (r.items === 0) {
    parts.push(`${r.valkey.commandsPerSecond} cmd/s, ${r.valkey.cpuMsPerSecond} ms CPU/s`);
  }
  return `${head}: ${parts.join(", ")}${r.complete ? "" : " (INCOMPLETE)"}`;
}
