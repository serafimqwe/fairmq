/**
 * Runs one session per server, in sequence, each in `<out>/<server>/`, then writes `<out>/summary.md`
 * with the servers side by side. Every other option goes to `run.ts` as is. See README.md, "Servers".
 *   pnpm bench:servers [--servers valkey8,redis7,redis8] [--out dir] [--compose] [run.ts options]
 *   pnpm bench:servers --combine <dir>   (only the summary, from sessions already there)
 */
import { spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { gitInfo } from "./lib/env.js";
import type { SessionEnv } from "./lib/env.js";
import { envFilePath, loadServer, SERVER_NAMES } from "./lib/servers.js";
import { RESULT_SCHEMA } from "./lib/session.js";
import type { RunResult } from "./lib/session.js";
import { serversMarkdown } from "./lib/summary.js";
import type { ServerSession } from "./lib/summary.js";

const BENCH_DIR = new URL(".", import.meta.url).pathname;
const REPO_DIR = path.resolve(BENCH_DIR, "..");
const COMPOSE_FILE = path.join(BENCH_DIR, "compose.yml");
const callerDir = process.env.INIT_CWD ?? process.cwd();

const OWN_VALUES = new Set(["--servers", "--out", "--combine"]);
const own: Record<string, string> = {};
let inCompose = false;
const passthrough: Array<string> = [];
const argv = process.argv.slice(2);
for (let i = 0; i < argv.length; i++) {
  const [flag, inline] = argv[i].split(/=(.*)/s, 2);
  if (OWN_VALUES.has(flag)) {
    own[flag.slice(2)] = inline ?? argv[++i];
  } else if (flag === "--compose") {
    inCompose = true;
  } else if (argv[i] !== "--") {
    passthrough.push(argv[i]);
  }
}

if (own.combine !== undefined) {
  const dir = path.resolve(callerDir, own.combine);
  const servers = SERVER_NAMES.filter((s) => existsSync(path.join(dir, s, "env.json")));
  writeSummary(dir, servers);
  process.exit(0);
}

const servers = (own.servers ?? SERVER_NAMES.join(",")).split(",").filter((s) => s !== "");
servers.forEach(loadServer);
const git = gitInfo();
const outDir = own.out
  ? path.resolve(callerDir, own.out)
  : freshDir(
      path.join(BENCH_DIR, "results"),
      `${new Date().toISOString().slice(0, 10)}-${git.short}${git.dirty ? "-dirty" : ""}-servers`,
    );
if (inCompose && path.relative(REPO_DIR, outDir).startsWith("..")) {
  throw new Error(`--compose writes through the repo's mount, so --out must be inside ${REPO_DIR}`);
}

const failed: Array<string> = [];
for (const server of servers) {
  console.log(`\n=== ${server} → ${path.join(outDir, server)}`);
  const compose = (args: Array<string>) =>
    spawnSync(
      "docker",
      ["compose", "--env-file", envFilePath(server), "-f", COMPOSE_FILE, ...args],
      {
        stdio: "inherit",
        env: { ...process.env, BENCH_GIT_SHA: process.env.BENCH_GIT_SHA || git.sha },
      },
    ).status;
  try {
    const status = inCompose
      ? compose(["run", "--rm", "bench", ...sessionArgs(server, path.relative(REPO_DIR, outDir))])
      : startServer(compose) && runOnHost(server);
    if (status !== 0) {
      failed.push(server);
    }
  } finally {
    // With the profile, so the exited `calibrate` container goes too.
    compose(["--profile", "bench", "down"]);
  }
}

writeSummary(outDir, servers);
if (failed.length > 0) {
  console.error(`sessions that failed: ${failed.join(", ")}`);
  process.exit(1);
}

function sessionArgs(server: string, out: string): Array<string> {
  return ["--server", server, "--out", path.join(out, server), ...passthrough];
}

function startServer(compose: (args: Array<string>) => number | null): boolean {
  return compose(["up", "-d", "--wait", "server"]) === 0;
}

function runOnHost(server: string): number | null {
  return spawnSync(
    process.execPath,
    ["--import", "tsx", path.join(BENCH_DIR, "run.ts"), ...sessionArgs(server, outDir)],
    { stdio: "inherit", cwd: BENCH_DIR, env: { ...process.env, BENCH_SERVER: server } },
  ).status;
}

function writeSummary(dir: string, names: ReadonlyArray<string>): void {
  const sessions: Array<ServerSession> = names.map((server) => loadSession(dir, server));
  const md = `# Servers ${path.basename(dir)}\n\n${serversMarkdown(sessions)}\n`;
  writeFileSync(path.join(dir, "summary.md"), md);
  console.log(`\n${md}\nsummary → ${path.join(dir, "summary.md")}`);
}

function loadSession(dir: string, server: string): ServerSession {
  const envFile = path.join(dir, server, "env.json");
  const runsDir = path.join(dir, server, "runs");
  const results = existsSync(runsDir)
    ? readdirSync(runsDir)
        .filter((f) => f.endsWith(".json"))
        .sort()
        .map((f) => read<RunResult>(path.join(runsDir, f)))
        .filter((r) => r.schema === RESULT_SCHEMA)
    : [];
  return { server, env: existsSync(envFile) ? read<SessionEnv>(envFile) : null, results };
}

function read<T>(file: string): T {
  return JSON.parse(readFileSync(file, "utf8")) as T;
}

function freshDir(parent: string, name: string): string {
  let dir = path.join(parent, name);
  for (let n = 2; existsSync(dir); n++) {
    dir = path.join(parent, `${name}-${n}`);
  }
  return dir;
}
