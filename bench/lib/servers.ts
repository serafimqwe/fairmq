/**
 * The servers a session can run against, one `servers/<name>.env` each: the image pinned by digest
 * and the binaries to run in it. compose.yml and bench.yml read the same files.
 */
import { readdirSync, readFileSync } from "node:fs";
import type { Redis } from "ioredis";
import { parseInfo } from "./metrics.js";

const SERVERS_DIR = new URL("../servers/", import.meta.url).pathname;

export const DEFAULT_SERVER = "valkey8";

export const SERVER_NAMES: ReadonlyArray<string> = readdirSync(SERVERS_DIR)
  .filter((f) => f.endsWith(".env"))
  .map((f) => f.slice(0, -".env".length))
  .sort();

export type Product = "valkey" | "redis";

export interface ServerSpec {
  name: string;
  image: string;
  product: Product;
  /** The version the running server must start with: `8` matches 8.1.13, `7.4` matches 7.4.12. */
  version: string;
  bin: string;
  cli: string;
  benchmark: string;
}

/** `KEY=VALUE` lines; `#` comments and blank lines skipped, no quoting (the files need none). */
export function parseEnvFile(text: string): Map<string, string> {
  const out = new Map<string, string>();
  for (const line of text.split("\n")) {
    const m = /^\s*([A-Z_][A-Z0-9_]*)=(.*)$/.exec(line);
    if (m) {
      out.set(m[1], m[2].trim());
    }
  }
  return out;
}

export function loadServer(name: string): ServerSpec {
  if (!SERVER_NAMES.includes(name)) {
    throw new Error(`unknown server "${name}"; one of: ${SERVER_NAMES.join(", ")}`);
  }
  const vars = parseEnvFile(readFileSync(`${SERVERS_DIR}${name}.env`, "utf8"));
  const read = (key: string) => {
    const value = vars.get(key);
    if (!value) {
      throw new Error(`servers/${name}.env has no ${key}`);
    }
    return value;
  };
  const product = read("BENCH_SERVER_PRODUCT");
  if (product !== "valkey" && product !== "redis") {
    throw new Error(`servers/${name}.env: BENCH_SERVER_PRODUCT must be valkey or redis`);
  }
  return {
    name: read("BENCH_SERVER"),
    image: read("BENCH_SERVER_IMAGE"),
    product,
    version: read("BENCH_SERVER_VERSION"),
    bin: read("BENCH_SERVER_BIN"),
    cli: read("BENCH_SERVER_CLI"),
    benchmark: read("BENCH_SERVER_BENCHMARK"),
  };
}

export function envFilePath(name: string): string {
  return `${SERVERS_DIR}${name}.env`;
}

/** Valkey also reports a `redis_version` (7.2.4, for clients), so `valkey_version` decides. */
export function identify(info: Map<string, string>): { product: Product; version: string | null } {
  const valkey = info.get("valkey_version");
  return valkey
    ? { product: "valkey", version: valkey }
    : { product: "redis", version: info.get("redis_version") ?? null };
}

/** Why the running server is not the one selected, or null when it is. */
export function serverMismatch(
  spec: ServerSpec,
  running: { product: Product; version: string | null },
): string | null {
  const v = running.version ?? "unknown";
  if (
    running.product === spec.product &&
    (v === spec.version || v.startsWith(`${spec.version}.`))
  ) {
    return null;
  }
  return `the server selected is ${spec.name} (${spec.product} ${spec.version}), but the one running is ${running.product} ${v}`;
}

/** What `env.json` records about the server: which one, and every setting the fairness rules fix. */
export interface ServerInfo {
  name: string;
  image: string;
  product: Product;
  version: string | null;
  maxmemory: string | null;
  maxmemoryPolicy: string | null;
  save: string | null;
  appendonly: string | null;
  hz: string | null;
  ioThreads: string | null;
  lazyfreeLazyUserFlush: string | null;
  modules: Array<string>;
}

/** The settings that must match for two servers' numbers to be compared. */
export const COMPARED_SETTINGS = [
  "maxmemory",
  "maxmemoryPolicy",
  "save",
  "appendonly",
  "hz",
  "ioThreads",
] as const;

export async function serverInfo(admin: Redis, spec: ServerSpec): Promise<ServerInfo> {
  const running = identify(parseInfo(await admin.info("server")));
  const config = async (name: string) =>
    ((await admin.config("GET", name)) as Array<string>)[1] ?? null;
  const modules = (await admin.call("MODULE", "LIST")) as Array<Array<string>>;
  return {
    name: spec.name,
    image: spec.image,
    product: running.product,
    version: running.version,
    maxmemory: await config("maxmemory"),
    maxmemoryPolicy: await config("maxmemory-policy"),
    save: await config("save"),
    appendonly: await config("appendonly"),
    hz: await config("hz"),
    ioThreads: await config("io-threads"),
    lazyfreeLazyUserFlush: await config("lazyfree-lazy-user-flush"),
    modules: modules.map((m) => String(m[m.indexOf("name") + 1])),
  };
}

/** The server an `env.json` ran on; sessions from before servers were selectable ran Valkey 8. */
export function serverOfEnv(env: { server?: { name?: string }; valkey?: unknown }): string | null {
  return env.server?.name ?? (env.valkey === undefined ? null : DEFAULT_SERVER);
}

export function displayName(info: Pick<ServerInfo, "product" | "version">): string {
  return `${info.product === "valkey" ? "Valkey" : "Redis"} ${info.version ?? "?"}`;
}
