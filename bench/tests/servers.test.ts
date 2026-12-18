import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import type { SessionEnv } from "../lib/env.js";
import {
  DEFAULT_SERVER,
  identify,
  loadServer,
  parseEnvFile,
  SERVER_NAMES,
  serverMismatch,
  serverOfEnv,
} from "../lib/servers.js";
import type { ServerInfo } from "../lib/servers.js";
import type { SupportedResult } from "../lib/session.js";
import { serversMarkdown } from "../lib/summary.js";

const read = (file: string) => readFileSync(new URL(file, import.meta.url), "utf8");

function run(throughput: number): SupportedResult {
  return {
    schema: 1,
    workload: "drain-ordered",
    title: "ordered drain",
    driver: "fairqueue",
    driverVersion: "0.0.0",
    round: 1,
    position: 0,
    scale: 1,
    supported: true,
    complete: true,
    workers: { processes: 1, concurrency: 1, workMs: 1, pinned: false },
    produced: 10,
    items: 10,
    seconds: 1,
    wallSeconds: 1,
    throughput,
    addsPerSecond: null,
    valkey: {
      cpuMs: 1,
      netBytes: 1,
      commands: 1,
      calls: {},
      cpuMsPer1k: null,
      commandsPerItem: null,
      scriptsPerItem: null,
      netBytesPerItem: null,
      cpuMsPerSecond: 1,
      commandsPerSecond: 1,
      netBytesPerSecond: 1,
    },
    client: { cpuMs: 1, cpuMsPer1k: null, cpuMsPerSecond: 1 },
    latencyMs: null,
    earlyStarts: { count: 0, maxMs: 0 },
    orderViolations: 0,
  };
}

describe("bench servers", () => {
  it("knows Valkey 8, Redis 7.4 and Redis 8, each pinned by digest", () => {
    expect(SERVER_NAMES).toEqual(["redis7", "redis8", "valkey8"]);
    for (const name of SERVER_NAMES) {
      const spec = loadServer(name);
      expect(spec.name).toBe(name);
      expect(spec.image).toMatch(/^[\w./-]+:[\w.-]+@sha256:[0-9a-f]{64}$/);
      expect(spec.benchmark).toBe(`${spec.product}-benchmark`);
    }
    expect(() => loadServer("redis6")).toThrow('unknown server "redis6"');
  });

  it("defaults compose.yml to Valkey 8's image and binaries", () => {
    const compose = read("../compose.yml");
    for (const [key, value] of parseEnvFile(read(`../servers/${DEFAULT_SERVER}.env`))) {
      if (key !== "BENCH_SERVER_PRODUCT" && key !== "BENCH_SERVER_VERSION") {
        expect(compose).toContain(`\${${key}:-${value}}`);
      }
    }
  });

  it("tells Valkey from Redis, though Valkey also reports a redis_version", () => {
    const valkey = identify(
      new Map([
        ["redis_version", "7.2.4"],
        ["valkey_version", "8.1.13"],
      ]),
    );
    expect(valkey).toEqual({ product: "valkey", version: "8.1.13" });
    const redis = identify(new Map([["redis_version", "7.4.12"]]));
    expect(redis).toEqual({ product: "redis", version: "7.4.12" });

    expect(serverMismatch(loadServer("valkey8"), valkey)).toBeNull();
    expect(serverMismatch(loadServer("redis7"), redis)).toBeNull();
    expect(serverMismatch(loadServer("redis8"), redis)).toContain(
      "the one running is redis 7.4.12",
    );
    expect(serverMismatch(loadServer("redis7"), valkey)).toContain("valkey 8.1.13");
    expect(serverMismatch(loadServer("redis7"), { product: "redis", version: "7.40.1" })).not.toBe(
      null,
    );
  });

  it("reads a session from before servers were selectable as Valkey 8", () => {
    expect(serverOfEnv({ valkey: { version: "8.1.13" } })).toBe("valkey8");
    expect(serverOfEnv({ server: { name: "redis7" } })).toBe("redis7");
    expect(serverOfEnv({})).toBeNull();
  });

  it("puts the servers side by side per workload and driver, and flags different settings", () => {
    const settings: ServerInfo = {
      name: "",
      image: "img@sha256:0",
      product: "redis",
      version: "7.4.12",
      maxmemory: "4294967296",
      maxmemoryPolicy: "noeviction",
      save: "",
      appendonly: "no",
      hz: "10",
      ioThreads: "1",
      lazyfreeLazyUserFlush: "no",
      modules: [],
    };
    const env = (server: Partial<ServerInfo>) =>
      ({ server: { ...settings, ...server }, calibration: { status: "skipped" } }) as SessionEnv;
    const sessions = [
      {
        server: "valkey8",
        env: env({ product: "valkey", version: "8.1.13" }),
        results: [run(100)],
      },
      { server: "redis7", env: env({}), results: [run(80)] },
      { server: "redis8", env: env({ version: "8.12.2", hz: "100" }), results: [] },
    ];
    const md = serversMarkdown(sessions);
    expect(md).toContain("| valkey8 | Valkey 8.1.13 | `img@sha256:0` | skipped |");
    expect(md).toContain("| Driver | Metric | valkey8 | redis7 | redis8 |");
    expect(md).toContain("| fairqueue | items/s | 100 | 80 | — |");
    expect(md).toContain("| fairqueue | correctness | ok | ok | — |");
    expect(md).toContain("⚠ **The servers' settings differ**");
    expect(md).toContain("- hz: valkey8 `10`, redis7 `10`, redis8 `100`");

    sessions[2].env = env({ version: "8.12.2" });
    expect(serversMarkdown(sessions)).toContain("Same settings on every server: maxmemory");
  });
});
