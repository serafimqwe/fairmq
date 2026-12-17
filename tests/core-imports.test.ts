import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

const SRC = new URL("../src/", import.meta.url);
const IMPORT = /^\s*(?:import|export)\s[^;]*?from\s+"([^"]+)"/gm;

/** Every bare specifier `entry` reaches through its relative imports, type-only ones included. */
function externalImports(entry: string): Set<string> {
  const seen = new Set<string>();
  const external = new Set<string>();
  const visit = (file: string) => {
    if (seen.has(file)) {
      return;
    }
    seen.add(file);
    const source = readFileSync(new URL(file, SRC), "utf8");
    for (const [, specifier = ""] of source.matchAll(IMPORT)) {
      if (specifier.startsWith("./")) {
        visit(specifier.slice(2).replace(/\.js$/, ".ts"));
      } else {
        external.add(specifier);
      }
    }
  };
  visit(entry);
  return external;
}

describe("package entry points", () => {
  it("keeps the core entry free of anything but ioredis and node built-ins", () => {
    const external = [...externalImports("index.ts")];
    expect(external.length).toBeGreaterThan(0);
    expect(external.filter((s) => s !== "ioredis" && !s.startsWith("node:"))).toEqual([]);
  });

  it("imports @opentelemetry/api only from the otel entry, as an optional peer", () => {
    expect(externalImports("otel.ts")).toContain("@opentelemetry/api");
    const pkg = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
    expect(pkg.peerDependencies["@opentelemetry/api"]).toBeDefined();
    expect(pkg.peerDependenciesMeta["@opentelemetry/api"]).toEqual({ optional: true });
    expect(pkg.dependencies?.["@opentelemetry/api"]).toBeUndefined();
    expect(pkg.exports["./otel"]).toEqual({ types: "./dist/otel.d.ts", default: "./dist/otel.js" });
  });
});
