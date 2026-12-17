/**
 * `pnpm lua` writes `src/generated/scripts.ts`; `--check` fails if it is stale; `--emit <dir>`
 * writes each assembled script for selene, which can't follow `@include`.
 */
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { buildAll, renderModule } from "./lua.js";
import type { BuiltScript } from "./lua.js";

const LUA_DIR = new URL("../src/lua/", import.meta.url).pathname;
const OUT = new URL("../src/generated/scripts.ts", import.meta.url);

// A script includes all of `lib/` and uses part of it: mark every lib local read so selene doesn't flag it.
function forSelene(script: BuiltScript): string {
  const libEnd = script.lua.indexOf(`-- [${script.name}]`);
  const lib = script.lua.slice(0, libEnd);
  const names = [...lib.matchAll(/^local (?:function )?(\w+)/gm)].flatMap(([, name]) =>
    name === undefined || name === "ARG" || name === "REST" ? [] : [name],
  );
  if (names.length === 0) {
    return script.lua;
  }
  return `${lib}local _ = { ${names.join(", ")} }\n\n${script.lua.slice(libEnd)}`;
}

const scripts = buildAll(LUA_DIR);
const module = renderModule(scripts);
const emitAt = process.argv.indexOf("--emit");
if (emitAt !== -1) {
  const dir = process.argv[emitAt + 1];
  if (dir === undefined) {
    throw new Error("--emit needs a directory");
  }
  mkdirSync(dir, { recursive: true });
  for (const s of scripts) {
    writeFileSync(join(dir, `${s.name}.lua`), forSelene(s));
  }
}
if (process.argv.includes("--check")) {
  let current: string;
  try {
    current = readFileSync(OUT, "utf8");
  } catch {
    current = "";
  }
  if (current !== module) {
    console.error("src/generated/scripts.ts is stale: run `pnpm lua`");
    process.exit(1);
  }
  console.log(`${scripts.length} scripts ok`);
} else {
  mkdirSync(new URL("../src/generated/", import.meta.url), { recursive: true });
  writeFileSync(OUT, module);
  console.log(`${scripts.length} scripts -> src/generated/scripts.ts`);
}
