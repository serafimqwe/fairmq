/**
 * `pnpm lua` assembles and checks `src/lua/` and writes `src/generated/scripts.ts`;
 * `pnpm lua --check` only checks, and fails if the generated file is stale.
 * `--emit <dir>` also writes each assembled script as `<dir>/<name>.lua`, for
 * selene: the sources alone can't be linted, since `@include` pulls in `lib/`.
 */
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { buildAll, renderModule } from "./lua.js";
import type { BuiltScript } from "./lua.js";

const LUA_DIR = new URL("../src/lua/", import.meta.url).pathname;
const OUT = new URL("../src/generated/scripts.ts", import.meta.url);

/**
 * The assembled script plus one line that reads every top-level local of the
 * included `lib/` code: a script includes all of `lib/common` but uses part
 * of it, and that is not what the unused-variable lint should report.
 */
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
