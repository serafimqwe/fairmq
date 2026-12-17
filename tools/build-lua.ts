/**
 * `pnpm lua` assembles and checks `src/lua/` and writes `src/generated/scripts.ts`;
 * `pnpm lua --check` only checks, and fails if the generated file is stale.
 */
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { buildAll, renderModule } from "./lua.js";

const LUA_DIR = new URL("../src/lua/", import.meta.url).pathname;
const OUT = new URL("../src/generated/scripts.ts", import.meta.url);

const scripts = buildAll(LUA_DIR);
const module = renderModule(scripts);
if (process.argv.includes("--check")) {
  let current = "";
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
