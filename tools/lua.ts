/**
 * Assembles the scripts in `src/lua/` and checks them before they go to Valkey.
 *
 * Each top-level script declares in its header what it includes and what it takes:
 *
 *   --- @include "common"   (from `src/lua/lib/`, only once per script)
 *   --- @arg id             (the ARGV, in order; the Lua reads `ARG.id`)
 *   --- @rest leases        (the rest of ARGV, from `ARGV[REST]` on)
 *
 * The generator replaces the header with a prologue (`local ARG = { id = ARGV[1] }`)
 * and writes `src/generated/scripts.ts` with the assembled Lua and the list of
 * names, which is where the TS builds the ARGV from: both sides read the same
 * declaration, and an argument in the wrong position can no longer happen.
 *
 * The check parses the assembled script as Lua 5.1 (Valkey's version) and
 * rejects: invalid syntax; a global that is not part of the Valkey API (a
 * mistyped name or an assignment without `local`); an undeclared `ARG.x` or a
 * declared argument never read; direct `ARGV` outside a `@rest`.
 */
import { readdirSync, readFileSync } from "node:fs";
import { basename, join } from "node:path";
import luaparse from "luaparse";

/** What Valkey's Lua provides without declaring. */
const GLOBALS = new Set([
  "redis",
  "KEYS",
  "ARGV",
  "cjson",
  "cmsgpack",
  "bit",
  "math",
  "string",
  "table",
  "tonumber",
  "tostring",
  "type",
  "ipairs",
  "pairs",
  "next",
  "select",
  "unpack",
  "error",
  "assert",
  "pcall",
]);

const INCLUDE = /^---\s*@include\s+"([\w-]+)"\s*$/;
const ARG = /^---\s*@arg\s+(\w+)\s*$/;
const REST = /^---\s*@rest\s+(\w+)\s*$/;

export interface BuiltScript {
  /** The file name without `.lua`: `ack-claim`. */
  name: string;
  /** The command registered in ioredis: `gqAckClaim`. */
  command: string;
  args: Array<string>;
  rest: string | null;
  lua: string;
}

export class LuaCheckError extends Error {}

function commandOf(name: string): string {
  return `gq${name.replaceAll(/(^|-)(\w)/g, (_, _dash: string, c: string) => c.toUpperCase())}`;
}

interface Header {
  includes: Array<string>;
  args: Array<string>;
  rest: string | null;
  body: string;
}

function readHeader(file: string, source: string): Header {
  const includes: Array<string> = [];
  const args: Array<string> = [];
  let rest: string | null = null;
  const body: Array<string> = [];
  for (const line of source.split("\n")) {
    const include = INCLUDE.exec(line);
    const arg = ARG.exec(line);
    const restMatch = REST.exec(line);
    if (include?.[1] !== undefined) {
      includes.push(include[1]);
    } else if (arg?.[1] !== undefined) {
      if (rest !== null) {
        throw new LuaCheckError(`${file}: @arg ${arg[1]} after @rest`);
      }
      if (args.includes(arg[1])) {
        throw new LuaCheckError(`${file}: @arg ${arg[1]} twice`);
      }
      args.push(arg[1]);
    } else if (restMatch?.[1] !== undefined) {
      rest = restMatch[1];
    } else if (/^---\s*@/.test(line)) {
      throw new LuaCheckError(`${file}: unknown directive ${line}`);
    } else {
      body.push(line);
    }
  }
  return { includes, args, rest, body: body.join("\n").trim() };
}

/** The includes depth-first, each once, in the order they appear. */
function resolveIncludes(
  libDir: string,
  names: Array<string>,
  seen: Set<string>,
  stack: Array<string>,
): Array<string> {
  const out: Array<string> = [];
  for (const name of names) {
    if (stack.includes(name)) {
      throw new LuaCheckError(`include cycle: ${[...stack, name].join(" -> ")}`);
    }
    if (seen.has(name)) {
      continue;
    }
    const file = join(libDir, `${name}.lua`);
    const header = readHeader(file, readFileSync(file, "utf8"));
    if (header.args.length > 0 || header.rest !== null) {
      throw new LuaCheckError(`${file}: a library does not take arguments`);
    }
    out.push(...resolveIncludes(libDir, header.includes, seen, [...stack, name]));
    seen.add(name);
    out.push(`-- [${name}]\n${header.body}`);
  }
  return out;
}

function prologue(args: Array<string>, rest: string | null): string {
  if (args.length === 0 && rest === null) {
    return "-- (no arguments)";
  }
  const fields = args.map((a, i) => `${a} = ARGV[${i + 1}]`).join(", ");
  const lines = [`local ARG = { ${fields} }`];
  if (rest !== null) {
    lines.push(`local REST = ${args.length + 1}`);
  }
  return lines.join("\n");
}

export function buildScript(luaDir: string, file: string): BuiltScript {
  const name = basename(file, ".lua");
  const path = join(luaDir, file);
  const header = readHeader(path, readFileSync(path, "utf8"));
  const parts = resolveIncludes(join(luaDir, "lib"), header.includes, new Set(), []);
  const lua = [prologue(header.args, header.rest), ...parts, `-- [${name}]\n${header.body}`]
    .join("\n\n")
    .concat("\n");
  const built = { name, command: commandOf(name), args: header.args, rest: header.rest, lua };
  checkScript(built);
  return built;
}

export function buildAll(luaDir: string): Array<BuiltScript> {
  return readdirSync(luaDir)
    .filter((f) => f.endsWith(".lua"))
    .toSorted()
    .map((f) => buildScript(luaDir, f));
}

/**
 * With `scope: true`, luaparse marks each `Identifier` with `isLocal`, but
 * the `@types/luaparse` types do not declare the field.
 */
function isLocal(node: luaparse.Identifier): boolean {
  return (node as luaparse.Identifier & { isLocal?: boolean }).isLocal === true;
}

type CheckedScript = Pick<BuiltScript, "name" | "args" | "rest" | "lua">;

/** Every node the parser creates: the whole tree, without walking it. */
function parseNodes(script: CheckedScript): Array<luaparse.Node> {
  const nodes: Array<luaparse.Node> = [];
  try {
    luaparse.parse(script.lua, {
      luaVersion: "5.1",
      scope: true,
      locations: true,
      onCreateNode: (node) => nodes.push(node),
    });
  } catch (error) {
    throw new LuaCheckError(
      `${script.name}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  return nodes;
}

/** What is wrong with one node; the `ARG.x` it reads goes into `used`. */
function nodeProblems(
  node: luaparse.Node,
  script: CheckedScript,
  prologueLines: number,
  used: Set<string>,
): Array<string> {
  const line = node.loc?.start.line ?? 0;
  const problems: Array<string> = [];
  if (node.type === "Identifier" && !isLocal(node) && !GLOBALS.has(node.name)) {
    problems.push(`line ${line}: global \`${node.name}\` (missing \`local\` or a typo?)`);
  }
  if (
    node.type === "Identifier" &&
    node.name === "ARGV" &&
    script.rest === null &&
    line > prologueLines
  ) {
    problems.push(`line ${line}: ARGV read directly; declare it with @arg`);
  }
  if (
    node.type === "MemberExpression" &&
    node.base.type === "Identifier" &&
    node.base.name === "ARG"
  ) {
    used.add(node.identifier.name);
    if (!script.args.includes(node.identifier.name)) {
      problems.push(`line ${line}: ARG.${node.identifier.name} is not declared`);
    }
  }
  return problems;
}

export function checkScript(script: CheckedScript): void {
  const nodes = parseNodes(script);
  // `redis.call` and `{ id = ... }` are not variable reads: the field name
  // and the table key are left out of the globals count.
  const fieldNames = new Set<luaparse.Node>();
  for (const node of nodes) {
    if (node.type === "MemberExpression") {
      fieldNames.add(node.identifier);
    }
    if (node.type === "TableKeyString") {
      fieldNames.add(node.key);
    }
  }
  // The prologue is the only place that reads ARGV by position.
  const prologueLines = prologue(script.args, script.rest).split("\n").length;
  const problems: Array<string> = [];
  const used = new Set<string>();
  for (const node of nodes) {
    if (!fieldNames.has(node)) {
      problems.push(...nodeProblems(node, script, prologueLines, used));
    }
  }
  for (const arg of script.args) {
    if (!used.has(arg)) {
      problems.push(`@arg ${arg} is never read`);
    }
  }
  if (problems.length > 0) {
    throw new LuaCheckError(`${script.name}.lua:\n  ${problems.join("\n  ")}`);
  }
}

export function renderModule(scripts: Array<BuiltScript>): string {
  const entries = scripts.map((s) => {
    const key = s.command.slice(2, 3).toLowerCase() + s.command.slice(3);
    return [
      `  ${key}: {`,
      `    command: ${JSON.stringify(s.command)},`,
      `    args: ${JSON.stringify(s.args)},`,
      `    rest: ${s.rest === null ? "false" : "true"},`,
      `    lua: ${JSON.stringify(s.lua)},`,
      `  },`,
    ].join("\n");
  });
  return [
    "// GENERATED by `pnpm lua` from `src/lua/`. Do not edit: edit the .lua.",
    "",
    "export const SCRIPTS = {",
    ...entries,
    "} as const;",
    "",
  ].join("\n");
}
