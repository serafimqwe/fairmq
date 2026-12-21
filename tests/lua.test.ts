import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { SCRIPTS } from "../src/generated/scripts.js";
import type { GroupedRedis } from "../src/queue.js";
import { buildAll, checkScript, LuaCheckError, renderModule } from "../tools/lua.js";

const LUA_DIR = new URL("../src/lua/", import.meta.url).pathname;

function check(lua: string, args: Array<string> = [], rest: string | null = null): () => void {
  const prologue = `local ARG = { ${args.map((a, i) => `${a} = ARGV[${i + 1}]`).join(", ")} }`;
  return () => checkScript({ name: "t", args, rest, lua: `${prologue}\n${lua}` });
}

describe("lua build", () => {
  it("the generated module is up to date with src/lua", () => {
    const generated = readFileSync(new URL("../src/generated/scripts.ts", import.meta.url), "utf8");
    expect(renderModule(buildAll(LUA_DIR))).toBe(generated);
  });

  it("registers one command per script, the ones GroupedRedis declares", () => {
    const declared: Array<keyof GroupedRedis & string> = [
      "gqAdd",
      "gqAddMany",
      "gqClaim",
      "gqAck",
      "gqAckClaim",
      "gqFail",
      "gqExtend",
      "gqReap",
      "gqSetRate",
      "gqStats",
      "gqGetItem",
      "gqListItems",
      "gqGroupsWaiting",
      "gqListDropped",
      "gqRetryDropped",
      "gqPurgeDropped",
      "gqPause",
      "gqResume",
      "gqPauseAll",
      "gqResumeAll",
      "gqGroupStats",
      "gqWorkers",
      "gqRemoveWorker",
      "gqSchedule",
      "gqUnschedule",
      "gqStartRun",
      "gqListSchedules",
      "gqHistory",
    ];
    expect(
      Object.values(SCRIPTS)
        .map((s) => s.command)
        .toSorted((a, b) => a.localeCompare(b)),
    ).toEqual(declared.toSorted((a, b) => a.localeCompare(b)));
  });

  it("accepts valid Lua that reads its declared arguments", () => {
    expect(
      check("local x = tonumber(ARG.a)\nreturn redis.call('GET', KEYS[1] .. x)", ["a"]),
    ).not.toThrow();
  });

  it("rejects a syntax error", () => {
    expect(check("if true then return 1")).toThrow(LuaCheckError);
  });

  it("rejects Lua newer than 5.1, which Valkey does not run", () => {
    expect(check("local x = 7 // 2\nreturn x")).toThrow(LuaCheckError);
  });

  it("rejects a misspelled function and an assignment without local", () => {
    expect(check("return tonumbr('1')")).toThrow(/global `tonumbr`/);
    expect(check("total = 1\nreturn total")).toThrow(/global `total`/);
  });

  it("rejects an undeclared argument and a declared one never read", () => {
    expect(check("return ARG.b", ["a"])).toThrow(/ARG.b is not declared/);
    expect(check("return 1", ["a"])).toThrow(/@arg a is never read/);
  });

  it("rejects ARGV read by position outside a @rest script", () => {
    expect(check("return ARGV[1]")).toThrow(/ARGV read directly/);
    expect(check("local REST = 1\nreturn ARGV[REST]", [], "items")).not.toThrow();
  });
});
