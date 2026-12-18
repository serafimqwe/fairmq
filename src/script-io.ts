/** Converts between the queue's calls and its scripts' ARGV and replies. */
import { SCRIPTS } from "./generated/scripts.js";
import type { GroupedAddInput, GroupedItem, GroupedPoll, ScriptList } from "./queue.js";
import { traceArg } from "./traceparent.js";

type ScriptName = keyof typeof SCRIPTS;

type ArgsOf<N extends ScriptName> = Record<(typeof SCRIPTS)[N]["args"][number], string | number>;

/** The script's ARGV, in the order its `@arg` lines declare, then its `@rest`. */
export function scriptArgv<N extends ScriptName>(
  name: N,
  values: ArgsOf<N>,
  rest: ReadonlyArray<string> = [],
): Array<string> {
  const names: ReadonlyArray<keyof ArgsOf<N>> = SCRIPTS[name].args;
  return [...names.map((key) => String(values[key])), ...rest];
}

export function untilArg(untilMs: number | undefined): string {
  if (untilMs === undefined) {
    return "";
  }
  if (!Number.isFinite(untilMs)) {
    throw new RangeError(`pause needs a finite untilMs in epoch ms (got ${untilMs})`);
  }
  return String(Math.ceil(untilMs));
}

export function itemArgs(input: GroupedAddInput) {
  return {
    id: input.id,
    group: input.group,
    sub: input.sub,
    payload: input.payload,
    delayMs: Math.max(0, Math.round(input.delayMs ?? 0)),
    cost: input.cost ?? 1,
    trace: traceArg(input.trace),
  };
}

const FIELDS_PER_ITEM = 10;

export function toPoll(flat: ScriptList): GroupedPoll {
  const [waitMs = -1, now = 0, ...fields] = flat;
  const items: Array<GroupedItem> = [];
  for (let i = 0; i + FIELDS_PER_ITEM - 1 < fields.length; i += FIELDS_PER_ITEM) {
    const item: GroupedItem = {
      id: String(fields[i]),
      payload: String(fields[i + 1]),
      group: String(fields[i + 2]),
      sub: String(fields[i + 3]),
      attempts: Number(fields[i + 4]),
      enqueuedAt: Number(fields[i + 5]),
      readyAt: Number(fields[i + 6]),
      claimedAt: Number(now),
      token: String(fields[i + 7]),
    };
    const schedule = String(fields[i + 8]);
    if (schedule !== "") {
      item.schedule = schedule;
    }
    const trace = String(fields[i + 9]);
    if (trace !== "") {
      item.trace = trace;
    }
    items.push(item);
  }
  return { items, waitMs: Number(waitMs) };
}
