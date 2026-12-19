/** Schedules: each keeps one queued run for its next window and fires it once (`GroupedQueue.schedule`). */
import type { GroupedCluster, GroupedItem, GroupedRedis } from "./queue.js";
import { scriptArgv } from "./script-io.js";

/**
 * When a schedule runs: a cron rule in the time zone `tz` (an IANA name, default `UTC`), which
 * needs the optional peer dependency `cron-parser`; or every `ms` milliseconds.
 */
export type GroupedScheduleEvery = { cron: string; tz?: string } | { ms: number };

/** The item each run adds; the run's id is `<key>:<run time>`. */
export interface GroupedScheduleItem {
  group: string;
  /**
   * Default `schedule:<key>`, a subgroup of the schedule's own: a pending run shares it with no
   * other item, so it neither holds back an ordered subgroup nor runs early in an unordered one.
   */
  sub?: string;
  payload: string;
  /** Tokens the run spends from the group's bucket (default 1). */
  cost?: number;
}

export interface GroupedScheduleInput {
  every: GroupedScheduleEvery;
  item: GroupedScheduleItem;
}

/** A schedule, as `listSchedules` returns it. */
export interface GroupedScheduleInfo {
  key: string;
  every: GroupedScheduleEvery;
  /** The pending run's window (epoch ms); past while the run waits for its turn or a worker. */
  nextRunAt: number;
  /** The window of the last run that fired; `null` before the first. */
  lastRunAt: number | null;
}

/**
 * What `startScheduledRun` decided: `run` the handler; `skipped`: the schedule was removed or
 * replaced, and the run is gone from the queue; `lost`: the claim lost its lease.
 */
export type GroupedRunStart = "run" | "skipped" | "lost";

const LIST_PAGE = 1000;
const SCHEDULE_TRIES = 3;

const importCronParser = () => import("cron-parser");
let cronParser: ReturnType<typeof importCronParser> | undefined;

// Loaded on the first `cron` rule, so `ms` schedules work without the package.
function loadCronParser(): ReturnType<typeof importCronParser> {
  if (cronParser === undefined) {
    cronParser = importCronParser().catch((error: unknown) => {
      cronParser = undefined;
      throw new Error(
        "a `cron` schedule needs the optional peer dependency cron-parser: install it (pnpm add cron-parser@5)",
        { cause: error },
      );
    });
  }
  return cronParser;
}

/**
 * The first window strictly after `after`. An `ms` schedule keeps the phase of `previous`, so
 * windows missed while every worker was down collapse into the next one.
 */
export async function nextRunAfter(
  every: GroupedScheduleEvery,
  previous: number,
  after: number,
): Promise<number> {
  if ("ms" in every) {
    return previous + every.ms * (Math.floor(Math.max(0, after - previous) / every.ms) + 1);
  }
  const { CronExpressionParser } = await loadCronParser();
  let rule;
  try {
    rule = CronExpressionParser.parse(every.cron, { currentDate: new Date(after), tz: every.tz });
  } catch (error) {
    throw new RangeError(`invalid cron rule ${JSON.stringify(every.cron)}`, { cause: error });
  }
  let next = rule.next().getTime();
  // The parser's start is inclusive at whole seconds; a window equal to `after` already fired.
  while (next <= after) {
    next = rule.next().getTime();
  }
  return next;
}

export function checkedEvery(every: GroupedScheduleEvery): GroupedScheduleEvery {
  if ("ms" in every) {
    if (!Number.isInteger(every.ms) || every.ms < 1) {
      throw new RangeError(`schedule needs an integer ms >= 1 (got ${every.ms})`);
    }
    return { ms: every.ms };
  }
  if (typeof every.cron !== "string" || every.cron.trim() === "") {
    throw new RangeError("schedule needs `cron` or `ms`");
  }
  const tz = every.tz ?? "UTC";
  try {
    new Intl.DateTimeFormat("en", { timeZone: tz });
  } catch (error) {
    throw new RangeError(`unknown time zone ${JSON.stringify(tz)}`, { cause: error });
  }
  return { cron: every.cron, tz };
}

function scheduleSub(key: string): string {
  return `schedule:${key}`;
}

function parseEvery(rule: string): GroupedScheduleEvery {
  // SAFETY: only `schedule` writes the rule, from `checkedEvery`.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see SAFETY above
  return JSON.parse(rule) as GroupedScheduleEvery;
}

/** The schedule operations of one queue; `GroupedQueue` exposes them. */
export class GroupedSchedules {
  constructor(
    private readonly redis: GroupedRedis | GroupedCluster,
    private readonly prefix: string,
    private readonly ordered: string,
  ) {}

  async schedule(key: string, input: GroupedScheduleInput): Promise<number> {
    if (typeof key !== "string" || key === "") {
      throw new RangeError("schedule needs a non-empty key");
    }
    const every = checkedEvery(input.every);
    const cost = input.item.cost ?? 1;
    if (!(cost >= 0)) {
      throw new RangeError(`schedule needs a cost >= 0 (got ${cost})`);
    }
    const fields = {
      key,
      every: JSON.stringify(every),
      group: input.item.group,
      sub: input.item.sub ?? scheduleSub(key),
      payload: input.item.payload,
      cost,
      ordered: this.ordered,
    };
    // Valkey's clock, as every other time: the host's may run ahead (a late first run) or behind.
    const [seconds = 0, micros = 0] = await this.redis.time();
    let after = Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
    for (let tries = 0; tries < SCHEDULE_TRIES; tries++) {
      const nextAt = await nextRunAfter(every, after, after);
      const [set, at = 0, last = ""] = await this.redis.gqSchedule(
        this.prefix,
        ...scriptArgv("schedule", { ...fields, nextAt }),
      );
      if (Number(set) === 1) {
        return Number(at);
      }
      // Valkey's clock moved past the window, or the window already fired: start from there.
      after = Math.max(Number(at), Number(last));
    }
    throw new Error(
      `could not set schedule ${JSON.stringify(key)}: its next run kept falling behind`,
    );
  }

  async unschedule(key: string): Promise<boolean> {
    return (await this.redis.gqUnschedule(this.prefix, ...scriptArgv("unschedule", { key }))) === 1;
  }

  async list(): Promise<Array<GroupedScheduleInfo>> {
    const out: Array<GroupedScheduleInfo> = [];
    let afterScore = "";
    let afterKey = "";
    do {
      const [nextScore = "", nextKey = "", ...fields] = await this.redis.gqListSchedules(
        this.prefix,
        ...scriptArgv("listSchedules", { afterScore, afterKey, limit: LIST_PAGE }),
      );
      for (let i = 0; i + 3 < fields.length; i += 4) {
        const last = fields[i + 3] ?? "";
        out.push({
          key: String(fields[i]),
          every: parseEvery(String(fields[i + 1])),
          nextRunAt: Number(fields[i + 2]),
          lastRunAt: last === "" ? null : Number(last),
        });
      }
      afterScore = nextScore;
      afterKey = nextKey;
    } while (afterScore !== "");
    return out;
  }

  async start(item: GroupedItem): Promise<GroupedRunStart> {
    const key = item.schedule;
    if (key === undefined) {
      return "run";
    }
    const rule = await this.redis.hget(`${this.prefix}sched:${key}`, "every");
    let nextAt = "";
    if (rule !== null) {
      const runAt = Number(item.id.slice(key.length + 1));
      nextAt = String(await nextRunAfter(parseEvery(rule), runAt, Math.max(runAt, item.claimedAt)));
    }
    const started = await this.redis.gqStartRun(
      this.prefix,
      ...scriptArgv("startRun", { id: item.id, token: item.token, nextAt, ordered: this.ordered }),
    );
    if (started === 1) {
      return "run";
    }
    return started === 0 ? "skipped" : "lost";
  }
}
