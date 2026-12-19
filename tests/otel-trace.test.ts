import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Redis } from "ioredis";
import { context, ROOT_CONTEXT, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import type { Span, Tracer } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import {
  InMemorySpanExporter,
  SimpleSpanProcessor,
  TracerProvider,
} from "@opentelemetry/sdk-trace";
import type { ReadableSpan } from "@opentelemetry/sdk-trace";
import {
  combineHooks,
  defineGroupedCommands,
  GroupedDefer,
  GroupedQueue,
  loadGroupedScripts,
  startGroupedWorker,
} from "../src/index.js";
import type { GroupedItem, GroupedSettledOutcome, GroupedWorkerOptions } from "../src/index.js";
import { traceHooks, traceProducer, withTrace } from "../src/otel.js";
import type { TraceHooksOptions } from "../src/otel.js";
import { startTestRedis } from "./redis-container.js";

let stop: () => Promise<void>;
let url: string;
let redis: ReturnType<typeof defineGroupedCommands>;
const exporter = new InMemorySpanExporter();
const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
const tracer: Tracer = provider.getTracer("fairqueue-test");
const contextManager = new AsyncLocalStorageContextManager();
const cleanups: Array<() => Promise<void>> = [];

beforeAll(async () => {
  context.setGlobalContextManager(contextManager.enable());
  ({ url, stop } = await startTestRedis());
  redis = defineGroupedCommands(new Redis(url));
  await loadGroupedScripts(redis);
}, 120_000);

afterAll(async () => {
  context.disable();
  await provider.shutdown();
  await redis.quit();
  await stop();
});

beforeEach(async () => {
  exporter.reset();
  await redis.flushall();
});

afterEach(async () => {
  await Promise.all(cleanups.splice(0).map((cleanup) => cleanup()));
});

function queue(): GroupedQueue {
  return new GroupedQueue(redis, { name: "q", ordered: true, leaseMs: 5000 });
}

/** Runs `fn` inside a producer span and returns that span, ended. */
async function produce(fn: () => Promise<boolean | Array<boolean>>): Promise<Span> {
  return tracer.startActiveSpan("POST /messages", async (span) => {
    await fn();
    span.end();
    return span;
  });
}

interface Run {
  settled: Array<{ item: GroupedItem; outcome: GroupedSettledOutcome }>;
}

function work(
  q: GroupedQueue,
  handler: GroupedWorkerOptions["handler"],
  opts: Partial<TraceHooksOptions> & Partial<GroupedWorkerOptions> = {},
): Run {
  const run: Run = { settled: [] };
  const blocking = new Redis(url, { maxRetriesPerRequest: null });
  const tracing = traceHooks(q, { tracer, ...opts });
  const worker = startGroupedWorker({
    queue: q,
    blocking,
    concurrency: 2,
    maxAttempts: 3,
    backoffMs: () => 0,
    log: { warn: () => {}, error: () => {} },
    ...opts,
    handler: tracing.wrap(handler),
    ...combineHooks(tracing, {
      onSettled: ({ item, outcome }) => run.settled.push({ item, outcome }),
    }),
  });
  cleanups.push(async () => {
    await worker.stop();
    await blocking.quit();
  });
  return run;
}

async function until(check: () => boolean, ms = 5000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!check()) {
    if (Date.now() > deadline) {
      throw new Error("timed out");
    }
    await sleep(10);
  }
}

function processSpans(): Array<ReadableSpan> {
  return exporter.getFinishedSpans().filter((s) => s.name === "process q");
}

function sendSpans(): Array<ReadableSpan> {
  return exporter.getFinishedSpans().filter((s) => s.name === "send q");
}

function linkedTo(span: ReadableSpan): Array<string> {
  return span.links.map((link) => link.context.spanId);
}

describe("withTrace", () => {
  it("leaves the input as is without an active span, and the item stores no trace field", async () => {
    const q = queue();
    const input = { id: "a", group: "g", sub: "s", payload: "a" };
    expect(withTrace(input)).toBe(input);
    await q.add(withTrace(input));
    expect(Object.keys(await redis.hgetall(`${q.prefix}item:a`))).not.toContain("tr");

    const run = work(q, async () => {});
    await until(() => run.settled.length === 1);
    expect(run.settled[0]?.item.trace).toBeUndefined();
    const [span] = processSpans();
    expect(span?.links).toEqual([]);
    expect(span?.parentSpanContext).toBeUndefined();
  });

  it("stores the active span's traceparent, or the one of the context given", async () => {
    const q = queue();
    const producer = await produce(() =>
      q.add(withTrace({ id: "a", group: "g", sub: "s", payload: "a" })),
    );
    const { traceId, spanId } = producer.spanContext();
    const traceparent = `00-${traceId}-${spanId}-01`;
    expect(await redis.hget(`${q.prefix}item:a`, "tr")).toBe(traceparent);
    await q.add({ id: "plain", group: "g", sub: "p", payload: "" });
    expect((await q.get("a"))?.trace).toBe(traceparent);
    expect(await q.get("plain")).not.toHaveProperty("trace");
    const listed = (await q.list("awaiting")).items;
    expect(listed.map((item) => item.trace)).toEqual([traceparent, undefined]);

    const explicit = trace.setSpan(ROOT_CONTEXT, producer);
    expect(withTrace({ id: "b", group: "g", sub: "s", payload: "b" }, explicit).trace).toBe(
      `00-${traceId}-${spanId}-01`,
    );
    const invalid = trace.wrapSpanContext({
      traceId: "0".repeat(32),
      spanId: "0".repeat(16),
      traceFlags: 0,
    });
    const ctx = trace.setSpan(ROOT_CONTEXT, invalid);
    expect(withTrace({ id: "c", group: "g", sub: "s", payload: "c" }, ctx).trace).toBeUndefined();
  });

  it("refuses a trace that is not a version-00 traceparent, before writing anything", async () => {
    const q = queue();
    const ok = { id: "ok", group: "g", sub: "s", payload: "" };
    for (const bad of [
      "",
      "nope",
      `01-${"a".repeat(32)}-${"b".repeat(16)}-01`,
      `00-${"A".repeat(32)}-${"b".repeat(16)}-01`,
    ]) {
      await expect(q.add({ ...ok, id: "x", trace: bad })).rejects.toThrow(TypeError);
      await expect(q.addMany([ok, { ...ok, id: "x", trace: bad }])).rejects.toThrow(TypeError);
    }
    expect(await q.has("ok")).toBe(false);
  });
});

describe("traceHooks", () => {
  it("traces a handler run as a CONSUMER span linked to the producer, with the user's spans nested", async () => {
    const q = queue();
    const producer = await produce(() =>
      q.add(withTrace({ id: "a", group: "5511999990000", sub: "s", payload: "a" })),
    );
    const run = work(q, async () => {
      tracer.startActiveSpan("send reply", (span) => span.end());
    });
    await until(() => run.settled.length === 1);

    const [span] = processSpans();
    expect(span?.kind).toBe(SpanKind.CONSUMER);
    expect(linkedTo(span)).toEqual([producer.spanContext().spanId]);
    expect(span?.spanContext().traceId).not.toBe(producer.spanContext().traceId);
    expect(span?.attributes).toEqual({
      "messaging.system": "fairqueue",
      "messaging.operation.type": "process",
      "messaging.operation.name": "process",
      "messaging.destination.name": "q",
      "fairqueue.queue": "q",
      "fairqueue.attempt": 1,
      "fairqueue.outcome": "done",
    });
    expect(span?.status.code).toBe(SpanStatusCode.UNSET);
    const nested = exporter.getFinishedSpans().find((s) => s.name === "send reply");
    expect(nested?.parentSpanContext?.spanId).toBe(span?.spanContext().spanId);
    expect(nested?.spanContext().traceId).toBe(span?.spanContext().traceId);
  });

  it("makes the run a child of the producer with producer: parent, and labels the group on opt-in", async () => {
    const q = queue();
    const producer = await produce(() =>
      q.add(withTrace({ id: "a", group: "vip-1", sub: "s", payload: "a" })),
    );
    const run = work(q, async () => {}, {
      producer: "parent",
      groupLabel: (group) => (group.startsWith("vip") ? "vip" : undefined),
    });
    await until(() => run.settled.length === 1);
    const [span] = processSpans();
    expect(span?.links).toEqual([]);
    expect(span?.parentSpanContext?.spanId).toBe(producer.spanContext().spanId);
    expect(span?.spanContext().traceId).toBe(producer.spanContext().traceId);
    expect(span?.attributes["fairqueue.group"]).toBe("vip");
  });

  it("gives every attempt its own span with the same link; failures carry an error status", async () => {
    const q = queue();
    const producer = await produce(() =>
      q.add(withTrace({ id: "a", group: "g", sub: "s", payload: "a" })),
    );
    const run = work(q, async (item) => {
      if (item.attempts === 0) {
        throw new Error("once");
      }
    });
    await until(() => run.settled.length === 2);
    const spans = processSpans();
    expect(spans.map((s) => s.attributes["fairqueue.attempt"])).toEqual([1, 2]);
    expect(spans.map((s) => s.attributes["fairqueue.outcome"])).toEqual(["retried", "done"]);
    expect(spans.map(linkedTo)).toEqual([
      [producer.spanContext().spanId],
      [producer.spanContext().spanId],
    ]);
    expect(spans[0]?.status).toEqual({ code: SpanStatusCode.ERROR, message: "once" });
    expect(spans[0]?.events.map((e) => e.name)).toEqual(["exception"]);
    expect(spans[1]?.status.code).toBe(SpanStatusCode.UNSET);
  });

  it("keeps the trace through a GroupedDefer, a drop and retryDropped", async () => {
    const q = queue();
    const producer = await produce(() =>
      q.add(withTrace({ id: "a", group: "g", sub: "s", payload: "a" })),
    );
    let runs = 0;
    const run = work(
      q,
      async () => {
        runs += 1;
        if (runs === 1) {
          throw new GroupedDefer(0, { payload: "step 2" });
        }
        if (runs === 2) {
          throw new TypeError("bad recipient");
        }
      },
      { isTerminal: (err) => err instanceof TypeError },
    );
    await until(() => run.settled.length === 2);
    const [dropped] = (await q.listDropped()).items;
    expect(dropped?.trace).toBe(
      `00-${producer.spanContext().traceId}-${producer.spanContext().spanId}-01`,
    );
    await q.retryDropped("a");
    await until(() => run.settled.length === 3);

    const spans = processSpans();
    expect(spans.map((s) => s.attributes["fairqueue.outcome"])).toEqual([
      "deferred",
      "dropped",
      "done",
    ]);
    expect(spans.map((s) => s.status.code)).toEqual([
      SpanStatusCode.UNSET,
      SpanStatusCode.ERROR,
      SpanStatusCode.UNSET,
    ]);
    for (const span of spans) {
      expect(linkedTo(span)).toEqual([producer.spanContext().spanId]);
    }
  });

  it("links each item of addMany to the span that produced it", async () => {
    const q = queue();
    const first = await produce(() =>
      q.addMany([
        withTrace({ id: "a", group: "g", sub: "a", payload: "a" }),
        { id: "plain", group: "g", sub: "p", payload: "p" },
      ]),
    );
    const second = await produce(() =>
      q.addMany([withTrace({ id: "b", group: "h", sub: "b", payload: "b" })]),
    );
    const run = work(q, async () => {}, { recordMessageId: true });
    await until(() => run.settled.length === 3);
    const byId = new Map(processSpans().map((s) => [s.attributes["messaging.message.id"], s]));
    expect(linkedTo(byId.get("a")!)).toEqual([first.spanContext().spanId]);
    expect(linkedTo(byId.get("b")!)).toEqual([second.spanContext().spanId]);
    expect(byId.get("plain")?.links).toEqual([]);
    expect(run.settled.find((s) => s.item.id === "a")?.item.trace).toMatch(
      new RegExp(`^00-${first.spanContext().traceId}-`),
    );
  });

  it("traces a scheduled run with no link, and ends a skipped run without an error", async () => {
    const q = queue();
    const item = { group: "g", payload: "report" };
    await produce(() => q.schedule("daily", { every: { ms: 50 }, item }).then(() => true));
    let runs = 0;
    const start = q.startScheduledRun.bind(q);
    // The second run finds its schedule gone between the claim and the firing of its window.
    q.startScheduledRun = async (run) => {
      if (runs === 1) {
        await q.unschedule("daily");
      }
      return start(run);
    };
    const run = work(q, async () => {
      runs += 1;
    });
    await until(() => run.settled.length >= 2);
    expect(run.settled.slice(0, 2).map((s) => s.outcome)).toEqual(["done", "skipped"]);
    expect(run.settled[0]?.item.trace).toBeUndefined();
    const spans = processSpans().slice(0, 2);
    expect(spans.map((s) => s.links)).toEqual([[], []]);
    expect(spans.map((s) => s.attributes["fairqueue.outcome"])).toEqual(["done", "skipped"]);
    expect(spans.map((s) => s.status.code)).toEqual([SpanStatusCode.UNSET, SpanStatusCode.UNSET]);
  });

  it("marks a lost lease as an error and leaves a handler it never saw start untouched", async () => {
    const q = queue();
    const tracing = traceHooks(q, { tracer });
    const item: GroupedItem = {
      id: "x",
      payload: "",
      group: "g",
      sub: "s",
      attempts: 0,
      enqueuedAt: 0,
      readyAt: 0,
      claimedAt: 0,
      token: "1",
    };
    let active: unknown = "unset";
    await tracing.wrap(async () => {
      active = trace.getActiveSpan();
    })(item);
    expect(active).toBeUndefined();
    tracing.onSettled({ item, outcome: "done", waitMs: 0, runMs: 0 });
    expect(processSpans()).toEqual([]);

    tracing.onStart({ item, waitMs: 0 });
    tracing.onSettled({ item, outcome: "lost", waitMs: 0, runMs: 0 });
    tracing.onSettled({ item, outcome: "lost", waitMs: 0, runMs: 0 });
    const [span] = processSpans();
    expect(processSpans()).toHaveLength(1);
    expect(span?.status).toEqual({ code: SpanStatusCode.ERROR, message: "lost" });
    expect(span?.attributes["fairqueue.outcome"]).toBe("lost");
  });
});

describe("traceProducer", () => {
  it("traces each add as a PRODUCER span under the active one, and the run links to it", async () => {
    const q = queue();
    const producer = traceProducer(q, {
      tracer,
      recordMessageId: true,
      groupLabel: (group) => (group.startsWith("vip") ? "vip" : undefined),
    });
    const request = await produce(async () => {
      await producer.add({ id: "a", group: "vip-1", sub: "s", payload: "a" });
      return producer.add({ id: "b", group: "g", sub: "s", payload: "b" });
    });
    const [a, b] = sendSpans();
    expect(a?.kind).toBe(SpanKind.PRODUCER);
    expect(a?.parentSpanContext?.spanId).toBe(request.spanContext().spanId);
    expect(a?.spanContext().traceId).toBe(request.spanContext().traceId);
    expect(a?.attributes).toEqual({
      "messaging.system": "fairqueue",
      "messaging.operation.type": "send",
      "messaging.operation.name": "send",
      "messaging.destination.name": "q",
      "fairqueue.queue": "q",
      "messaging.message.id": "a",
      "fairqueue.group": "vip",
      "fairqueue.duplicate": false,
    });
    expect(b?.attributes["fairqueue.group"]).toBeUndefined();
    expect(await producer.add({ id: "a", group: "vip-1", sub: "s", payload: "again" })).toBe(false);
    const again = sendSpans()[2];
    expect(again?.attributes["fairqueue.duplicate"]).toBe(true);
    expect(again?.status.code).toBe(SpanStatusCode.UNSET);
    expect(a?.status.code).toBe(SpanStatusCode.UNSET);
    expect((await q.get("a"))?.trace).toBe(
      `00-${a?.spanContext().traceId}-${a?.spanContext().spanId}-01`,
    );

    const run = work(q, async () => {}, { recordMessageId: true });
    await until(() => run.settled.length === 2);
    const byId = new Map(processSpans().map((s) => [s.attributes["messaging.message.id"], s]));
    expect(linkedTo(byId.get("a")!)).toEqual([a?.spanContext().spanId]);
    expect(linkedTo(byId.get("b")!)).toEqual([b?.spanContext().spanId]);
  });

  it("makes the send span the run's parent with producer: parent, and works with no active span", async () => {
    const q = queue();
    await traceProducer(q, { tracer }).add({ id: "a", group: "g", sub: "s", payload: "a" });
    const [send] = sendSpans();
    expect(send?.parentSpanContext).toBeUndefined();
    expect(send?.attributes).not.toHaveProperty("messaging.message.id");
    const run = work(q, async () => {}, { producer: "parent" });
    await until(() => run.settled.length === 1);
    const [span] = processSpans();
    expect(span?.links).toEqual([]);
    expect(span?.parentSpanContext?.spanId).toBe(send?.spanContext().spanId);
  });

  it("traces addMany as one send span with the batch size, carried by every item", async () => {
    const q = queue();
    const producer = traceProducer(q, {
      tracer,
      recordMessageId: true,
      groupLabel: (group) => group.split("-")[0],
    });
    await q.add({ id: "old", group: "vip-0", sub: "o", payload: "" });
    await producer.addMany([
      { id: "old", group: "vip-0", sub: "o", payload: "" },
      { id: "a", group: "vip-1", sub: "a", payload: "a" },
      {
        id: "b",
        group: "vip-2",
        sub: "b",
        payload: "b",
        trace: `00-${"a".repeat(32)}-${"b".repeat(16)}-01`,
      },
    ]);
    await producer.addMany([
      { id: "c", group: "vip-1", sub: "c", payload: "c" },
      { id: "d", group: "other", sub: "d", payload: "d" },
    ]);
    expect(await producer.addMany([])).toEqual([]);
    const [first, second] = sendSpans();
    expect(sendSpans()).toHaveLength(2);
    expect(first?.kind).toBe(SpanKind.PRODUCER);
    expect(first?.attributes).toEqual({
      "messaging.system": "fairqueue",
      "messaging.operation.type": "send",
      "messaging.operation.name": "send",
      "messaging.destination.name": "q",
      "fairqueue.queue": "q",
      "messaging.batch.message_count": 3,
      "fairqueue.group": "vip",
      "fairqueue.duplicate_count": 1,
    });
    expect(second?.attributes["messaging.batch.message_count"]).toBe(2);
    expect(second?.attributes).not.toHaveProperty("fairqueue.group");
    expect((await q.get("old"))?.trace).toBeUndefined();

    const run = work(q, async () => {}, { recordMessageId: true });
    await until(() => run.settled.length === 5);
    const byId = new Map(processSpans().map((s) => [s.attributes["messaging.message.id"], s]));
    for (const id of ["a", "b"]) {
      expect(linkedTo(byId.get(id)!)).toEqual([first?.spanContext().spanId]);
    }
    for (const id of ["c", "d"]) {
      expect(linkedTo(byId.get(id)!)).toEqual([second?.spanContext().spanId]);
    }
    expect(byId.get("old")?.links).toEqual([]);
  });

  it("ends the span with an error status when the add fails, and rethrows", async () => {
    const down = defineGroupedCommands(
      new Redis(url, { lazyConnect: true, enableOfflineQueue: false, maxRetriesPerRequest: 0 }),
    );
    cleanups.push(async () => down.disconnect());
    const q = new GroupedQueue(down, { name: "q", ordered: true, leaseMs: 5000 });
    const producer = traceProducer(q, { tracer });
    const input = { id: "a", group: "g", sub: "s", payload: "a" };
    await expect(producer.add(input)).rejects.toThrow();
    await expect(producer.addMany([input])).rejects.toThrow();
    const spans = sendSpans();
    expect(spans).toHaveLength(2);
    for (const span of spans) {
      expect(span.status.code).toBe(SpanStatusCode.ERROR);
      expect(span.status.message).toMatch(/writeable/);
      expect(span.events.map((e) => e.name)).toEqual(["exception"]);
    }
  });
});
