import { context, isSpanContextValid, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import type { Attributes, Context, Link, Span, SpanContext, Tracer } from "@opentelemetry/api";
import type { GroupedAddInput, GroupedItem, GroupedQueue } from "./queue.js";
import { parseTraceparent } from "./traceparent.js";
import type { GroupedSettledOutcome, GroupedWorkerHooks } from "./worker.js";

export interface TraceHooksOptions {
  tracer: Tracer;
  /**
   * A bounded label for an item's group, recorded as `fairqueue.group`; `undefined` leaves it out.
   * The same function as `workerMetrics`: the raw group is often a phone number or a tenant.
   */
  groupLabel?: (group: string) => string | undefined;
  /** `true` records the item's `id` as `messaging.message.id`; off by default, as ids may carry personal data. */
  recordMessageId?: boolean;
  /**
   * `link` (default): each run starts its own trace, linked to the producer's span. `parent`: the
   * run joins the producer's trace as its child, so a retry hours later stretches that trace.
   */
  producer?: "link" | "parent";
}

export interface TraceHooks extends Required<GroupedWorkerHooks> {
  /** The handler, run inside the item's `process` span so the spans it starts nest under it. */
  wrap(handler: (item: GroupedItem) => Promise<void>): (item: GroupedItem) => Promise<void>;
}

const FAILED: ReadonlySet<GroupedSettledOutcome> = new Set(["retried", "dropped", "lost"]);

/**
 * The input with `trace` set to the active span's `traceparent` (or `ctx`'s); unchanged when there
 * is no valid span, so an untraced item stores nothing. Works with `add` and `addMany`.
 */
export function withTrace<T extends GroupedAddInput>(
  input: T,
  ctx: Context = context.active(),
): T & { trace?: string } {
  const span = trace.getSpanContext(ctx);
  if (span === undefined || !isSpanContextValid(span)) {
    return input;
  }
  const flags = (span.traceFlags & 0xff).toString(16).padStart(2, "0");
  return { ...input, trace: `00-${span.traceId}-${span.spanId}-${flags}` };
}

function producerContext(traceparent: string | undefined): SpanContext | undefined {
  const parsed = parseTraceparent(traceparent);
  const span = parsed === null ? undefined : { ...parsed, isRemote: true };
  return span !== undefined && isSpanContextValid(span) ? span : undefined;
}

/**
 * Worker hooks that trace each handler run as a CONSUMER span `process <queue>`, linked to the
 * producer's span (see `withTrace`). Combine them with `combineHooks` and pass the handler
 * through `wrap`, or the spans the handler starts won't nest under the run's span.
 */
export function traceHooks(queue: GroupedQueue, opts: TraceHooksOptions): TraceHooks {
  const { tracer, groupLabel } = opts;
  const queueName = queue.options.name;
  const asChild = opts.producer === "parent";
  // Keyed by the item object: the worker hands the same one to `onStart`, the handler and `onSettled`.
  const spans = new WeakMap<GroupedItem, Span>();

  function attributes(item: GroupedItem): Attributes {
    const base: Attributes = {
      "messaging.system": "fairqueue",
      "messaging.operation.type": "process",
      "messaging.operation.name": "process",
      "messaging.destination.name": queueName,
      "fairqueue.queue": queueName,
      "fairqueue.attempt": item.attempts + 1,
    };
    if (opts.recordMessageId === true) {
      base["messaging.message.id"] = item.id;
    }
    const label = groupLabel?.(item.group);
    if (label !== undefined) {
      base["fairqueue.group"] = label;
    }
    return base;
  }

  return {
    onStart: ({ item }) => {
      const producer = producerContext(item.trace);
      const links: Array<Link> = producer && !asChild ? [{ context: producer }] : [];
      const parent =
        producer && asChild ? trace.setSpanContext(context.active(), producer) : context.active();
      const span = tracer.startSpan(
        `process ${queueName}`,
        { kind: SpanKind.CONSUMER, links, attributes: attributes(item) },
        parent,
      );
      spans.set(item, span);
    },
    onSettled: ({ item, outcome, error }) => {
      const span = spans.get(item);
      if (span === undefined) {
        return;
      }
      spans.delete(item);
      span.setAttribute("fairqueue.outcome", outcome);
      if (FAILED.has(outcome)) {
        if (error instanceof Error) {
          span.recordException(error);
        }
        span.setStatus({
          code: SpanStatusCode.ERROR,
          message: error instanceof Error ? error.message : outcome,
        });
      }
      span.end();
    },
    wrap: (handler) => (item) => {
      const span = spans.get(item);
      if (span === undefined) {
        return handler(item);
      }
      return context.with(trace.setSpan(context.active(), span), () => handler(item));
    },
  };
}

export interface TraceProducerOptions {
  tracer: Tracer;
  /** As in `traceHooks`; on `addMany`, recorded only when every item has the same label. */
  groupLabel?: (group: string) => string | undefined;
  /** `true` records the item's `id` as `messaging.message.id` on `add`; a batch has no single id. */
  recordMessageId?: boolean;
}

export interface TracedProducer {
  /** `queue.add` inside a PRODUCER span `send <queue>`, whose `traceparent` the item stores. */
  add(input: GroupedAddInput): Promise<boolean>;
  /** `queue.addMany` inside one PRODUCER span `send <queue>`; every item stores its `traceparent`; `[]` opens none. */
  addMany(inputs: ReadonlyArray<GroupedAddInput>): Promise<Array<boolean>>;
}

/**
 * `add` and `addMany` that trace each call as a PRODUCER span `send <queue>`, a child of the active
 * span, and store that span in the items, so the worker's `process` span links to the send.
 */
export function traceProducer(queue: GroupedQueue, opts: TraceProducerOptions): TracedProducer {
  const { tracer, groupLabel } = opts;
  const queueName = queue.options.name;

  async function send<T>(
    attributes: Attributes,
    write: (ctx: Context) => Promise<T>,
    settle: (span: Span, result: T) => void,
  ): Promise<T> {
    const span = tracer.startSpan(`send ${queueName}`, {
      kind: SpanKind.PRODUCER,
      attributes: {
        "messaging.system": "fairqueue",
        "messaging.operation.type": "send",
        "messaging.operation.name": "send",
        "messaging.destination.name": queueName,
        "fairqueue.queue": queueName,
        ...attributes,
      },
    });
    const ctx = trace.setSpan(context.active(), span);
    try {
      // Run inside the span, so a Redis client's own spans nest under the send.
      const result = await context.with(ctx, () => write(ctx));
      settle(span, result);
      return result;
    } catch (error) {
      const failure = error instanceof Error ? error : new Error(String(error));
      span.recordException(failure);
      span.setStatus({ code: SpanStatusCode.ERROR, message: failure.message });
      throw error;
    } finally {
      span.end();
    }
  }

  return {
    add: (input) => {
      const attributes: Attributes = {};
      if (opts.recordMessageId === true) {
        attributes["messaging.message.id"] = input.id;
      }
      const label = groupLabel?.(input.group);
      if (label !== undefined) {
        attributes["fairqueue.group"] = label;
      }
      return send(
        attributes,
        (ctx) => queue.add(withTrace(input, ctx)),
        (span, added) => span.setAttribute("fairqueue.duplicate", !added),
      );
    },
    addMany: async (inputs) => {
      // An empty batch sends nothing, so it gets no span.
      if (inputs.length === 0) {
        return [];
      }
      const attributes: Attributes = { "messaging.batch.message_count": inputs.length };
      const labels = new Set(inputs.map((input) => groupLabel?.(input.group)));
      const [label] = labels;
      if (labels.size === 1 && label !== undefined) {
        attributes["fairqueue.group"] = label;
      }
      return send(
        attributes,
        (ctx) => queue.addMany(inputs.map((input) => withTrace(input, ctx))),
        (span, added) =>
          span.setAttribute("fairqueue.duplicate_count", added.filter((flag) => !flag).length),
      );
    },
  };
}
