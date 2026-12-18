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
  messageId?: boolean;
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
      "messaging.destination.name": queueName,
      "fairqueue.queue": queueName,
      "fairqueue.attempt": item.attempts + 1,
    };
    if (opts.messageId === true) {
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
