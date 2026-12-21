// The version-00 shape; a newer version may add fields this parser can't check, so it is refused.
const TRACEPARENT = /^00-([\da-f]{32})-([\da-f]{16})-([\da-f]{2})$/;

/** The `trace` argument of `add`: '' when absent, else a checked W3C `traceparent`. */
export function traceArg(trace: string | undefined): string {
  if (trace === undefined) {
    return "";
  }
  if (!TRACEPARENT.test(trace)) {
    throw new TypeError(
      `trace must be a W3C traceparent (00-<32 hex>-<16 hex>-<2 hex>), got ${JSON.stringify(trace.slice(0, 64))}`,
    );
  }
  return trace;
}

export interface TraceParent {
  traceId: string;
  spanId: string;
  traceFlags: number;
}

export function parseTraceparent(trace: string | undefined): TraceParent | null {
  const match = trace === undefined ? null : TRACEPARENT.exec(trace);
  if (match === null) {
    return null;
  }
  const [, traceId = "", spanId = "", flags = "0"] = match;
  return { traceId, spanId, traceFlags: Number.parseInt(flags, 16) };
}
