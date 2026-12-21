import { assert, double, property, string, stringMatching } from "fast-check";
import { describe, expect, it } from "vitest";
import { keySlot } from "../src/cluster.js";
import { parseCursor } from "../src/inspect.js";
import { parseTraceparent, traceArg } from "../src/traceparent.js";

const hex = (n: number) => stringMatching(new RegExp(`^[\\da-f]{${n}}$`));

describe("parseCursor", () => {
  it("reads back every cursor list() builds", () =>
    assert(
      property(double({ noNaN: true, noDefaultInfinity: true }), string(), (n, id) => {
        const score = String(n);
        expect(parseCursor(`${score}:${id}`)).toEqual({ score, id });
      }),
    ));

  it("throws only a RangeError on any other string", () =>
    assert(
      property(string(), (cursor) => {
        try {
          parseCursor(cursor);
        } catch (error) {
          expect(error).toBeInstanceOf(RangeError);
        }
      }),
    ));
});

describe("keySlot", () => {
  it("stays within the 16384 slots", () =>
    assert(
      property(string({ unit: "grapheme" }), (key) => {
        const slot = keySlot(key);
        expect(Number.isInteger(slot) && slot >= 0 && slot < 16_384).toBe(true);
      }),
    ));

  it("hashes only the first non-empty hash tag", () => {
    const noOpen = string().filter((s) => !s.includes("{"));
    const tag = string({ minLength: 1 }).filter((s) => !s.includes("}"));
    return assert(
      property(noOpen, tag, string(), (head, t, tail) => {
        expect(keySlot(`${head}{${t}}${tail}`)).toBe(keySlot(t));
      }),
    );
  });
});

describe("traceparent", () => {
  it("parses every version-00 traceparent", () =>
    assert(
      property(hex(32), hex(16), hex(2), (traceId, spanId, flags) => {
        const trace = `00-${traceId}-${spanId}-${flags}`;
        expect(traceArg(trace)).toBe(trace);
        expect(parseTraceparent(trace)).toEqual({
          traceId,
          spanId,
          traceFlags: Number.parseInt(flags, 16),
        });
      }),
    ));

  it("refuses in traceArg exactly what parseTraceparent can't read", () =>
    assert(
      property(string(), (trace) => {
        if (parseTraceparent(trace) === null) {
          expect(() => traceArg(trace)).toThrow(TypeError);
        } else {
          expect(traceArg(trace)).toBe(trace);
        }
      }),
    ));
});
