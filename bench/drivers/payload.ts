/**
 * The payload every driver stores, so every library carries the same bytes per item. Group, sub
 * and id travel in the library's own fields; a library without one adds it in its driver.
 */
import type { BenchItem, HandledItem } from "./types.js";

interface Payload {
  q: number;
  d: number;
  /** Filler up to `payloadBytes`; never read back. */
  p?: string;
}

/** The bytes `,"p":""` adds to the JSON before any filler. */
const PAD_OVERHEAD = 7;

export function encodePayload(item: BenchItem): string {
  const payload: Payload = { q: item.seq, d: item.dueAt };
  const bare = JSON.stringify(payload);
  const filler = (item.payloadBytes ?? 0) - bare.length - PAD_OVERHEAD;
  return filler > 0 ? JSON.stringify({ ...payload, p: "x".repeat(filler) }) : bare;
}

export function decodePayload(raw: string, native: { group: string; sub: string }): HandledItem {
  // SAFETY: only `encodePayload` writes the payloads a bench queue holds.
  const payload = JSON.parse(raw) as Payload;
  return { group: native.group, sub: native.sub, seq: payload.q, dueAt: payload.d };
}
