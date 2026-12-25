import { createHash } from "node:crypto";
import { permanent, RipwinkleError } from "./errors.ts";

export const maxPayload = 1 << 20; // of the server

/** For JSON.parse: a whole number that a number cannot hold stays as its raw JSON text. */
export const exact = (_: string, v: unknown, context?: { source: string }): unknown =>
  typeof v === "number" && !Number.isSafeInteger(v) && /^-?\d+$/.test(context?.source ?? "") ? JSON.rawJSON(context!.source) : v;

/** The value as it comes back from the server. Throws if one payload cannot hold it. */
export function plain(value: unknown, reviver?: typeof exact): any {
  let text: string;
  try {
    text = JSON.stringify(value) ?? "null";
    // half of a surrogate pair, as from slice(): the server refuses it
    if (/\\ud[89a-f]/.test(text)) {
      text = JSON.stringify(value, (_, v) => (typeof v === "string" ? v.toWellFormed() : v));
    }
  } catch (e) {
    throw permanent(new RipwinkleError("invalid_json", (e as Error).message));
  }
  if (Buffer.byteLength(text) > maxPayload) throw permanent(new RipwinkleError("too_large", "the value is over 1 MiB"));
  return JSON.parse(text, reviver);
}

/** RFC 8785, for a value that JSON.parse returned. */
export function canonical(v: any): string {
  if (Array.isArray(v)) return `[${v.map(canonical).join()}]`;
  if (v === null || typeof v !== "object") return JSON.stringify(v);
  // this order is by UTF-16 code units, as the RFC wants
  return `{${Object.keys(v).sort((a, b) => (a < b ? -1 : 1)).map((k) => `${JSON.stringify(k)}:${canonical(v[k])}`).join()}}`;
}

export function fingerprint(kind: string, name: string, input: unknown): string {
  return createHash("sha256").update(`${kind}\0${name}\0${canonical(input)}`).digest("hex");
}

/** Milliseconds, rounded up so that a short wait is not no wait. */
export function millis(ms: number): number {
  if (!Number.isFinite(ms)) throw new RipwinkleError("invalid", `${ms} is not a duration`);
  return Math.ceil(Math.max(ms, 0));
}

/** A UTC time with the bytes that the Go SDK writes, for fingerprints. */
export const utc = (t: Date): string => t.toISOString().replace(/\.?0+Z$/, "Z");
