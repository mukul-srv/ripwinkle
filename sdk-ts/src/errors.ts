/**
 * A failure that the engine recorded: of a step, an HTTP call, a child run, a
 * wait or a whole run. Throw your own from a step to give it a code.
 *
 * Codes of the SDK: `cancelled` (every command without a result, once the run is
 * cancelled: let it pass, compensations run after the workflow function has
 * ended), `signal_timeout`, and `outcome_unknown` (an effect may or may not have
 * happened).
 */
export class RipwinkleError extends Error {
  override name = "RipwinkleError";
  readonly code: string;
  /** The name of the command that failed, if any. */
  readonly step: string | undefined;
  /** @internal The position that failed and the first one after it, for a later retry. */
  readonly at: { seq: number; next: number } | undefined;

  constructor(code: string, message = "", step?: string, at?: { seq: number; next: number }) {
    super((step ? step + ": " : "") + (message || code));
    this.code = code;
    this.step = step;
    this.at = at;
  }
}

/** A request that the server refused. */
export class ApiError extends Error {
  override name = "ApiError";
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

export class Permanent extends Error {
  constructor(cause: unknown) {
    super(asError(cause).message, { cause });
  }
}

/** Marks an error that trying again cannot fix, so the step fails at once. */
export const permanent = (cause: unknown): Error => new Permanent(cause);

/**
 * Thrown from a workflow function, ends the run and starts a new one of the same
 * workflow with an empty history. It is refused while the run has unfinished
 * children or completed steps with a compensation.
 */
export class ContinueAsNew extends Error {
  readonly input: unknown;

  constructor(input: unknown) {
    super("continue as new");
    this.input = input;
  }
}

export const cancelled = () => new RipwinkleError("cancelled", "the run is cancelled");

export const asError = (e: unknown): Error => (e instanceof Error ? e : new Error(String(e)));

/** All errors that an error is made of, itself first. */
export function* parts(e: unknown, seen = new Set<unknown>()): Generator<Error> {
  if (!(e instanceof Error) || seen.has(e)) return;
  seen.add(e);
  yield e;
  yield* parts(e.cause, seen);
  if (e instanceof AggregateError) for (const one of e.errors) yield* parts(one, seen);
}

export function find<T extends Error>(e: unknown, type: new (...a: any[]) => T): T | undefined {
  return parts(e).find((p) => p instanceof type) as T | undefined;
}

/** The code of a RipwinkleError, also if another error has it as its cause. */
export const codeOf = (e: unknown): string | undefined => find(e, RipwinkleError)?.code;

export interface Failure {
  code: string;
  message: string;
}

/** The error as the engine stores it. */
export function failure(e: unknown): Failure {
  const message = asError(e).message.toWellFormed();
  return { code: codeOf(e) || "error", message: message.slice(0, new TextEncoder().encodeInto(message, new Uint8Array(8 << 10)).read) };
}
