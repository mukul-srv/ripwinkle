import { isUtf8 } from "node:buffer";
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { startBody, type Client, type StartOptions, type StoredEvent } from "./client.ts";
import { ApiError, asError, cancelled, ContinueAsNew, failure, find, parts, Permanent, RipwinkleError } from "./errors.ts";
import { outside, patchGlobals, running, type Replayable } from "./globals.ts";
import { fingerprint, maxPayload, millis, plain, utc } from "./json.ts";
import type { Logger } from "./worker.ts";

/** What a step or a compensation gets. */
export interface StepInfo {
  /** The idempotency key of this step or compensation, the same in every attempt. */
  key: string;
  /**
   * The key of the step, also in its compensation. The step may still be on its
   * way to another system when its compensation runs, so undo what has this key
   * there, or keep it out.
   */
  stepKey: string;
  /**
   * Aborts at the timeout, when the run is cancelled and when the lease is lost.
   * The step must end then: the worker waits for it.
   */
  signal: AbortSignal;
}

/**
 * How a step is tried again. Times are in milliseconds. The real delay is random
 * between 0 and the computed one.
 */
export interface Retry {
  /** Default 5. */
  attempts?: number;
  /** Before the second attempt, default 1 s. */
  first?: number;
  /** Default 2. */
  factor?: number;
  /** Default 5 min. */
  max?: number;
}

/**
 * Without one of readOnly, atMostOnce and check a step may run again after a
 * crash, and must pass its key to whatever it calls.
 */
export interface StepOptions<O = any> {
  /**
   * The step has no side effects. It may be repeated, and added to or removed
   * from a workflow that has unfinished runs.
   */
  readOnly?: boolean;
  /**
   * Never run the step twice. After a crash in the middle it fails with code
   * `outcome_unknown`. It is the default of http.
   */
  atMostOnce?: boolean;
  /**
   * Looks up whether an earlier attempt had its effect: returns the result if so,
   * and undefined if the step must run.
   */
  check?: (step: StepInfo) => Promise<{ result: O } | undefined>;
  /**
   * Undoes the step if the run later fails or is cancelled. The result is
   * undefined if the outcome is not known, so it must accept that there is
   * nothing to undo.
   */
  undo?: (result: O | undefined, step: StepInfo) => Promise<unknown>;
  /** Undo by a call of the engine. An answer other than 2xx is a failure. */
  undoHttp?: (result: O | undefined) => HttpUndo;
  /** Also for the compensation. */
  retry?: Retry;
  /** Of one attempt, in milliseconds. Default 5 min, and 30 s for http. */
  timeout?: number;
}

/**
 * An HTTP call for the engine to make. `{{secret:NAME}}` in the URL, a header or
 * the body is replaced by a secret of the server.
 */
export interface HttpRequest {
  method: string;
  url: string;
  headers?: Record<string, string>;
  body?: string | Uint8Array;
}

/** Any complete answer, also a 4xx or 5xx one. */
export interface HttpResponse {
  status: number;
  headers?: Record<string, string>;
  body: Buffer;
  /** The body was over 1 MiB. */
  truncated?: boolean;
}

export interface HttpOptions extends StepOptions<HttpResponse> {
  /**
   * Lets the engine repeat a call whose outcome is unknown. It sends the key of
   * the step in this header, `Idempotency-Key` if true.
   */
  key?: boolean | string;
}

/** With a key, the call is made again after an answer other than 2xx, as retry says. */
export type HttpUndo = HttpRequest & { options?: Pick<HttpOptions, "key" | "check" | "retry" | "timeout"> };

/** A step for parallel. */
export interface Call<O> {
  name: string;
  input: unknown;
  run: (step: StepInfo) => Promise<O> | O;
  options: StepOptions<O>;
}

/** Makes a step for parallel, with the arguments of step. */
export const call = <I, O>(name: string, input: I, fn: (input: I, step: StepInfo) => Promise<O> | O, options: StepOptions<NoInfer<O>> = {}): Call<O> =>
  ({ name, input, run: (step) => fn(input, step), options });

export interface ChildOptions extends Omit<StartOptions, "idempotencyKey"> {
  /** The child goes on when the parent ends or is cancelled. */
  detached?: boolean;
}

export interface Child<O> {
  id: string;
  /**
   * Waits for the child to end. A child that did not succeed throws an error with
   * code `child_dead` or `child_cancelled`.
   */
  result(): Promise<O>;
}

/**
 * The run that a workflow function belongs to. Await every command before the
 * next one, and never use one inside a step. Times are in milliseconds.
 */
export interface Context extends Replayable {
  readonly runId: string;
  /**
   * Runs fn once and records its result as JSON. A replay returns the recorded
   * one. The input identifies the step: it must be the same in every replay.
   */
  step<I, O>(name: string, input: I, fn: (input: I, step: StepInfo) => Promise<O> | O, options?: StepOptions<NoInfer<O>>): Promise<O>;
  /**
   * Runs steps at the same time and waits for all of them. If more than one
   * fails, it throws an AggregateError.
   *
   * shortcut: a failed step is tried again only when its siblings have returned;
   * retry in the process if long siblings make that too late
   */
  parallel<const T extends readonly Call<any>[]>(calls: T): Promise<{ -readonly [K in keyof T]: T[K] extends Call<infer O> ? O : never }>;
  /**
   * Lets the engine make a call, so that no crash of this worker can lose its
   * outcome. If the outcome is unknown all the same, it fails with code
   * `outcome_unknown`, unless key or check says what to do. The retries are for
   * calls that were not sent.
   */
  http(name: string, request: HttpRequest, options?: HttpOptions): Promise<HttpResponse>;
  /** Waits without holding a worker. */
  sleep(ms: number): Promise<void>;
  /** The time must come from the input, a result or now. */
  sleepUntil(time: Date): Promise<void>;
  /** With a timeout above 0 it gives up after that time, with code `signal_timeout`. */
  waitSignal<T = any>(name: string, timeout?: number): Promise<T>;
  /** Starts another workflow and does not wait for it. */
  startChild<O = any>(workflow: string, input: unknown, options?: ChildOptions): Promise<Child<O>>;
  /** The time at which this call was first reached. `new Date()` gives the same. */
  now(): Date;
  /** A random-looking ID that is the same in every replay. */
  uuid(): string;
  /** Like Math.random, and the same in every replay. */
  random(): number;
  /**
   * Whether this run takes the new path of a change. Runs that passed this place
   * before the change was deployed get false.
   */
  version(change: string): boolean;
}

export type Workflow<I, O> = (c: Context, input: I) => Promise<O> | O;

/** One claimed run. */
export interface Task {
  run: { id: string; workflow: string; input?: any; lease_until: string; cancel_reason?: string };
  epoch: number;
  lease_ms: number;
  events?: StoredEvent[];
  resets?: number[];
  next?: string;
  reset_positions?: { seq: number; fp: string }[];
}

/**
 * One command of the live history or of this replay. One that is neither used
 * nor started was reset by a retry and waits for its command.
 */
interface Position {
  pairedWrite?: Position;
  seq: number;
  id: number; // of its first event
  next: number; // where a retry begins again if it failed; 0 until the function knows
  name: string;
  fp: string;
  used: boolean; // by a command of this replay
  started: boolean; // has events
  readOnly: boolean;
  intent: boolean; // its effect may have happened
  undo: boolean; // the intent registers a compensation
  unsure: boolean; // a failed attempt may have had its effect
  attempt: number; // the last failed one
  wait?: string;
  child: string;
  unknown: number; // the http_unknown event that asks for a check
  done?: StoredEvent;
}

const position = (seq: number, more: Partial<Position> = {}): Position => ({
  seq, id: 0, next: 0, name: "", fp: "", used: false, started: false, readOnly: false, intent: false, undo: false, unsure: false,
  attempt: 0, child: "", unknown: 0, ...more,
});

interface Step extends Call<any> {
  kind: "step" | "undo";
  pos?: Position;
  err?: unknown;
  key: string; // of a compensation: the undo key
  repeated: boolean; // an earlier claim or attempt may have had the effect
}

interface Undo {
  name: string;
  pos: Position;
  key: string;
  options: StepOptions;
}

/** Ends a replay in one of three ways. */
interface Replay {
  ending?: Record<string, unknown>; // the function returned and the run would end like this
  broken?: string; // the function does not match the history
  past?: string; // it wants something that the history does not have
}

export const claimSlack = 10_000; // for the way of a claim request and its answer
const maxAppend = 4 << 20; // well below the request limit of the server, 8 MiB
const maxTimer = 2 ** 31 - 1;
const replayLimit = 10_000; // for a workflow function that hangs without its first answers

/** Thrown after the end of the claim. Workflow code never sees it. */
const exit = Symbol("exit");

/** Thrown when the function does not match the history. Workflow code never sees it. */
class Blocked {
  readonly message: string;
  constructor(message: string) {
    this.message = message;
  }
}

export const silent: Logger = { warn() {}, error() {} };

const never = () => new Promise<never>(() => {});
const sha256 = (text: string) => createHash("sha256").update(text).digest();
const apiCode = (e: unknown) => (e instanceof ApiError ? e.code : "");
const compensated = (o: StepOptions) => o.undo !== undefined || o.undoHttp !== undefined;
const attempts = (r: Retry = {}) => r.attempts || 5;
const retryDelay = ({ first = 1000, factor = 2, max = 300_000 }: Retry = {}, attempt: number) =>
  millis(Math.random() * Math.min(first * factor ** (attempt - 1), max)); // NOSONAR: retry jitter, not a secret

function validate(o: StepOptions) {
  if ((o.readOnly && (o.atMostOnce || o.check || compensated(o))) || (o.atMostOnce && o.check)) {
    throw new RipwinkleError("invalid", "the options of the step contradict each other");
  }
}

const event = (p: Position, type: string, data: object): StoredEvent => ({ seq: p.seq, type, name: p.name, data, fp: p.fp });

/** The answer of an http_done event, or undefined if there is none. */
function response(d: any): HttpResponse | undefined {
  if (d.outcome === "checked") return d.result && { ...d.result, body: Buffer.from(d.result.body ?? "", "base64") };
  if (d.outcome !== "answered") return undefined;
  return {
    status: d.status, headers: d.headers, truncated: d.truncated,
    body: d.body_base64 != null ? Buffer.from(d.body_base64, "base64") : Buffer.from(d.body ?? ""),
  };
}

/** Everything that a claim does. Workflow code sees it as a Context. */
export class Execution implements Context {
  readonly task: Task;
  replay: Replay | undefined; // set if this only repeats a history
  private readonly client: Client | null;
  private readonly logger: Logger;
  private readonly development: boolean;
  private readonly begun = performance.now(); // when the claim arrived
  private flow!: Workflow<any, any>;

  private readonly gone = new AbortController(); // the lease is lost, or the claim has ended
  private stepping = new AbortController(); // of the running steps
  private lease: NodeJS.Timeout;
  private exited!: () => void;

  private low = 0; // no unused position is below
  private undos: Undo[] = [];
  private healed = false;
  private ended = false; // the server has been told how this claim ends, or the lease is lost
  private current: Promise<unknown> | undefined; // the command that runs
  private issued: Position[] = []; // by the commands, in the order of the calls
  private replaced = 0; // new commands that took the place of a reset one
  private refused = false; // the function has seen an error that is not in the history
  private randoms = 0;

  private writing: Promise<unknown> = Promise.resolve(); // orders appends
  private pos: (Position | undefined)[] = [];
  private history: StoredEvent[] = []; // all that has been applied
  private unwind: { reason: string; at_seq: number; open?: number[] } | undefined;
  private buffer: { event: StoredEvent; size: number }[] = []; // results that are safe to lose, see append
  private buffered = 0; // bytes
  private cancelled: boolean; // the server asked for an unwind
  private stopping = false; // give the run back at the next step

  /** Without a client it is a replay. */
  constructor(client: Client | null, logger: Logger, task: Task, development = false) {
    patchGlobals();
    this.client = client;
    this.task = { ...task };
    this.development = development;
    this.cancelled = !!task.run.cancel_reason;
    if (!client) this.replay = {};
    const about = { run: task.run.id, workflow: task.run.workflow };
    this.logger = {
      warn: (message, details) => outside(() => logger.warn(message, { ...about, ...details })),
      error: (message, details) => outside(() => logger.error(message, { ...about, ...details })),
    };
    // the claim can have waited this long for its way back
    this.lease = setTimeout(() => this.lose(), Math.min(task.lease_ms - claimSlack, maxTimer));
  }

  get runId() {
    return this.task.run.id;
  }

  /** The Postgres clock: the time of the claim plus the time since then. */
  private clock(): Date {
    return new Date(Date.parse(this.task.run.lease_until) - this.task.lease_ms + performance.now() - this.begun);
  }

  // Called by the worker.

  lose() {
    this.gone.abort(new Error("ripwinkle: the lease is lost"));
    this.stepping.abort(this.gone.signal.reason);
  }

  /** Renews the lease after a heartbeat that was sent at this time. */
  extend(sent: number) {
    if (this.gone.signal.aborted) return;
    clearTimeout(this.lease);
    this.lease = setTimeout(() => this.lose(), this.task.lease_ms - (performance.now() - sent));
  }

  requestUnwind() {
    if (this.unwind || this.cancelled) return;
    this.cancelled = true;
    this.stepping.abort(cancelled());
  }

  stop(now: boolean) {
    this.stopping = true;
    if (now) this.stepping.abort(new Error("ripwinkle: the worker is stopping"));
  }

  /** Runs the workflow function and ends the claim. */
  async execute(flow: Workflow<any, any>): Promise<void> {
    this.flow = flow;
    const exited = new Promise<void>((resolve) => (this.exited = resolve));
    await Promise.race([exited, this.main()]);
    clearTimeout(this.lease);
    this.gone.abort();
  }

  private async main() {
    try {
      await this.load();
      let output: unknown;
      let failed: { error: unknown } | undefined;
      try {
        output = await running.run(this, async () => this.flow(this, structuredClone(this.task.run.input ?? null)));
      } catch (error) {
        failed = { error };
      }
      if (this.current) {
        await this.current.catch(() => {});
        failed ??= { error: new Error("ripwinkle: the workflow returned while a command was running: await every command") };
      }
      if (!this.ended) await this.settle(output, failed);
    } catch (e) {
      await this.leaving(e);
      if (!this.ended) this.logger.error("run abandoned", { error: e });
    }
  }

  /** Ends the claim if the function does not match. */
  private async leaving(e: unknown): Promise<boolean> {
    if (e instanceof Blocked) await this.block(e.message);
    return e === exit || e instanceof Blocked;
  }

  /**
   * Guards every command. After the end of the claim a command never settles, so
   * workflow code cannot catch the end.
   */
  private command<T>(f: () => Promise<T>): Promise<T> {
    if (running.getStore() !== this) return Promise.reject(new Error("ripwinkle: a workflow command was used inside a step"));
    if (this.ended) return never();
    if (this.current) {
      return Promise.reject(new Error("ripwinkle: a command was used while another one runs: await each, and use parallel for steps at the same time"));
    }
    const p = outside(async () => {
      try {
        return await f();
      } catch (e) {
        if (!(await this.leaving(e))) throw e;
        this.exited();
        return never();
      }
    });
    const done = () => (this.current = undefined);
    this.current = p.finally(done);
    this.current.catch(() => {}); // the caller has p
    return this.current as Promise<T>;
  }

  /** Applies the history and starts the unwind of a cancelled run. */
  private async load() {
    let { events = [], next } = this.task;
    this.task.events = undefined;
    for (const { seq, fp } of this.task.reset_positions ?? []) this.pos[seq] = position(seq, { fp });
    for (;;) {
      for (const e of events) this.apply(e);
      if (!next) break;
      const path = `/v1/worker/runs/${this.runId}/history?epoch=${this.task.epoch}&cursor=${encodeURIComponent(next)}`;
      try {
        ({ events = [], next } = await this.client!.do("GET", path, undefined, { signal: this.gone.signal, tries: Infinity }));
      } catch (e) {
        this.abandon(this.refusal(e));
      }
    }
    for (const p of this.pos) {
      if (p?.intent && p.readOnly) throw new Blocked(`position ${p.seq} (${JSON.stringify(p.name)}) has both an intent and a read-only event`);
    }
    if (this.cancelled && !this.unwind) await this.startUnwind();
  }

  /** Adds a stored event to the state of the run. */
  private apply(e: StoredEvent) {
    this.history.push(e);
    const d = e.data ?? {};
    if (e.seq == null) {
      if (e.type === "unwind_started") {
        this.unwind = d as NonNullable<typeof this.unwind>;
        // nothing runs again at a reset position
        for (let i = 0; i < this.pos.length; i++) if (!this.pos[i]?.used && !this.pos[i]?.started) this.pos[i] = undefined;
        this.pos.length = Math.max(this.pos.length, this.unwind.at_seq);
      }
      return;
    }
    const p = (this.pos[e.seq] ??= position(e.seq));
    if (!p.started) Object.assign(p, { started: true, id: e.id ?? 0, name: e.name ?? "", fp: e.fp ?? "" });
    p.readOnly ||= !!d.read_only;
    switch (e.type) {
      case "step_intent":
        p.intent = true;
        p.undo ||= !!d.undo;
        break;
      case "step_attempt_failed":
        p.attempt = d.attempt;
        p.wait = d.retry_at;
        p.unsure ||= d.error?.code === "outcome_unknown";
        break;
      case "sleep_started":
        p.wait = d.wake_at;
        break;
      case "signal_waiting":
        p.wait = d.timeout_at;
        break;
      case "child_started":
        p.child = d.child_run_id;
        break;
      case "http_requested":
        p.intent = true;
        p.undo ||= !!d.undo;
        p.unknown = 0;
        break;
      case "http_unknown":
        p.unknown = e.id!;
        break;
      case "step_completed": case "step_failed": case "sleep_done": case "signal_received": case "signal_timeout":
      case "child_done": case "marker": case "http_done":
        p.done = e;
    }
  }

  /**
   * Finds the position of a command, or returns undefined if an unwind closes it.
   * Compensations have the positions from at_seq up to themselves.
   */
  private take(kind: string, name: string, input: unknown, readOnly = false, undoing = false): Position | undefined {
    const from = undoing ? this.unwind!.at_seq : this.low;
    const end = this.unwind && !undoing ? this.unwind.at_seq : this.pos.length;
    const fp = fingerprint(kind, name, input);
    let gap = -1;
    let first: Position | undefined;
    let incompatible: Position | undefined;
    // reset positions so far that no new command has replaced
    let spare = -this.replaced;
    let effects = false;
    let replace = false;
    for (let seq = from; seq < end; seq++) {
      const p = this.pos[seq];
      if (!p) {
        if (gap < 0) gap = seq;
      } else if (p.used) {
        if (!undoing && seq === this.low) this.low++;
      } else if (p.fp === fp && (!p.started || p.readOnly === readOnly)) {
        if (first && !this.healed) {
          this.healed = true;
          this.logger.warn("healed: the workflow issues its commands in another order than the history", { command: kind, name, position: seq });
        }
        p.used = true;
        if (!p.started) Object.assign(p, { name, readOnly });
        this.issued.push(p);
        return p;
      } else if (p.started) {
        if (p.fp === fp) incompatible ??= p;
        first ??= p;
        if (!p.readOnly) {
          effects = true;
          replace = spare > 0;
        }
      } else {
        spare++;
      }
    }
    // Only a read can be missing from a parallel batch whose intents survived.
    if (incompatible && !(readOnly && gap >= 0)) {
      throw new Blocked(`position ${incompatible.seq} (${JSON.stringify(name)}) has a different read-only setting`);
    }
    if (this.unwind && !undoing) return undefined;
    if (gap < 0 && effects && !readOnly) {
      if (!replace) {
        throw new Blocked(`position ${first!.seq} of the history is ${JSON.stringify(first!.name)}, but the workflow issues ${kind} ${JSON.stringify(name)} or has given it another input`);
      }
      this.replaced++;
    }
    // A gap never had an event, so no effect can have used its key.
    const p = position(gap < 0 ? this.pos.length : gap, { name, fp, readOnly, used: true });
    if (incompatible) p.pairedWrite = incompatible;
    this.pos[p.seq] = p;
    this.issued.push(p);
    return p;
  }

  /** A recorded command with effects that no command has taken. */
  unused(): Position | undefined {
    return this.pos.find((p) => p?.started && !p.used && !p.readOnly && (!this.unwind || p.seq < this.unwind.at_seq));
  }

  /** The terminal event of a position, unless the unwind says that it came too late. */
  private result(p: Position | undefined): StoredEvent | undefined {
    return p && !this.unwind?.open?.includes(p.seq) ? p.done : undefined;
  }

  /** What the command at p gives to the workflow function. */
  private value(p: Position | undefined): any {
    const e = this.result(p);
    if (!p || !e) throw cancelled();
    const d = e.data ?? {};
    const fail = (code: string) => {
      // a retry keeps all that was issued before the function saw this
      if (p.next === 0) p.next = Math.max(...this.issued.map((q) => q.seq + 1));
      return new RipwinkleError(code, d.error?.message, p.name, { seq: p.seq, next: p.next });
    };
    switch (e.type) {
      case "step_failed":
        throw fail(d.error?.code);
      case "signal_received":
        return structuredClone(d.payload);
      case "signal_timeout":
        throw fail("signal_timeout");
      case "marker":
        return structuredClone(d.value);
      case "child_done":
        if (d.status !== "succeeded") throw fail("child_" + d.status);
        break;
      case "http_done": {
        const res = response(d);
        if (!res) throw fail(d.error?.code || "outcome_unknown");
        return res;
      }
    }
    return structuredClone(d.result);
  }

  private post(call: string, body: object): Promise<any> {
    return this.client!.do("POST", `/v1/worker/runs/${this.runId}/${call}`, { ...body, epoch: this.task.epoch },
      { signal: this.gone.signal, tries: Infinity });
  }

  private exclusive<T>(f: () => Promise<T>): Promise<T> {
    const p = this.writing.then(f);
    this.writing = p.catch(() => {});
    return p;
  }

  /**
   * Stores events, after the results that wait in the buffer. No effect may start
   * before that: it could depend on one of them. So results that the server
   * refuses stay in the buffer, and the next append fails too.
   */
  private append(...events: StoredEvent[]): Promise<void> {
    return this.exclusive(async () => {
      for (;;) {
        let n = 0;
        for (let size = 0; n < this.buffer.length && size < maxAppend - maxPayload; n++) size += this.buffer[n]!.size;
        const last = n === this.buffer.length;
        await this.store([...this.buffer.slice(0, n).map((b) => b.event), ...(last ? events : [])]);
        for (const b of this.buffer.splice(0, n)) this.buffered -= b.size;
        if (last) return;
      }
    });
  }

  /**
   * Stores the outcome of an effect. The buffer can only hold results of steps
   * beside it, and a refusal of those must not lose this one.
   */
  private record(e: StoredEvent): Promise<void> {
    return this.exclusive(() => this.store([e]));
  }

  private async store(events: StoredEvent[]) {
    if (events.length === 0) return;
    const stored = await this.post("events", { events });
    for (const e of stored.events ?? []) this.apply(e);
  }

  /** Records a result that is safe to lose, with the next append. */
  private later(e: StoredEvent) {
    if (this.replay) this.leave(this.pending());
    this.apply(e);
    const size = Buffer.byteLength(JSON.stringify(e)) + 50; // the other fields
    this.buffer.push({ event: e, size });
    this.buffered += size;
  }

  /**
   * Ends the claim if e says that the run is no longer ours or does not match.
   * Any other refusal is returned, for the workflow function.
   */
  private refusal(e: unknown): Error {
    if (e === exit || e instanceof Blocked) throw e;
    if (this.gone.signal.aborted) this.abandon(this.gone.signal.reason);
    if (!(e instanceof ApiError)) {
      this.refused = true;
      return asError(e);
    }
    switch (e.code) {
      case "invalid_state":
        throw new Blocked(e.message);
      case "stale_lease": case "not_found": case "unauthorized": case "forbidden": case "protocol_mismatch": case "unexpected_response":
        this.abandon(e);
    }
    this.refused = true;
    return new RipwinkleError(e.code, e.message);
  }

  private async checked<T>(p: Promise<T>): Promise<T> {
    try {
      return await p;
    } catch (e) {
      throw this.refusal(e);
    }
  }

  private abandon(error: unknown): never {
    this.logger.warn("run abandoned", { error });
    this.ended = true;
    throw exit;
  }

  /** Makes the last call of a claim. */
  private async end(call: string, body: object): Promise<never> {
    try {
      await this.post(call, body);
    } catch (e) {
      this.abandon(this.refusal(e));
    }
    this.ended = true;
    throw exit;
  }

  private async block(message: string): Promise<void> {
    const again = this.ended;
    this.ended = true;
    if (this.replay) {
      this.replay.broken = message;
      return;
    }
    if (again) return;
    this.logger.error("run blocked", { reason: message });
    await this.post("finish", { status: "blocked", error: { code: "blocked", message } })
      .catch((error) => this.logger.error("run abandoned", { error }));
  }

  /** Stores the buffer before the end of a claim. What is lost is safe to repeat. */
  private async flush() {
    try {
      await this.append();
    } catch (e) {
      this.logger.warn("results of read-only steps are lost", { error: this.refusal(e) });
    }
  }

  private async suspend(wake: string | null = null): Promise<never> {
    await this.flush();
    return this.end("suspend", { wake_at: wake });
  }

  private async release(): Promise<never> {
    await this.flush();
    return this.end("release", {});
  }

  /**
   * Called before anything new begins. It reports whether an unwind has closed
   * the function body.
   */
  private async checkpoint(): Promise<boolean> {
    if (this.replay) this.leave(this.pending());
    if (this.stopping) await this.release();
    if (this.cancelled && !this.unwind) await this.startUnwind();
    return this.unwind !== undefined;
  }

  /**
   * Stores what this worker has seen and learns which commands throw `cancelled`,
   * now and in every later replay.
   */
  private async startUnwind() {
    if (this.replay) this.leave("fails and undoes its steps");
    const seen = this.pos.filter((p) => p?.done?.type === "child_done" || p?.done?.type === "http_done").map((p) => p!.seq);
    const started: StoredEvent = { seq: null, type: "unwind_started", data: { seen } };
    try {
      try {
        await this.append(started);
      } catch (e) {
        if (!["history_full", "too_large"].includes(apiCode(e))) throw e;
        // the undo must not wait for results that no recorded effect depends on
        this.buffer = [];
        this.buffered = 0;
        this.refused = true;
        await this.append(started);
      }
    } catch (e) {
      if (apiCode(e) === "invalid_state") await this.suspend(); // an HTTP call is on the wire
      this.abandon(this.refusal(e));
    }
    this.pos.length = this.unwind!.at_seq; // the rest recorded nothing
    this.low = Math.min(this.low, this.pos.length);
    this.stepping = new AbortController();
    if (this.gone.signal.aborted) this.stepping.abort(this.gone.signal.reason);
  }

  /** The idempotency key of the step at a position. */
  private key(seq: number): string {
    return `${this.runId}:${seq}:${(this.task.resets ?? []).filter((from) => from <= seq).length}`;
  }

  /** Ends the run after the function has returned. */
  private async settle(result: unknown, failed: { error: unknown } | undefined) {
    const left = this.unused();
    if (left) throw new Blocked(`position ${left.seq} of the history is ${JSON.stringify(left.name)}, but the workflow returned without it`);
    let output: unknown;
    try {
      if (!failed) output = plain(result);
    } catch (error) {
      failed = { error };
    }
    const next = failed && find(failed.error, ContinueAsNew);
    if (next && this.unwind) failed = { error: await this.continueAs(next.input, true) }; // the refusal that began the unwind
    if (!this.unwind) {
      const compensate = this.undos.some((u) => this.needed(u));
      if (next) failed = { error: await this.continueAs(next.input, compensate) };
      if (!failed) await this.finish({ status: "succeeded", output });
      // without anything to undo there is no unwind, so that a retry can begin at
      // the failed step
      if (this.cancelled || compensate) await this.startUnwind();
    }
    if (!this.unwind) {
      const at = [...parts(failed!.error)].flatMap((e) => (e instanceof RipwinkleError && e.at ? [e.at] : []));
      await this.finish({
        status: "dead", error: failure(failed!.error),
        ...(at.length > 0 && { failed_seqs: at.map((a) => a.seq), next_seq: Math.max(...at.map((a) => a.next)) }),
      });
    }
    const undone = await this.compensate();
    if (undone.length > 0) await this.finish({ status: "dead", error: failure(new RipwinkleError("compensation_failed", undone.join("; "))) });
    if (this.unwind!.reason !== "error") await this.finish({ status: "cancelled" });
    await this.finish({ status: "dead", error: failure(failed ? failed.error : new Error("the run failed before its compensations ran")) });
  }

  private async finish(body: Record<string, unknown>): Promise<never> {
    await this.flush();
    await this.verify(body);
    return this.end("finish", body);
  }

  /** Returns why the run cannot continue as a new one. */
  private async continueAs(input: unknown, compensate: boolean): Promise<unknown> {
    if (compensate) return new RipwinkleError("invalid_state", "cannot continue as new: the run has steps with a compensation");
    try {
      const body = { status: "continued", input: plain(input) };
      await this.checked(this.append());
      await this.verify(body);
      await this.post("finish", body);
    } catch (e) {
      if (apiCode(e) === "invalid_state") {
        this.refused = true;
        return new RipwinkleError("invalid_state", "cannot continue as new: " + (e as Error).message);
      }
      return e instanceof ApiError || e === exit || e instanceof Blocked || this.gone.signal.aborted ? this.refusal(e) : e;
    }
    this.ended = true;
    throw exit;
  }

  // Steps

  step<I, O>(name: string, input: I, fn: (input: I, step: StepInfo) => Promise<O> | O, options?: StepOptions<NoInfer<O>>): Promise<O> {
    return this.parallel([call(name, input, fn, options)]).then(([out]) => out as O);
  }

  parallel<const T extends readonly Call<any>[]>(calls: T): Promise<any> {
    return this.command(async () => {
      const steps = calls.map((c): Step => ({ ...c, kind: "step", key: "", repeated: false })); // each use of a call is a step of its own
      await this.runSteps(steps, false);
      const errors: unknown[] = [];
      const out = steps.map((s) => {
        try {
          if (s.err) throw s.err;
          return this.value(s.pos);
        } catch (e) {
          errors.push(e);
        }
      });
      if (errors.length > 1) throw new AggregateError(errors, errors.map((e) => asError(e).message).join("\n"));
      if (errors.length > 0) throw errors[0];
      return out;
    });
  }

  /**
   * Gives every step a position with a result, or an error, or ends the claim.
   * After an unwind began, a step can also have neither.
   */
  private async runSteps(steps: Step[], undoing: boolean): Promise<void> {
    const todo: (Step & { pos: Position })[] = [];
    for (const s of steps) {
      try {
        validate(s.options);
        s.pos = this.take(s.kind, s.name, plain(s.input), s.options.readOnly, undoing);
      } catch (e) {
        if (e instanceof Blocked) throw e;
        s.err = e;
        continue;
      }
      if (!s.pos) continue;
      s.key ||= this.key(s.pos.seq);
      if (!undoing) this.registerUndo(s.pos, s.key, s.options);
      if (!this.result(s.pos)) todo.push(s as Step & { pos: Position });
    }
    for (const { pos } of todo) {
      const w = pos.pairedWrite;
      if (w && !w.used) throw new Blocked(`position ${w.seq} (${JSON.stringify(w.name)}) has a different read-only setting`);
    }
    if (todo.length === 0 || (this.unwind && !undoing) || ((await this.checkpoint()) && !undoing)) return;

    const intents: StoredEvent[] = [];
    for (const s of todo) {
      s.repeated = s.pos.intent;
      const undo = compensated(s.options);
      // Without it a crash could give the position, and so the key, to another
      // step, and a full history would refuse the result.
      if (!s.options.readOnly && !undoing && (!s.pos.intent || (undo && !s.pos.undo))) {
        intents.push(event(s.pos, "step_intent", undo ? { undo } : {}));
      }
    }
    if (todo.some((s) => !s.options.readOnly)) {
      try {
        await this.append(...intents);
      } catch (e) {
        const err = this.refusal(e);
        for (const s of todo) s.err = err;
        return;
      }
    }

    const stepping = this.stepping.signal;
    const refused = await Promise.all(todo.map(async (s) => {
      if (s.pos.wait && Date.parse(s.pos.wait) > this.clock().getTime()) return;
      try {
        await this.attempt(stepping, s);
      } catch (error) {
        return { error };
      }
    }));
    todo.forEach((s, i) => (s.err = refused[i] && this.refusal(refused[i].error)));
    if (this.cancelled && !this.unwind) return this.startUnwind();

    const waiting = todo.filter((s) => !s.err && !this.result(s.pos));
    if (waiting.length === 0) return;
    if (waiting.some((s) => !s.pos.wait)) await this.release(); // interrupted: the worker stops, or the lease is lost
    await this.suspend(waiting.map((s) => s.pos.wait!).reduce((a, b) => (Date.parse(b) < Date.parse(a) ? b : a))); // NOSONAR: waiting is not empty here
  }

  /** Calls f with a signal that aborts with the parent and after the timeout. */
  private async limited<T>(parent: AbortSignal, timeout: number, key: string, f: (step: StepInfo) => Promise<T> | T): Promise<T> {
    const limit = new AbortController();
    const abort = () => limit.abort(parent.reason);
    if (parent.aborted) abort();
    parent.addEventListener("abort", abort, { once: true });
    const timer = setTimeout(() => limit.abort(new DOMException("the time limit has passed", "TimeoutError")), Math.min(timeout, maxTimer));
    try {
      return await f({ key, stepKey: key.replace(/:undo$/, ""), signal: limit.signal });
    } catch (e) {
      // without the timeout as its reason a step can hide that it was cut off
      throw limit.signal.aborted && !parent.aborted && !find(e, Permanent) ? new TimedOut(e) : e;
    } finally {
      clearTimeout(timer);
      parent.removeEventListener("abort", abort);
    }
  }

  /**
   * Runs a step once and records what happened. It throws an error of the server,
   * not one of the step.
   */
  private async attempt(stepping: AbortSignal, s: Step & { pos: Position }): Promise<void> {
    const { options: o, pos } = s;
    const attempt = pos.attempt + 1;
    const started_at = this.clock().toISOString();
    const readOnly = o.readOnly && { read_only: true };
    if (s.repeated && o.atMostOnce) {
      return this.record(event(pos, "step_failed", { error: { code: "outcome_unknown", message: "the effect may have happened" }, attempt }));
    }
    let result: unknown;
    try {
      result = plain(await this.limited(stepping, o.timeout || 300_000, s.key, async (step) => {
        const found = s.repeated && o.check ? await o.check(step) : undefined;
        return found ? found.result : s.run(step);
      }));
    } catch (e) {
      const final = find(e, Permanent) !== undefined;
      if (stepping.aborted && !final) return; // interrupted, so the outcome is open
      const error = failure(e);
      if ((o.atMostOnce || compensated(o)) && parts(e).some((p) => p instanceof TimedOut || p.name === "TimeoutError")) error.code = "outcome_unknown";
      if (o.atMostOnce || final || attempt >= attempts(o.retry)) {
        return this.record(event(pos, "step_failed", { error, attempt, ...readOnly }));
      }
      return this.record(event(pos, "step_attempt_failed", { error, attempt, ...readOnly, retry_delay_ms: retryDelay(o.retry, attempt) }));
    }
    const done = event(pos, "step_completed", { result, attempt, started_at, ...readOnly });
    if (!readOnly) return this.record(done);
    this.later(done);
    if (this.buffered > maxPayload) await this.append();
  }

  /** A deployment cannot discard an obligation recorded by an earlier worker. */
  private registerUndo(pos: Position, key: string, options: StepOptions) {
    const u = { name: pos.name, pos, key: key + ":undo", options };
    if (compensated(options)) this.undos.push(u);
    else if (pos.undo && this.needed(u)) {
      throw new Blocked(`position ${pos.seq} (${JSON.stringify(pos.name)}) requires a local or HTTP undo handler`);
    }
  }

  /** Whether the effect of the step may have happened. */
  private needed(u: Undo): boolean {
    const e = this.result(u.pos);
    if (!e) return u.pos.intent;
    if (e.type === "step_failed") return u.pos.unsure || ["outcome_unknown", "too_large", "invalid_json"].includes(e.data.error?.code);
    return e.type !== "http_done" || e.data.outcome !== "not_sent";
  }

  /** Undoes the steps, newest first, and returns what failed. */
  private async compensate(): Promise<string[]> {
    const failed: string[] = [];
    // a replay may issue the steps in another order
    this.undos.sort((a, b) => a.pos.id - b.pos.id || a.pos.seq - b.pos.seq);
    for (const u of this.undos.toReversed()) {
      if (!this.needed(u)) continue;
      let result: unknown;
      try {
        result = this.value(u.pos) ?? null;
      } catch {
        result = undefined; // the undo has to find out
      }
      try {
        if (u.options.undoHttp) {
          await this.undoByHttp(u, u.options.undoHttp(result));
        } else {
          const { retry, timeout } = u.options;
          const s: Step = {
            kind: "undo", name: u.name, input: u.key, key: u.key, repeated: false, options: { retry, timeout },
            run: async (step) => void (await u.options.undo!(result, step)),
          };
          await this.runSteps([s], true);
          if (s.err) throw s.err;
          this.value(s.pos);
        }
      } catch (e) {
        if (e === exit || e instanceof Blocked) throw e;
        failed.push(`${u.name}: ${failure(e).message}`);
      }
    }
    return failed;
  }

  // HTTP calls

  http(name: string, request: HttpRequest, options: HttpOptions = {}): Promise<HttpResponse> {
    return this.command(async () => {
      validate(options);
      return this.value(await this.issueHttp(name, request, options));
    });
  }

  /** Issues a call and returns its position. undoKey is set for one that compensates. */
  private async issueHttp(name: string, r: HttpRequest, o: HttpOptions, undoKey?: string): Promise<Position | undefined> {
    if (o.readOnly || (o.key && (o.check || o.atMostOnce)) || (undoKey && compensated(o))) {
      throw new RipwinkleError("invalid", "the options do not fit an HTTP call", name);
    }
    const undoing = undoKey !== undefined;
    const body = Buffer.from(r.body ?? "");
    const headers = r.headers && Object.keys(r.headers).length > 0 ? r.headers : undefined;
    const id = undoKey ?? { method: r.method, url: r.url, headers, body: body.length > 0 ? body.toString("base64") : undefined };
    const p = this.take(undoing ? "undo" : "http", name, plain(id), false, undoing);
    if (!p) return undefined;
    const key = undoKey ?? this.key(p.seq);
    if (!undoing) this.registerUndo(p, key, o);
    if (this.result(p) || (this.unwind && !undoing) || ((await this.checkpoint()) && !undoing)) return p;

    const data = {
      method: r.method, url: r.url, headers,
      ...(isUtf8(body) ? { body: body.toString() } : { body_base64: body.toString("base64") }),
      ...(o.key ? { mode: "key", key, key_header: o.key === true ? "Idempotency-Key" : o.key } : o.check && { mode: "check" }),
      ...(o.timeout && { timeout_ms: millis(o.timeout) }),
      ...(o.retry?.attempts && { max_attempts: o.retry.attempts }),
      ...(compensated(o) && { undo: true }),
    };
    let next = event(p, "http_requested", data);
    if (p.started) {
      if (p.unknown === 0) await this.suspend();
      let found: { result: unknown } | undefined;
      let failed: { error: unknown } | undefined;
      try {
        found = await this.lookUp(o, key);
      } catch (error) {
        failed = { error };
      }
      if ((await this.checkpoint()) && !undoing) return p;
      if (failed) {
        next = event(p, "http_done", { outcome: "unknown", error: { code: "outcome_unknown", message: "the check failed: " + failure(failed.error).message } });
      } else if (found) {
        next = event(p, "http_done", { outcome: "checked", result: found.result });
      } else {
        next = event(p, "http_requested", { ...data, after: p.unknown });
      }
    }
    await this.checked(this.append(next));
    if (!this.result(p)) await this.suspend();
    return p;
  }

  /**
   * Makes the call that compensates a step. An answer other than 2xx is a failed
   * attempt. Only a call with a key is safe to repeat after one.
   */
  private async undoByHttp(u: Undo, { options = {}, ...request }: HttpUndo): Promise<void> {
    validate(options);
    for (let n = 1; ; n++) {
      const call = await this.issueHttp(u.name, request, options, u.key);
      this.value(call);
      const { outcome, status } = call!.done!.data;
      if (outcome !== "answered" || Math.floor(status / 100) === 2) return;
      if (!options.key || n >= attempts(options.retry)) throw new RipwinkleError("http_status", `the answer has status ${status}`);
      const p = this.take("sleep", u.name, `${u.key}:${n}`, false, true)!;
      if (this.result(p)) continue;
      await this.checkpoint();
      if (!p.started) await this.checked(this.append(event(p, "sleep_started", { delay_ms: retryDelay(options.retry, n) })));
      await this.suspend(p.wait);
    }
  }

  /**
   * Runs the check of a call whose outcome is unknown. It is tried again here,
   * because the engine records no failed attempts of a check.
   */
  private async lookUp(o: HttpOptions, key: string): Promise<{ result: unknown } | undefined> {
    if (!o.check) throw new Error("the workflow has none any more");
    const stepping = this.stepping.signal;
    for (let n = 1; ; n++) {
      try {
        const found = await this.limited(stepping, o.timeout || 30_000, key, o.check);
        return found && { result: plain({ ...found.result, body: Buffer.from(found.result.body ?? "").toString("base64") }) };
      } catch (e) {
        if (n >= attempts(o.retry) || find(e, Permanent) || stepping.aborted) throw e;
        await delay(retryDelay(o.retry, n), undefined, { signal: stepping }).catch(() => {});
        if (stepping.aborted) throw e;
      }
    }
  }

  // Waits, children and markers

  /** Issues a command whose result the server writes. */
  private wait(kind: string, name: string, input: unknown, type: string, data: object): Promise<any> {
    return this.command(async () => {
      const p = this.take(kind, name, input);
      if (p && !this.result(p) && !this.unwind && !(await this.checkpoint())) {
        if (!p.started) await this.checked(this.append(event(p, type, data)));
        await this.suspend(p.wait);
      }
      return this.value(p);
    });
  }

  async sleep(ms: number): Promise<void> {
    await this.wait("sleep", "sleep", millis(ms), "sleep_started", { delay_ms: millis(ms) });
  }

  async sleepUntil(time: Date): Promise<void> {
    await this.wait("sleep", "sleep", utc(time), "sleep_started", { wake_at: utc(time) });
  }

  async waitSignal<T = any>(name: string, timeout = 0): Promise<T> {
    return this.wait("signal", name, millis(timeout), "signal_waiting", timeout > 0 ? { timeout_ms: millis(timeout) } : {});
  }

  startChild<O = any>(workflow: string, input: unknown, options: ChildOptions = {}): Promise<Child<O>> {
    return this.command(async () => {
      const raw = plain(input);
      const p = this.take("child", workflow, raw);
      if (!p) throw cancelled();
      if (!p.started) { // a started one is returned in an unwind too: the steps after it need their undo
        if (this.unwind || (await this.checkpoint())) throw cancelled();
        await this.checked(this.append());
        const run = { ...startBody(workflow, raw, { ...options, idempotencyKey: undefined }), detached: options.detached };
        let child: { id: string };
        try {
          child = await this.post("children", { seq: p.seq, name: p.name, fp: p.fp, run });
        } catch (e) {
          // give the worker slot to the runs that fill the queue
          if (apiCode(e) === "queue_full") await this.suspend(new Date(this.clock().getTime() + 1000).toISOString());
          throw this.refusal(e);
        }
        this.apply(event(p, "child_started", { child_run_id: child.id }));
      }
      return {
        id: p.child,
        result: () => this.command(async () => {
          if (!this.result(p) && !this.unwind && !(await this.checkpoint())) await this.suspend();
          return this.value(p);
        }),
      };
    });
  }

  /**
   * Returns a recorded value. It is buffered: until an effect starts, nothing can
   * depend on it. An unwind that closes the function, or the end of the claim,
   * returns the value unrecorded, since no command can use it any more.
   */
  private marker<T>(name: string, value: (p?: Position) => T): T {
    if (running.getStore() !== this) throw new Error("ripwinkle: a workflow command was used inside a step");
    const make = (p?: Position) => outside(() => value(p));
    if (this.ended) return make();
    try {
      const p = this.take("marker", name, null);
      if (p && !this.result(p)) this.later(event(p, "marker", { value: make(p) }));
      return this.result(p) ? this.value(p) : make(p);
    } catch (e) {
      if (e !== exit && !(e instanceof Blocked)) throw e;
      // This cannot wait for the end of the claim, so the function runs on until
      // its next command.
      const blocked = outside(() => this.leaving(e));
      this.ended = true;
      void blocked.then(() => this.exited());
      return make();
    }
  }

  now(): Date {
    return new Date(this.marker("now", () => this.clock().toISOString()));
  }

  uuid(): string {
    return this.marker("uuid", (p) => {
      if (!p) return crypto.randomUUID();
      const id = sha256("uuid:" + this.key(p.seq)).subarray(0, 16);
      id[6] = (id[6]! & 0x0f) | 0x80; // version 8
      id[8] = (id[8]! & 0x3f) | 0x80;
      return id.toString("hex").replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-");
    });
  }

  random(): number {
    // 48 bits; no event: the order of the calls is the same in every replay
    return sha256(`random:${this.runId}:${this.randoms++}`).readUIntBE(0, 6) / 2 ** 48;
  }

  version(change: string): boolean {
    const name = "version:" + change;
    const next = this.pos.slice(this.low, this.unwind?.at_seq).find((p) => p?.started && !p.used);
    if (next && next.fp !== fingerprint("marker", name, null)) return false;
    return this.marker(name, () => true);
  }

  // Shadow replay

  /** Reports false if the function has not returned in time. */
  async rerun(flow: Workflow<any, any>, signal?: AbortSignal): Promise<boolean> {
    const limit = new AbortController();
    const stop = () => limit.abort();
    signal?.addEventListener("abort", stop, { once: true });
    const done = await Promise.race([
      this.execute(flow).then(() => true),
      delay(replayLimit, false, { signal: limit.signal }).catch(() => false),
    ]);
    stop();
    signal?.removeEventListener("abort", stop);
    this.ended = true; // one that is still running gets no further
    return done;
  }

  /** Ends a replay that has reached the end of its history. */
  private leave(what: string): never {
    this.replay!.past = what;
    this.ended = true;
    throw exit;
  }

  /** Says which command has no result. */
  private pending(): string {
    const fresh = this.issued.find((p) => !p.started);
    if (fresh) return `issues ${JSON.stringify(fresh.name)}`;
    const open = this.issued.findLast((p) => !p.done);
    return open ? `waits for ${JSON.stringify(open.name)}` : "waits";
  }

  /**
   * The commands that the history knows, in the order of the calls. An unwind
   * drops those that recorded nothing.
   */
  private commands(): Position[] {
    return this.issued.filter((p) => p.started && this.pos[p.seq] === p);
  }

  /**
   * Replays a run that is about to end like this. A difference means that a crash
   * could have changed the run, so it blocks a run in development. In production
   * the effects have happened, so the run only gets a flag.
   */
  private async verify(ending: Record<string, unknown>): Promise<void> {
    if (this.replay) {
      this.replay.ending = ending;
      this.ended = true;
      throw exit;
    }
    const difference = await this.difference(ending);
    if (!difference) return;
    if (this.development) throw new Blocked("the workflow is not deterministic: " + difference);
    this.logger.error("the workflow is not deterministic", { difference });
    ending.replay_difference = difference;
  }

  private async difference(ending: Record<string, unknown>): Promise<string> {
    if (this.refused) return ""; // the function has seen an answer that is not in the history
    const run = { ...this.task.run, cancel_reason: "" };
    const x = new Execution(null, silent, { ...this.task, run, events: [...this.history], next: "" });
    if (!(await x.rerun(this.flow, this.gone.signal))) {
      return this.gone.signal.aborted ? "" : "the replay does not end"; // the next call finds out
    }
    const { broken, past, ending: second } = x.replay!;
    if (broken) return broken;
    if (past) return `the replay ${past}, which the run did not`;
    if (!second) return "the replay does not return";
    const a = this.commands();
    const b = x.commands();
    for (let i = 0; i < Math.max(a.length, b.length); i++) {
      const p = a[i];
      const q = b[i];
      if (!q) return `the replay does not issue ${JSON.stringify(p!.name)}`;
      if (!p) return `only the replay issues ${JSON.stringify(q.name)}`;
      if (p.name !== q.name) return `command ${i} is ${JSON.stringify(p.name)}, and ${JSON.stringify(q.name)} in the replay`;
      if (p.fp !== q.fp) return `command ${i}, ${JSON.stringify(p.name)}, has another input in the replay`;
    }
    for (const field of Object.keys(ending).sort((a, b) => (a < b ? -1 : 1))) {
      // now and uuid give other values once the unwind has closed them
      if (field === "error" && this.unwind && this.unwind.reason !== "error") continue;
      const [one, two] = [ending[field], second[field]].map((v) => JSON.stringify(v) ?? "nothing");
      if (one !== two) return `${field} is ${one!.slice(0, 200)}, and ${two!.slice(0, 200)} in the replay`;
    }
    return "";
  }
}

/** Wraps what a step threw after its time limit. */
class TimedOut extends Error {
  constructor(cause: unknown) {
    super(asError(cause).message, { cause });
  }
}
