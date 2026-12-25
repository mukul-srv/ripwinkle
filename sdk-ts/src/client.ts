import { setTimeout as delay } from "node:timers/promises";
import { ApiError, RipwinkleError, type Failure } from "./errors.ts";
import { exact, millis, plain } from "./json.ts";

/** The state of a run. */
export interface Run {
  id: string;
  workflow: string;
  queue: string;
  status: "queued" | "running" | "waiting" | "succeeded" | "dead" | "cancelled" | "blocked" | "continued";
  input: any;
  output?: any;
  error?: Failure | null;
  crashes: number;
  cancel_reason?: string;
  parent_id?: string;
  created_at: string;
  finished_at?: string | null;
  dismissed_at?: string;
  /** In a summary, in place of input, output and error. */
  error_preview?: string;
}

/** Filters of a list of runs. All that are set apply together. */
export interface ListOptions {
  /** Any of these. */
  status?: Run["status"][];
  workflow?: string;
  queue?: string;
  /** The last that claimed the run. */
  worker?: string;
  parent?: string;
  concurrencyKey?: string;
  idempotencyKey?: string;
  /** A signal name, or "*" for any. */
  waitingFor?: string;
  createdAfter?: Date | string;
  createdBefore?: Date | string;
  /** Absent: both. */
  dismissed?: boolean;
  /** No input, output or error, but error_preview. */
  summary?: boolean;
  /** Of the previous page. */
  cursor?: string;
  /** Default 50, at most 500. */
  limit?: number;
}

/** Starts runs of a workflow at the times of a cron expression. */
export interface Schedule {
  /** Five fields or a descriptor such as "@daily", in UTC unless it starts with "TZ=". */
  cron: string;
  workflow: string;
  input?: unknown;
  /** Default "default". */
  queue?: string;
  overlap: "skip" | "allow";
  /** Absent: the current value stays. */
  paused?: boolean;
}

/** The whole configuration of a queue. An absent limit is no limit. */
export interface QueueConfig {
  maxRunning?: number;
  maxRunningPerKey?: number;
  maxDepth?: number;
  startsPerSecond?: number;
  paused?: boolean;
}

/** Times are in milliseconds. */
export interface StartOptions {
  /** Default "default"; for a child, the queue of its parent. */
  queue?: string;
  priority?: number;
  /** A second start with the same key returns the first run. */
  idempotencyKey?: string;
  concurrencyKey?: string;
  delay?: number;
  /** From now. */
  deadline?: number;
  maxCrashes?: number;
}

export interface StoredEvent {
  id?: number;
  seq: number | null;
  type: string;
  name?: string;
  data?: any;
  fp?: string;
}

/** The record of a run. Keep it as a JSON file, to test later versions of the workflow with replay. */
export interface History {
  run: Pick<Run, "id" | "workflow" | "input">;
  events: StoredEvent[];
}

export const startBody = (workflow: string, input: unknown, o: StartOptions) => ({
  workflow, input,
  queue: o.queue, priority: o.priority, idempotency_key: o.idempotencyKey, concurrency_key: o.concurrencyKey,
  delay_ms: o.delay && millis(o.delay), deadline_ms: o.deadline && millis(o.deadline), max_crashes: o.maxCrashes,
});

export interface Request {
  signal?: AbortSignal;
  timeout?: number;
  /** Infinity: until the signal. */
  tries?: number;
  reviver?: typeof exact;
}

/** Talks to a Ripwinkle server. */
export class Client {
  readonly url: string;
  readonly token: string;
  readonly fetch: typeof fetch;

  constructor(url: string, options: { token?: string; fetch?: typeof fetch } = {}) {
    this.url = new URL(url).href.replace(/\/+$/, "");
    this.token = options.token ?? "";
    this.fetch = options.fetch ?? ((input, init) => fetch(input, init));
  }

  /**
   * @internal Sends one request, again if the server cannot be reached or is not
   * able to answer. Each request of the protocol may be repeated.
   */
  async do(method: string, path: string, body?: object, { signal, timeout = 15_000, tries = 5, reviver }: Request = {}): Promise<any> {
    const raw = body && JSON.stringify(body);
    for (let n = 1; ; n++) {
      try {
        return await this.once(method, path, raw, AbortSignal.any([AbortSignal.timeout(timeout), ...(signal ? [signal] : [])]), reviver);
      } catch (e) {
        signal?.throwIfAborted();
        // fetch reports a lost connection as a TypeError
        const again = e instanceof ApiError ? e.status >= 500 : e instanceof TypeError || (e as Error).name === "TimeoutError";
        if (!again || n >= tries) throw e;
      }
      await delay(Math.random() * Math.min(100 * 2 ** Math.min(n, 10), 2000), undefined, { signal }).catch(() => signal?.throwIfAborted());
    }
  }

  private async once(method: string, path: string, body: string | undefined, signal: AbortSignal, reviver?: typeof exact): Promise<any> {
    const headers: Record<string, string> = { "Ripwinkle-Protocol": "1", "Content-Type": "application/json" };
    if (this.token) headers.Authorization = "Bearer " + this.token;
    const res = await this.fetch(this.url + path, { method, headers, body, signal, redirect: "manual" });
    const text = await res.text();
    let out: any;
    try {
      out = JSON.parse(text, reviver);
    } catch {
      out = undefined;
    }
    if (res.ok && out !== undefined) return out;
    throw new ApiError(res.status, out?.error?.code || "unexpected_response", out?.error?.message || `status ${res.status}`);
  }

  async start(workflow: string, input: unknown, options: StartOptions = {}): Promise<Run> {
    const idempotencyKey = options.idempotencyKey || crypto.randomUUID();
    return this.do("POST", "/v1/runs", startBody(workflow, plain(input, exact), { ...options, idempotencyKey }));
  }

  /** The run with this ID, also if it has continued as a new one. */
  async get(id: string): Promise<Run> {
    return this.do("GET", `/v1/runs/${encodeURIComponent(id)}`);
  }

  /** Sends a signal to a run. A repeat with the same key does nothing. */
  async signal(id: string, name: string, payload?: unknown, key: string = crypto.randomUUID()): Promise<void> {
    await this.do("POST", `/v1/runs/${encodeURIComponent(id)}/signals`, { name, payload: plain(payload, exact), idempotency_key: key });
  }

  /**
   * Asks a run to stop and compensate. With force, a run that no worker has is
   * ended at once without compensations.
   */
  async cancel(id: string, force = false): Promise<void> {
    await this.do("POST", `/v1/runs/${encodeURIComponent(id)}/cancel`, { force });
  }

  // The methods below return a whole number that a number cannot hold as
  // JSON.rawJSON, so that it can be sent back unchanged.

  /**
   * Runs a dead or blocked run again. A run whose deadline has passed needs a
   * new one, in milliseconds from now. It is sent only once, so that a repeat
   * cannot retry a run that has failed again.
   */
  async retry(id: string, options: { deadline?: number } = {}): Promise<Run> {
    const body = { deadline_ms: options.deadline !== undefined && options.deadline > 0 ? millis(options.deadline) : undefined };
    return this.do("POST", `/v1/runs/${encodeURIComponent(id)}/retry`, body, { tries: 1, reviver: exact });
  }

  /**
   * Starts a new run that keeps the results of a run below position fromSeq.
   * Without an input it keeps the input of that run. It is sent only once,
   * because a repeat would start a second run.
   */
  async fork(id: string, fromSeq: number, input?: unknown): Promise<Run> {
    const body = { from_seq: fromSeq, input: input === undefined ? undefined : plain(input, exact) };
    return this.do("POST", `/v1/runs/${encodeURIComponent(id)}/fork`, body, { tries: 1, reviver: exact });
  }

  /**
   * Takes a dead run out of the dead list and the counts. The server prunes it
   * after the retention time.
   */
  async dismiss(id: string): Promise<Run> {
    return this.do("POST", `/v1/runs/${encodeURIComponent(id)}/dismiss`, {}, { reviver: exact });
  }

  /** One page of runs, newest first. nextCursor is empty on the last page. */
  async list(options: ListOptions = {}): Promise<{ runs: Run[]; nextCursor: string }> {
    const time = (t?: Date | string) => (t instanceof Date ? t.toISOString() : t);
    const all = {
      status: options.status?.join(), workflow: options.workflow, queue: options.queue, worker: options.worker,
      parent: options.parent, concurrency_key: options.concurrencyKey, idempotency_key: options.idempotencyKey,
      waiting_for: options.waitingFor, cursor: options.cursor,
      created_after: time(options.createdAfter), created_before: time(options.createdBefore),
      dismissed: options.dismissed?.toString(), view: options.summary ? "summary" : undefined,
      limit: options.limit && String(options.limit),
    };
    const query = new URLSearchParams(Object.entries(all).filter((e): e is [string, string] => !!e[1]));
    const out = await this.do("GET", `/v1/runs?${query}`, undefined, { reviver: exact });
    return { runs: out.runs, nextCursor: out.next_cursor };
  }

  /** Creates or replaces the schedule with this name. */
  async setSchedule(name: string, schedule: Schedule): Promise<void> {
    const { cron, workflow, input, queue, overlap, paused } = schedule;
    await this.do("PUT", `/v1/schedules/${encodeURIComponent(name)}`, { cron, workflow, input: plain(input, exact), queue, overlap, paused });
  }

  async deleteSchedule(name: string): Promise<void> {
    await this.do("DELETE", `/v1/schedules/${encodeURIComponent(name)}`);
  }

  /** Replaces the configuration of a queue: what is not given is removed. */
  async setQueue(name: string, config: QueueConfig): Promise<void> {
    // JSON would turn NaN or Infinity into null, which removes the limit
    for (const v of Object.values(config)) {
      if (typeof v === "number" && !Number.isFinite(v)) throw new RipwinkleError("invalid", `${v} is not a limit`);
    }
    await this.do("PUT", `/v1/queues/${encodeURIComponent(name)}`, {
      max_running: config.maxRunning, max_running_per_key: config.maxRunningPerKey, max_depth: config.maxDepth,
      starts_per_second: config.startsPerSecond, paused: config.paused ?? false,
    });
  }

  /**
   * Waits until the run ends, follows ContinueAsNew and returns the output. A run
   * that did not succeed throws a RipwinkleError. A blocked run counts as ended,
   * with code "blocked".
   */
  async result<O = any>(id: string, signal?: AbortSignal): Promise<O> {
    // shortcut: polls, at most once per second; use the event stream when many
    // clients wait for long runs
    for (let pause = 50; ; pause = Math.min(pause * 1.5, 1000)) {
      const run: Run = await this.do("GET", `/v1/runs/${encodeURIComponent(id)}?follow=true`, undefined, { signal });
      if (run.status === "succeeded") return run.output;
      if (run.status === "dead" || run.status === "cancelled" || run.status === "blocked") {
        throw new RipwinkleError((run.status === "dead" && run.error?.code) || run.status, run.error?.message ?? `the run is ${run.status}`);
      }
      await delay(pause, undefined, { signal });
    }
  }

  /** The record of a run, finished or not. */
  async history(id: string): Promise<History> {
    const run = await this.get(id);
    const { events } = await this.do("GET", `/v1/runs/${encodeURIComponent(id)}/events`);
    if (!events?.length) throw new Error("ripwinkle: the server no longer has the events of this run");
    return { run, events };
  }
}
