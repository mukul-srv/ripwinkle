import { hostname } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import type { Client } from "./client.ts";
import { claimSlack, Execution, type Task, type Workflow } from "./context.ts";
import { ApiError } from "./errors.ts";
import { patchGlobals } from "./globals.ts";

const claimWait = 30_000;
const beatEvery = 10_000;
const maxClaim = 100;

/** The console is one. */
export interface Logger {
  warn(message: string, details: object): void;
  error(message: string, details: object): void;
}

export interface WorkerOptions {
  /** Default "default". */
  queue?: string;
  /** Runs at the same time, default 10. */
  concurrency?: number;
  /**
   * How long running steps may go on after the signal of run, in milliseconds,
   * before their own signals abort too. Default 30 s.
   */
  shutdownTimeout?: number;
  logger?: Logger;
  /**
   * Blocks a run whose workflow function is not deterministic. Every run is
   * replayed in memory before it ends, to find that out. Without development a
   * difference is logged and recorded with the run.
   */
  development?: boolean;
}

/** Executes runs of the workflows that are registered with it. */
export class Worker {
  private readonly client: Client;
  private readonly options: Required<WorkerOptions>;
  private readonly id = `${hostname()}-${crypto.randomUUID()}`;
  private readonly flows = new Map<string, Workflow<any, any>>();
  private readonly held = new Map<string, Execution>(); // by run ID

  constructor(client: Client, options: WorkerOptions = {}) {
    this.client = client;
    this.options = {
      queue: options.queue ?? "default", concurrency: options.concurrency ?? 10, shutdownTimeout: options.shutdownTimeout ?? 30_000,
      logger: options.logger ?? console, development: options.development ?? false,
    };
    patchGlobals();
  }

  /** Adds a workflow. Call it before run. */
  register<I, O>(name: string, workflow: Workflow<I, O>): void {
    this.flows.set(name, workflow);
  }

  /**
   * Claims and executes runs until the signal aborts. Then it lets the running
   * steps finish and gives the unfinished runs back. It throws if the server
   * refuses this worker.
   */
  async run(signal: AbortSignal = new AbortController().signal): Promise<void> {
    if (this.flows.size === 0) throw new Error("ripwinkle: no workflow is registered");
    const beating = new AbortController();
    const heart = this.beat(beating.signal);
    const runs = new Set<Promise<void>>();
    const stopped = new Promise<void>((resolve) => {
      if (signal.aborted) resolve();
      signal.addEventListener("abort", () => resolve(), { once: true });
    });
    try {
      while (!signal.aborted) {
        const free = Math.min(this.options.concurrency - runs.size, maxClaim);
        if (free <= 0) {
          await Promise.race([stopped, ...runs]);
          continue;
        }
        try {
          for (const task of await this.claim(free, signal)) {
            const run: Promise<void> = this.execute(task).finally(() => runs.delete(run));
            runs.add(run);
          }
        } catch (e) {
          if (signal.aborted) break;
          if (e instanceof ApiError && e.status < 500 && e.status !== 429) throw e;
          this.options.logger.warn("claim", { error: e });
          await Promise.race([stopped, delay(1000)]);
        }
      }
    } finally {
      for (const x of this.held.values()) x.stop(false);
      const hurry = setTimeout(() => this.held.forEach((x) => x.stop(true)), this.options.shutdownTimeout);
      await Promise.all(runs);
      clearTimeout(hurry);
      beating.abort();
      await heart;
    }
  }

  private async execute(task: Task): Promise<void> {
    const x = new Execution(this.client, this.options.logger, task, this.options.development);
    this.held.set(task.run.id, x);
    await x.execute(this.flows.get(task.run.workflow)!);
    if (this.held.get(task.run.id) === x) this.held.delete(task.run.id); // or it has been claimed again
  }

  private async claim(free: number, signal: AbortSignal): Promise<Task[]> {
    const body = { worker_id: this.id, queue: this.options.queue, workflows: [...this.flows.keys()].sort((a, b) => (a < b ? -1 : 1)), max: free, wait_ms: claimWait };
    return (await this.client.do("POST", "/v1/worker/claim", body, { signal, timeout: claimWait + claimSlack, tries: 1 })).tasks ?? [];
  }

  /**
   * Renews the leases. A beat without runs matters too: it makes the server take
   * back runs whose claim answer was lost.
   */
  private async beat(signal: AbortSignal): Promise<void> {
    for (let pause = beatEvery; ; ) {
      await delay(pause, undefined, { signal }).catch(() => {});
      if (signal.aborted) return;
      pause = beatEvery;
      try {
        await this.heartbeat(signal);
      } catch (e) {
        if (signal.aborted) return;
        this.options.logger.warn("heartbeat", { error: e });
        pause = 1000;
      }
    }
  }

  private async heartbeat(signal: AbortSignal): Promise<void> {
    const held = new Map(this.held);
    const leases = [...held].map(([id, x]) => ({ run_id: id, epoch: x.task.epoch }));
    const sent = performance.now();
    const out: { lost?: string[]; unwind?: { run_id: string }[] } =
      await this.client.do("POST", "/v1/worker/heartbeat", { worker_id: this.id, leases }, { signal, timeout: beatEvery, tries: 1 });
    for (const id of out.lost ?? []) {
      held.get(id)?.lose();
      held.delete(id);
    }
    for (const x of held.values()) x.extend(sent);
    for (const { run_id } of out.unwind ?? []) held.get(run_id)?.requestUnwind();
  }
}
