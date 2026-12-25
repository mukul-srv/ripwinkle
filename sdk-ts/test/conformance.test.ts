import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { Execution, silent, type Task } from "../src/context.ts";
import { failure } from "../src/errors.ts";
import { Client, ContinueAsNew, call, permanent, RipwinkleError, type Call, type Context, type HttpOptions, type StepInfo } from "../src/index.ts";
import { fingerprint, plain } from "../src/json.ts";

const read = (file: string) => JSON.parse(readFileSync(new URL("../../testdata/conformance/" + file, import.meta.url), "utf8"));
const far = "2099-01-01T00:00:00Z";

test("fingerprints", () => {
  for (const v of read("fingerprints.json")) assert.equal(fingerprint(v.kind, v.name, v.input), v.fp, JSON.stringify(v));
});

/** Records the calls of a worker and answers them like the server. */
class Script {
  calls: [string, any][] = [];
  private id = 1000;
  private tc: any;

  constructor(tc: any) {
    this.tc = tc;
  }

  fetch = async (url: any, init?: RequestInit): Promise<Response> => {
    const { pathname, searchParams } = new URL(url);
    const name = pathname.split("/").at(-1)!;
    if (name === "history") {
      const n = searchParams.get("cursor")!.length;
      const { pages } = this.tc.task;
      return Response.json({ events: pages[n - 1], next: n === pages.length ? "" : "x".repeat(n + 1) });
    }
    const { epoch: _, ...body } = JSON.parse(init!.body as string);
    this.calls.push([name, body]);
    if (name === "children") return Response.json({ id: "child-1" });
    if (!body.events) return Response.json({});
    const events = body.events.map((e: any) => {
      const data = { ...e.data };
      if (e.type === "unwind_started") Object.assign(data, this.tc.unwind);
      if (e.type === "step_attempt_failed") data.retry_at = far;
      if (e.type === "sleep_started") data.wake_at ??= far;
      if (e.type === "signal_waiting" && data.timeout_ms) data.timeout_at = far;
      delete e.data.started_at;
      delete e.data.retry_delay_ms;
      if (e.type === "marker" && e.name === "now") e.data.value = "now";
      if (e.type === "sleep_started" && e.name !== "sleep") delete e.data.delay_ms; // the random pause of an undo by HTTP
      return { ...e, id: ++this.id, data };
    });
    return Response.json({ events });
  };

  private undo = async (result: any, { key, stepKey }: StepInfo, more: object = {}) => {
    this.calls.push(["undo", { key, step_key: stepKey, known: result !== undefined, ...more }]);
  };

  private call(o: any): Call<any> {
    return call(o.name, o.input ?? null, async (_, step) => {
      if (!o.fail) return step.key;
      const e = new RipwinkleError(o.fail.code, o.fail.message);
      throw o.fail.permanent ? permanent(e) : e;
    }, {
      readOnly: o.mode === "readOnly",
      atMostOnce: o.mode === "atMostOnce",
      check: o.mode === "check" ? async () => (o.found ? { result: o.found } : undefined) : undefined,
      undo: o.undo && ((result, step) => this.undo(result, step, result === undefined ? {} : { result })),
      undoHttp: o.undoHttp && (() => ({ ...o.undoHttp, options: { key: true } })),
    });
  }

  private async one(c: Context, o: any): Promise<any[]> {
    switch (o.op) {
      case "step": {
        const s = this.call(o);
        return [await c.step(s.name, s.input, (_, step) => s.run(step), s.options)];
      }
      case "parallel":
        return c.parallel(o.steps.map((s: any) => this.call(s)));
      case "sleep":
        await c.sleep(o.ms);
        return ["slept"];
      case "until":
        await c.sleepUntil(new Date(o.time));
        return ["slept"];
      case "signal":
        return [await c.waitSignal(o.name, o.timeout)];
      case "child":
        return [await (await c.startChild(o.workflow, o.input)).result()];
      case "now": {
        const now = c.now();
        return o.show ? [now.getTime()] : [];
      }
      case "uuid": {
        const id = c.uuid();
        return o.hide ? [] : [id];
      }
      case "version":
        return this.run(c, c.version(o.change) ? o.then : o.else);
      case "http": {
        const options: HttpOptions = {
          key: o.key,
          check: o.check && (async () => (o.check === "found" ? { result: { status: 201, body: Buffer.from("found") } } : undefined)),
          undo: o.undo && this.undo,
        };
        const r = await c.http(o.name, o.request, options);
        return [r.status, r.body.toString()];
      }
      case "continue":
        throw new ContinueAsNew(o.input);
      case "throw":
        throw new RipwinkleError(o.code, o.message);
    }
    throw new Error("unknown op " + o.op);
  }

  async run(c: Context, program: any[]): Promise<any[]> {
    const out: any[] = [];
    for (const o of program) {
      try {
        out.push(...(await this.one(c, o)));
      } catch (e) {
        if (!o.catch) throw e;
        out.push("caught " + failure(e).code);
      }
    }
    return out;
  }
}

/** Sorts the results of parallel steps, which are stored one by one. */
function inOrder(calls: [string, any][]) {
  const seq = ([, body]: [string, any]) =>
    body.events?.length === 1 && /^step_(completed|failed|attempt_failed)$/.test(body.events[0].type) ? body.events[0].seq : -1;
  for (let i = 1; i < calls.length; i++) {
    for (let j = i; j > 0 && seq(calls[j]!) >= 0 && seq(calls[j - 1]!) > seq(calls[j]!); j--) [calls[j - 1], calls[j]] = [calls[j]!, calls[j - 1]!];
  }
  return calls;
}

for (const tc of read("histories.json")) {
  test(tc.name, { timeout: 20_000 }, async () => {
    const s = new Script(tc);
    const { pages, cancel_reason, ...rest } = tc.task;
    const task: Task = {
      ...rest, epoch: 1, lease_ms: 60_000, next: pages ? "x" : "",
      run: { id: "run-1", workflow: "program", input: null, lease_until: new Date(Date.now() + 60_000).toISOString(), cancel_reason },
    };
    const client = new Client("http://conformance.test", { fetch: s.fetch as typeof fetch });
    await new Execution(client, silent, task, true).execute((c) => s.run(c, tc.program));
    assert.deepEqual(plain(inOrder(s.calls)), tc.want);
  });
}
