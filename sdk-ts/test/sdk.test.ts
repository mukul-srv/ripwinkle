import assert from "node:assert/strict";
import { setTimeout as pause } from "node:timers/promises";
import { test } from "node:test";
import { Execution, silent, type Workflow } from "../src/context.ts";
import { Client, codeOf, replay, tx, type StoredEvent } from "../src/index.ts";

/** Runs one claim of a new run against a server that accepts everything. */
async function claim(flow: Workflow<any, any>, development = true) {
  const events: StoredEvent[] = [];
  let last: any;
  const answer = async (url: any, init?: RequestInit) => {
    const body = JSON.parse(init!.body as string);
    last = { call: String(url).split("/").at(-1), ...body };
    const stored = (body.events ?? []).map((e: StoredEvent, i: number) => ({ ...e, id: events.length + i + 1 }));
    events.push(...stored);
    return Response.json({ events: stored });
  };
  const run = { id: "run-1", workflow: "w", input: null, lease_until: new Date(Date.now() + 60_000).toISOString() };
  const x = new Execution(new Client("http://x.test", { fetch: answer as typeof fetch }), silent, { run, epoch: 1, lease_ms: 60_000 }, development);
  await x.execute(flow);
  return { last, history: { run, events } };
}

test("clocks and random values are the same in a replay", async () => {
  const flow: Workflow<null, any> = async (c) => {
    const out = [Date.now(), new Date().toISOString(), Math.random(), crypto.randomUUID(), c.random(), performance.now()];
    return [...out, await c.step("s", null, () => Math.random() < 2)];
  };
  const { last, history } = await claim(flow);
  assert.equal(last.status, "succeeded", JSON.stringify(last));
  await replay(history, flow);
  assert.notEqual(Math.random(), Math.random());
});

test("timers and fetch are refused in a workflow, and work in a step", async () => {
  for (const f of [() => setTimeout(() => {}, 1), () => fetch("http://x.test"), () => pause(1)]) {
    assert.equal((await claim(async () => { await f(); })).last.status, "dead");
  }
  const { last } = await claim((c) => c.step("s", null, async () => { await pause(1); return new Date(0).getTime(); }));
  assert.equal(last.output, 0);
});

test("a command inside a step fails", async () => {
  const { last } = await claim((c) => c.step("s", null, () => c.step("t", null, () => 1), { retry: { attempts: 1 } }));
  assert.match(last.error.message, /inside a step/);
});

test("two commands at the same time fail", async () => {
  const { last } = await claim((c) => Promise.all([c.step("s", null, () => 1), c.step("t", null, () => 2)]));
  assert.match(last.error.message, /await each/);
});

test("a command that is not awaited fails the run", async () => {
  const { last } = await claim(async (c) => void c.step("s", null, () => pause(5)));
  assert.match(last.error.message, /await every command/);
});

test("the end of a claim cannot be caught", async () => {
  let caught = false;
  const { last } = await claim(async (c) => {
    try {
      await c.sleep(5);
    } catch {
      caught = true;
    } finally {
      caught = true;
    }
  });
  assert.equal(last.call, "suspend");
  assert.equal(caught, false);
});

test("development finds a workflow that is not deterministic", async () => {
  let n = 0;
  const flow: Workflow<null, any> = (c) => c.step("s", n++, () => 1);
  assert.match((await claim(flow)).last.error.message, /not deterministic/);
  const { last } = await claim(flow, false);
  assert.equal(last.status, "succeeded");
  assert.ok(last.replay_difference);
});

test("a result that the workflow changes does not change the history", async () => {
  const { last } = await claim(async (c) => {
    const list = await c.step("s", null, () => [1]);
    list.push(2);
    return list;
  });
  assert.deepEqual([last.status, last.output], ["succeeded", [1, 2]]);
});

test("replay refuses a changed workflow", async () => {
  const { history } = await claim((c) => c.step("s", 1, () => 1));
  await replay(history, (c) => c.step("s", 1, () => assert.fail("a step ran")));
  await assert.rejects(replay(history, (c) => c.step("s", 2, () => 1)), (e) => codeOf(e) === "blocked");
});

test("tx commits the effect with its key, and rolls back a failure", async () => {
  const log: string[] = [];
  const db = {
    async query(q: string | { text: string }) { log.push((typeof q === "string" ? q : q.text).trim().split(/\s/)[0]!.toUpperCase()); return { rows: [{ key: "k" }] as any[] }; },
    release() { log.push("release"); },
  };
  const pool = { connect: async () => db };
  const step = { key: "k", stepKey: "k", signal: new AbortController().signal };
  assert.equal(await tx(step, pool as any, async () => 7), 7);
  assert.deepEqual([log[0], log.at(-2), log.at(-1)], ["BEGIN", "COMMIT", "release"]);
  log.length = 0;
  await assert.rejects(tx(step, pool as any, async () => { throw new Error("no"); }), /no/);
  assert.deepEqual(log.slice(-2), ["ROLLBACK", "release"]);
});
