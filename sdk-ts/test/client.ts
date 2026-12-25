// The client operations against a real server, run by server_test.go.
import assert from "node:assert/strict";
import { ApiError, Client, Worker } from "../src/index.ts";

const client = new Client(process.env.RIPWINKLE_URL!);
let broken = true;
const worker = new Worker(client, { logger: { warn() {}, error() {} } });
worker.register("job", (c, _: unknown) =>
  c.step("s", null, () => {
    if (broken) throw new Error("broken");
    return "ok";
  }, { retry: { attempts: 1 } }));
const stop = new AbortController();
const working = worker.run(stop.signal);

const first = await client.start("job", 1);
await assert.rejects(client.result(first.id));
const second = await client.start("job", 2);
await assert.rejects(client.result(second.id));
const list = async (o: Parameters<Client["list"]>[0]) => (await client.list(o)).runs.map((r) => r.id);

assert.ok((await client.dismiss(second.id)).dismissed_at);
assert.deepEqual(await list({ dismissed: true }), [second.id]);
assert.deepEqual(await list({ dismissed: false, status: ["dead", "blocked"] }), [first.id]);
const workerId = (await client.get(first.id) as any).worker_id;
assert.deepEqual(await list({
  workflow: "job", queue: "default", worker: workerId,
  createdAfter: new Date(Date.parse(first.created_at) - 3_600_000), createdBefore: second.created_at,
}), [first.id]);
for (const o of [{ parent: first.id }, { concurrencyKey: "none" }, { idempotencyKey: "none" }, { waitingFor: "*" }]) {
  assert.deepEqual(await list(o), [], JSON.stringify(o));
}
const page = await client.list({ summary: true, limit: 1 });
assert.deepEqual([page.runs[0]!.id, page.runs[0]!.input, page.runs[0]!.error, !!page.runs[0]!.error_preview], [second.id, undefined, undefined, true]);
assert.deepEqual(await list({ cursor: page.nextCursor }), [first.id]);

broken = false;
await client.retry(first.id, { deadline: 3_600_000 });
assert.equal(await client.result(first.id), "ok");

const digits = "12345678901234567890";
const big = { n: JSON.rawJSON(digits) };
const exactly = (v: unknown) => assert.equal(JSON.stringify(v), `{"n":${digits}}`);
const fork = await client.fork(first.id, 0, big);
exactly(fork.input);
await client.result(fork.id);
assert.equal((await client.fork(first.id, 1)).input, 1);
// what was read goes back unchanged
await client.start("job", fork.input, { idempotencyKey: "big" });
exactly((await client.list({ idempotencyKey: "big" })).runs[0]!.input);

const schedule = async (paused?: boolean) => {
  await client.setSchedule("nightly", { cron: "@yearly", workflow: "job", input: big, overlap: "skip", paused });
  const text = await (await fetch(client.url + "/v1/schedules", { headers: { "Ripwinkle-Protocol": "1" } })).text();
  assert.ok(text.includes(digits), text);
  return JSON.parse(text).schedules[0].paused;
};
assert.equal(await schedule(true), true);
assert.equal(await schedule(), true);
assert.equal(await schedule(false), false);
await client.deleteSchedule("nightly");
await assert.rejects(client.deleteSchedule("nightly"), (e) => e instanceof ApiError && e.code === "not_found");

await client.setQueue("slow", { maxRunning: 2, startsPerSecond: 1.5, paused: true });
const { queues } = await client.do("GET", "/v1/queues");
assert.deepEqual(queues.find((q: any) => q.name === "slow"), { name: "slow", max_running: 2, starts_per_second: 1.5, paused: true });
await assert.rejects(client.setQueue("slow", { maxDepth: 0 }), (e) => e instanceof ApiError && e.code === "invalid");
await assert.rejects(client.setQueue("slow", { startsPerSecond: Number.NaN }), /invalid|not a/);

stop.abort();
await working;
