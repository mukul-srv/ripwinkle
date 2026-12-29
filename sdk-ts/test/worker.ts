// The worker process of server_test.go. An effect is a file with the key of its step.
import { appendFileSync, rmSync, writeFileSync } from "node:fs";
import { call, Client, ContinueAsNew, RipwinkleError, Worker, type Context, type StepInfo } from "../src/index.ts";

const { RIPWINKLE_URL, TARGET_URL, EFFECTS } = process.env as Record<string, string>;
const file = (key: string) => `${EFFECTS}/${key.replaceAll(":", "_")}`;
const effect = (name: string, step: StepInfo) => {
  writeFileSync(file(step.key), name);
  return name;
};
const undo = async (_: unknown, step: StepInfo) => rmSync(file(step.stepKey), { force: true });

async function trip(c: Context, input: { fail?: boolean; again?: boolean }) {
  if (input.again) throw new ContinueAsNew({ ...input, again: false });
  const started = Date.now();
  const out: unknown[] = await c.parallel([
    call("hotel", 1, (_, step) => effect("hotel", step), { undo }),
    call("car", 2, (_, step) => effect("car", step), { undo }),
    call("weather", 3, () => "sun", { readOnly: true }),
  ]);
  await c.sleep(20);
  const child = await c.startChild<string>("child", crypto.randomUUID());
  out.push(await child.result());
  const res = await c.http("pay", { method: "POST", url: TARGET_URL + "/pay", body: "10" }, {
    key: true, undoHttp: () => ({ method: "POST", url: TARGET_URL + "/refund", options: { key: true } }),
  });
  out.push(res.body.toString(), c.version("v2"), Date.now() >= started);
  if (input.fail) throw new RipwinkleError("no_seat", "the flight is full");
  return out;
}

const worker = new Worker(new Client(RIPWINKLE_URL!), { development: true });
worker.register("gap", (c: Context) => c.parallel([
  call("same", "write", () => process.env.RIPWINKLE_HOLD_READ === "1" ? new Promise<string>(() => {}) : "read", { readOnly: true }),
  call("same", "write", (_, step) => {
    appendFileSync(file("writes"), step.key + "\n");
    return "write";
  }),
]));
worker.register("trip", trip);
worker.register("child", (c: Context, id: string) => c.step("look", id, () => "seen", { readOnly: true }));
await worker.run();
