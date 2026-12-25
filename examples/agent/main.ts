import { Client, Worker } from "../../sdk-ts/src/index.ts";
import { agent, type Goal } from "./agent.ts";
import { claude, fakeModel } from "./model.ts";

const env = process.env;
const client = new Client(env.RIPWINKLE_URL || "http://127.0.0.1:7233", { token: env.RIPWINKLE_TOKEN });
const [command, ...args] = process.argv.slice(2);

if (command === "worker") {
  if (env.AGENT_MODEL && !env.ANTHROPIC_API_KEY) throw new Error("AGENT_MODEL needs ANTHROPIC_API_KEY");
  const model = env.AGENT_MODEL ? claude(env.AGENT_MODEL, env.ANTHROPIC_API_KEY!) : fakeModel;
  const worker = new Worker(client, { development: true });
  worker.register("agent", agent(model, env.AGENT_LEDGER || "refunds"));
  const stop = new AbortController();
  process.once("SIGINT", () => stop.abort());
  await worker.run(stop.signal);
} else if (command === "start" && args.length === 1) {
  const run = await client.start("agent", { goal: args[0]! } satisfies Goal);
  console.log("run", run.id);
  console.log(await client.result(run.id));
} else if ((command === "approve" || command === "deny") && args.length === 2) {
  // the key makes a second answer to the same question do nothing
  await client.signal(args[0]!, "approve:" + args[1], { approved: command === "approve" }, "approve:" + args[1]);
} else {
  console.error('usage: node main.ts worker | start "<goal>" | approve <run> <tool call> | deny <run> <tool call>');
  process.exitCode = 2;
}
