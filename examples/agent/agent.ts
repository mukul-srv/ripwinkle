import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { RipwinkleError, type Context } from "../../sdk-ts/src/index.ts";
import type { Message, Model } from "./model.ts";

export interface Goal {
  goal: string;
  /** Tokens that all model calls together may use, default 50,000. */
  budget?: number;
}

const system = "You help the support team of a lamp shop. Look an order up before you refund it. A person approves every refund.";
const maxAnswer = 16_000;

const tools = [
  {
    name: "lookup_order", description: "Returns an order with its price in cents.",
    input_schema: { type: "object", properties: { order_id: { type: "string" } }, required: ["order_id"] },
  },
  {
    name: "issue_refund", description: "Refunds an order, at most once in a conversation. It waits for the approval of a person.",
    input_schema: { type: "object", properties: { order_id: { type: "string" }, cents: { type: "integer", minimum: 1 } }, required: ["order_id", "cents"] },
  },
];

const orders = new Map([["1001", { id: "1001", item: "lamp", cents: 4200 }], ["1002", { id: "1002", item: "shade", cents: 1500 }]]);

/** Stands for a payment provider: a second refund with the same key returns the first. */
function refund(ledger: string, key: string, order: string, cents: number) {
  mkdirSync(ledger, { recursive: true });
  const file = join(ledger, key.replaceAll(":", "_") + ".json");
  try {
    writeFileSync(file, JSON.stringify({ order, cents }), { flag: "wx" });
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
  }
  return JSON.parse(readFileSync(file, "utf8"));
}

/** The answer to a tool call that the model can correct. */
class Refused extends Error {}

/**
 * An agent as a workflow. Every model call and tool call is a step, so after a
 * crash the conversation continues where it was, and no recorded call is made
 * or paid again.
 */
export const agent = (model: Model, ledger: string) => async (c: Context, { goal, budget = 50_000 }: Goal): Promise<string> => {
  const messages: Message[] = [{ role: "user", content: goal }];
  const refunded = new Set<string>();
  let used = 0;

  async function useTool(id: string, name: string, input: any): Promise<unknown> {
    // the model wrote the input, so nothing in it is trusted
    const order = orders.get(input?.order_id);
    if (name === "lookup_order") return c.step(name, input, () => order ?? { error: "no such order" }, { readOnly: true });
    if (name !== "issue_refund") throw new Refused(`there is no tool ${name}`);
    const { cents } = input;
    if (!order) throw new Refused("no such order");
    if (!Number.isInteger(cents) || cents < 1 || cents > order.cents) throw new Refused(`cents must be from 1 to ${order.cents}`);
    if (refunded.has(order.id)) throw new Refused("the order is refunded already");
    await c.step("ask for approval", id, () => console.log(`Refund ${cents} cents for order ${order.id}?  node main.ts approve|deny ${c.runId} ${id}`), { readOnly: true });
    const answer = await c.waitSignal<{ approved?: boolean } | null>("approve:" + id);
    if (answer?.approved !== true) throw new Refused("a person denied it");
    const result = await c.step(name, { order: order.id, cents }, (_, step) => refund(ledger, step.key, order.id, cents));
    refunded.add(order.id);
    return result;
  }

  for (;;) {
    // The input of the next call is counted only after it.
    const left = budget - used;
    if (left <= 0) throw new RipwinkleError("budget", `the agent has used ${used} of ${budget} tokens`);
    const request = { system, messages, tools, max_tokens: Math.min(left, maxAnswer) };
    // a crash during the call can pay for it twice; atMostOnce would fail the run instead
    const answer = await c.step("model", request, (_, step) => model(request, step.signal), { timeout: 600_000 });
    used += answer.usage.input_tokens + answer.usage.output_tokens;
    if (answer.stop_reason === "end_turn") return answer.content.filter((b) => b.type === "text").map((b) => b.text).join("");
    if (answer.stop_reason !== "tool_use") throw new RipwinkleError("model_stopped", `the model stopped: ${answer.stop_reason}`);

    const results: object[] = [];
    for (const { id, name, input } of answer.content.filter((b) => b.type === "tool_use")) {
      try {
        results.push({ type: "tool_result", tool_use_id: id, content: JSON.stringify(await useTool(id, name, input)) });
      } catch (e) {
        if (!(e instanceof Refused)) throw e;
        results.push({ type: "tool_result", tool_use_id: id, content: e.message, is_error: true });
      }
    }
    messages.push({ role: "assistant", content: answer.content }, { role: "user", content: results });
  }
};
