import { permanent, RipwinkleError } from "../../sdk-ts/src/index.ts";

export interface Message {
  role: "user" | "assistant";
  content: string | any[];
}

/** The parts of a Messages API response that the agent uses. */
export interface Answer {
  content: any[];
  stop_reason: string;
  usage: { input_tokens: number; output_tokens: number };
}

export interface Request {
  system: string;
  messages: Message[];
  tools: object[];
  max_tokens: number;
}

export type Model = (request: Request, signal: AbortSignal) => Promise<Answer>;

/** Follows a script, so that the example runs without an API key. */
export const fakeModel: Model = async ({ messages }) => {
  const usage = { input_tokens: 100, output_tokens: 50 };
  const use = (id: string, name: string, input: object): Answer => ({ content: [{ type: "tool_use", id, name, input }], stop_reason: "tool_use", usage });
  const turn = messages.filter((m) => m.role === "assistant").length;
  if (turn === 0) return use("toolu_fake_1", "lookup_order", { order_id: "1001" });
  const last = messages.at(-1)!.content[0];
  if (turn === 1) return use("toolu_fake_2", "issue_refund", { order_id: "1001", cents: JSON.parse(last.content).cents });
  const text = last.is_error ? "Order 1001 was not refunded: " + last.content : "Order 1001 is refunded.";
  return { content: [{ type: "text", text }], stop_reason: "end_turn", usage };
};

/** Calls the Claude API. */
export const claude = (model: string, apiKey: string): Model => async (request, signal) => {
  const res = await fetch("https://api.anthropic.com/v1/messages", {
    method: "POST",
    headers: { "x-api-key": apiKey, "anthropic-version": "2026-10-21", "content-type": "application/json" },
    body: JSON.stringify({ model, ...request }),
    signal,
  });
  const body: any = await res.json().catch(() => undefined);
  if (res.ok && body) return { content: body.content, stop_reason: body.stop_reason, usage: body.usage };
  const error = new RipwinkleError("model", `status ${res.status}: ${body?.error?.message ?? "no message"}`);
  const final = res.headers.get("x-should-retry") === "false" || (res.status >= 400 && res.status < 500 && ![408, 409, 429].includes(res.status));
  throw final ? permanent(error) : error;
};
