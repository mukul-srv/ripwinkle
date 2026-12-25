# Agent

An AI agent that looks up an order and refunds it after a person approves. Every model call and tool call is a durable step: kill the worker at any time, start it again, and the conversation goes on without a second refund.

It needs Node 24 and a Ripwinkle server at `RIPWINKLE_URL` (default `http://127.0.0.1:7233`). The default model is a script, so no API key is needed.

```
node main.ts worker
node main.ts start "Refund order 1001, the lamp arrived broken."
node main.ts approve <run> <tool call>
```

The worker prints the last command with its values. Kill the worker while it waits, or at any other time, to see the run continue.

To use Claude, start the worker with `ANTHROPIC_API_KEY` and `AGENT_MODEL=claude-opus-5-6`. That costs money. A crash during a model call can pay for that call twice; a recorded answer is never asked for again. The agent stops when it has used its token budget (`budget` in the input).

`go test ./examples/agent` kills the worker process before and after every call that it makes to the server.
