# Ripwinkle

A durable workflow engine. A workflow is an ordinary Go or TypeScript function made of named steps. Kill a worker at any point and another one continues the run from the last recorded step.

- One server binary. Postgres holds all state; Redis is optional and only wakes things up sooner.
- Retries with backoff, timeouts, durable sleep, signals (human approval), child workflows, parallel steps, compensations (sagas), continue-as-new, cron schedules, priorities, concurrency and rate limits, a dead-letter queue.
- Fork a run from any step, and replay recorded histories against new code before deploying it.
- HTTP calls made by the engine itself, so that a worker crash cannot lose or repeat one.
- A web dashboard, Prometheus metrics and OpenTelemetry traces.

## Install

Each [release](https://github.com/mukul-srv/ripwinkle/releases) has:

- the server as a binary for Linux, macOS and Windows, with `SHA256SUMS`;
- a container image, `ghcr.io/mukul-srv/ripwinkle`;
- the TypeScript SDK on npm: `npm install ripwinkle`.

The Go SDK needs no more than the module: `go get github.com/mukul-srv/ripwinkle/sdk`.

## Quickstart

You need Docker and Go 1.27.

```sh
git clone https://github.com/mukul-srv/ripwinkle
cd ripwinkle
docker compose --profile server up -d --build --wait
```

This starts Postgres, Redis and the server. Open http://127.0.0.1:7233 for the recovery walkthrough or go straight to the [dashboard](http://127.0.0.1:7233/dashboard.html). The local Compose token is `ripwinkle-dev`.

Now run the example order saga, which reserves stock, charges a card and ships:

```sh
export RIPWINKLE_TOKEN=ripwinkle-dev
export RIPWINKLE_DSN=postgres://ripwinkle:ripwinkle@127.0.0.1:55432/ripwinkle
go run ./examples/order "1 Main St"   # 2 lamp for 2500 cents
go run ./examples/order ""            # fails to ship: the card is refunded, the stock returned
```

Here `RIPWINKLE_DSN` is the database of the example shop, for its own tables. Workers reach the engine over HTTP only. Both runs are on the dashboard, step by step.

The default token and passwords are for your own machine. The ports listen on `127.0.0.1` only; set `RIPWINKLE_ADMIN_TOKEN` and your own database password before anything else can reach them.

To run the server without its container: `go run ./cmd/ripwinkle serve -dsn "$RIPWINKLE_DSN"`. Without tokens it listens on loopback only.

`docker compose --profile server down -v` removes everything.

## Go

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	ripwinkle "github.com/mukul-srv/ripwinkle/sdk"
)

func greet(c *ripwinkle.Context, name string) (string, error) {
	greeting, err := ripwinkle.Step(c, "compose", name, func(ctx context.Context, name string) (string, error) {
		// pass ripwinkle.Key(ctx) to any API that accepts an idempotency key
		return "Hello, " + name, nil
	})
	if err != nil {
		return "", err
	}
	// holds no worker while it waits, and survives restarts
	if err := c.Sleep(2 * time.Second); err != nil {
		return "", err
	}
	return greeting, nil
}

func main() {
	ctx := context.Background()
	client := ripwinkle.NewClient("http://127.0.0.1:7233", os.Getenv("RIPWINKLE_TOKEN"))

	worker := ripwinkle.NewWorker(client, ripwinkle.WorkerOptions{Queue: "greetings", Development: true})
	ripwinkle.Register(worker, "greet", greet)
	go func() { log.Fatal(worker.Run(ctx)) }()

	run, err := client.Start(ctx, "greet", "Ada", ripwinkle.StartOptions{Queue: "greetings"})
	if err != nil {
		log.Fatal(err)
	}
	var out string
	if err := client.Result(ctx, run.ID, &out); err != nil {
		log.Fatal(err)
	}
	fmt.Println(out)
}
```

[`examples/order`](examples/order) is a complete saga with `TxStep` and compensations. `ripwinkle.Torture` runs one of your workflows against a server and crashes it before and after every server call, and `ripwinkle.Replay` checks new code against a recorded history.

## TypeScript

Node 24, `npm install ripwinkle`. The source is in [`sdk-ts`](sdk-ts). To run this example from a clone, without installing, save it as `greet.ts` in the repository root and run `node greet.ts`.

```ts
import { Client, Worker, type Context } from "./sdk-ts/src/index.ts";

const greet = async (c: Context, name: string) => {
  // step.key is the idempotency key
  const greeting = await c.step("compose", name, (name, step) => `Hello, ${name}`);
  await c.sleep(2000);
  return greeting;
};

const client = new Client("http://127.0.0.1:7233", { token: process.env.RIPWINKLE_TOKEN });
const worker = new Worker(client, { queue: "greetings-ts", development: true });
worker.register("greet", greet);
const stop = new AbortController();
const working = worker.run(stop.signal);

const run = await client.start("greet", "Ada", { queue: "greetings-ts" });
console.log(await client.result(run.id));
stop.abort();
await working;
```

[`examples/agent`](examples/agent) is an AI agent in which every model and tool call is a step, with a token budget and a human approval before a refund. It uses a scripted fake model unless you give it an API key.

## Client methods

| Go | TypeScript | Does |
|---|---|---|
| `Start`, `Get`, `Result` | `start`, `get`, `result`, `history` | Start a run, read it, wait for its output |
| `Signal`, `Cancel` | `signal`, `cancel` | Send a signal; stop a run and compensate |
| `Retry`, `Fork`, `Dismiss` | `retry`, `fork`, `dismiss` | Run a dead or blocked run again; start a new run from a step; set a dead run aside |
| `List` | `list` | One page of runs, with filters and a summary view |
| `SetSchedule`, `DeleteSchedule` | `setSchedule`, `deleteSchedule` | Cron schedules; without `paused`, a schedule stays paused or active |
| `SetQueue` | `setQueue` | Replace the limits of a queue, or pause it |

In TypeScript, `retry`, `fork`, `dismiss` and `list` return a whole number above 2^53 as `JSON.rawJSON`, so it can be sent back unchanged. `get`, `result`, `history` and workflow code round it.

## Effect modes

A step's *result* is recorded once. Its *side effect* happens before that record is committed, so a crash can leave the engine not knowing whether it happened. Each step says how to deal with that.

| Mode | For | What you get |
|---|---|---|
| `TxStep` (Go), `tx` inside a step (TypeScript) | effects in your own Postgres | Exactly once. The result is stored in the same transaction as the effect, in a `ripwinkle_effects` table in your database |
| Idempotency key (default) | APIs that accept a key | Once, as long as the API honours the key. Without that, the effect can happen again after a crash |
| `WithCheck` / `check` | APIs where the effect can be looked up | Once, unless a stalled worker acts after the check. The step's context is cancelled when its lease is lost, which narrows that window |
| `AtMostOnce` / `atMostOnce` | everything else | Never twice. An unknown outcome fails the step, and a person decides |

`ReadOnly` marks a step without side effects: it may be repeated, added or removed freely.

`HTTPStep` (`c.http` in TypeScript) goes further for HTTP. The worker only records the request, and the engine sends it: it commits "sending" before the first byte, and saves each answer to a local spool before the database. A worker crash then has no effect on the call. What is left is the engine's own machine dying, or the network failing, after the first byte was sent and before the answer arrived. By default such a call is reported as unknown and not sent again; with an idempotency key or a check it can be resolved. Calls go only to hosts listed in `RIPWINKLE_HTTP_ALLOW`.

## Replay and effect contract v1

This version describes the workflow compatibility rules, not the package version. The [shared histories](testdata/conformance/histories.json) are executable examples for both SDKs.

- Commands match by kind, name and canonical JSON input. Keep large identifiers as strings: a JavaScript number can lose digits before fingerprinting. Changing callback code alone does not change that fingerprint.
- A live read-only position cannot replace a write. A missing parallel read may fill an empty slot only if the recorded matching effect is also accounted for in the batch. Incompatible histories block instead of assigning an old effect a new key.
- A recorded undo obligation needs its handler during unwind. If it is gone, deploy compatible code before retrying. Never mark a write read-only to force progress.
- A step key identifies an attempt lineage within a run, not a permanent business transaction. After pruning, repeated starts can create fresh work. Keep a separate business key when that matters.

Before rollout, run `go test -timeout 60s ./sdk -run '^TestConformance'` and `npm test` in `sdk-ts`, then apply the [rollout gate](#operations) to your own histories. Passing the shared corpus does not validate a particular application upgrade.

## Guarantees and limits

The chaos lab (`ripwinkle chaos`) kills workers and servers and cuts Redis and Postgres while runs execute, then checks that:

- every accepted run reaches a final state;
- a step has at most one final result;
- a write with an old claim on a run changes nothing;
- a run's output is the same with and without crashes;
- concurrency limits are not exceeded, counted by live leases;
- each effect happens once, when the step key is honoured or the step is a transaction;
- no cancelled or failed saga leaves a completed step without its undo;
- an outage of Postgres, Redis or the servers sends no run to the dead-letter queue.

The Go tests add exhaustive crash tests: sample workflows are crashed before and after every server call.

These are tests, not proofs. The limits:

- **Workflow code must be deterministic.** TypeScript replaces clocks and randomness and refuses timers and `fetch` in workflow code. Go cannot, so `ripwinkle vet` checks statically, and development mode replays every run before it ends. A Go closure that reads outside state can still escape both.
- **Changed code blocks a run, it does not corrupt it.** A run whose recorded effects no longer match the code becomes `blocked` until you deploy matching code and retry it.
- A payload (input or step result) is at most 1 MiB. 10,000 positioned events and 64 MiB of live history are admission thresholds, not storage caps. New positions are refused at the limit; existing attempts, results, server events and unwind can still add data. Watch `history_len`, `history_bytes` and `near_history_limit` (80%). Bound parallelism and use child workflows or `ContinueAsNew` early, after outstanding work and undo obligations are resolved.
- Durability is that of Postgres. `synchronous_commit` must be on, and a failover to an asynchronous replica can lose the last commits.
- Several databases can be given as shards. A queue lives on one shard for good, so one queue does not scale past one database, and shards cannot be removed or reordered.
- There are three token roles (admin, worker, read), no user accounts and no tenants. The server speaks plain HTTP: put TLS in front of it.

## Performance

`go run ./cmd/ripwinkle bench` on a Ryzen 7 7735HS (16 threads) with 15 GB RAM, Windows 11, Postgres 17 in Docker (16 CPUs, 3.8 GB). Server, workers and clients in one process, no Redis, 2,000 runs of 5 steps on 4 queues. Two runs of the command:

| Shards | Steps | Runs/s | Idle run p50, start to seen finished |
|---|---|---|---|
| 1 | with effects | 322, 278 | 125 ms, 128 ms |
| 1 | read-only | 300, 391 | 43 ms, 38 ms |
| 2 | with effects | 246, 326 | |
| 2 | read-only | 379, 341 | |

The two shards are two schemas of one Postgres, so this shows nothing about scaling, and the spread between runs is larger than any difference between shard counts.

`go run ./cmd/ripwinkle chaos` (3,000 runs and 450 child runs, 40 s of faults) held all its checks on the same machine, in 1m12s on one shard and in 1m13s with `-shards 2`.

## How it works

```
Go and TypeScript workers ──HTTP──┐
clients and dashboard ──────HTTP──┴─> ripwinkle serve ──> Postgres
                                      (any number)  ──> Redis (optional wake-ups)
                                                    ──> allowed hosts (HTTPStep)
```

- A run is one row, which is also its queue entry, plus an append-only history of events. Claiming a run and changing its state commit together.
- A worker claims a run under a lease and runs the function from the top; recorded steps return their results without running again.
- Every claim raises the run's *epoch*, and every worker write must carry the current one, checked under the row lock. A paused worker that wakes up gets `stale_lease`.
- All leases, timers and deadlines use the Postgres clock.
- Background loops (timers, lost leases, cron, retention) run in every server and use `SKIP LOCKED`, so there is no leader election.
- Commits are batched: results of read-only steps go with the next write, and the server commits the appends of many runs together.

```
cmd/ripwinkle/     serve, gateway, migrate, vet, bench, chaos
internal/store/   SQL, migrations, state machine
internal/server/  HTTP API, background loops, event stream, dashboard
internal/gateway/ outbound HTTP calls
sdk/, sdk-ts/     the SDKs
testdata/         histories that both SDKs must replay the same way
```

## Configuration

`ripwinkle serve -help` lists the flags. Each has an environment variable (`RIPWINKLE_DSN`, `RIPWINKLE_ADDR`, `RIPWINKLE_REDIS`, `RIPWINKLE_HTTP_ALLOW` and so on). Tokens come from the environment only: `RIPWINKLE_ADMIN_TOKEN`, `RIPWINKLE_WORKER_TOKEN`, `RIPWINKLE_READ_TOKEN`. `OTEL_EXPORTER_OTLP_ENDPOINT` turns on traces; metrics are at `/metrics`, with sample alerts in [`examples/prometheus-alerts.yml`](examples/prometheus-alerts.yml). The server logs one line for each admin write (cancel, retry, fork, dismiss, signal, queue and schedule changes), refused ones too: route, target, status and remote address, never a token or a body.

`RIPWINKLE_RETENTION` is how long `serve` keeps a run that succeeded, was cancelled or continued, and a dead run after you dismiss it (`POST /v1/runs/{id}/dismiss`): a duration of at least `1h`, `720h` (30 days) by default. Other `dead` runs and `blocked` runs stay until you act. An idempotency key lasts only as long as its run, so a shorter time also shortens the time in which a repeated start is recognised.

## Operations

**Backup.** Everything the engine knows is in its Postgres database, or databases if you use shards: back them up as usual, and restore all shards from the same time. Redis holds nothing to keep. Your own `ripwinkle_effects` table (from `TxStep`) belongs to your database and its backups. The spool directory holds answers of HTTP calls that are not in the database yet, so give it a volume.

**Restore drill.** Stop new starts, schedulers, gateways and workers before restoring. Preserve each gateway's spool. Restore the engine shards in their original order and application databases to a consistent recovery point in isolation. Reconnect the original spool to its gateway. Compare outstanding child messages, provider receipts and application effect keys against run histories before enabling external traffic. Never replay a restored backup against production providers to see what happens. Record the recovery point, elapsed recovery time, missing outcomes and who reconciled them. Keep a unique business operation ID in the application beyond the longest provider retry, backup and inbox replay windows: a start after pruning gets a new run ID and new step keys.

**Unknown HTTP outcome.** Pause the affected queue and check for still-running attempts. Use the run ID and sequence in gateway logs to locate the call and attempt in history. Look up the business reference and original idempotency key at the provider. If accepted, reconcile the existing result; if definitively absent and no attempt can still arrive, use the original key within its validity window. If neither is established, leave the run for an operator. Never fork or manually retry just to clear the alert. Record the owner and resolution without logging bodies or credentials.

**Rollout gate.** Keep a private set of representative histories, including cancelled, reset, delayed and parallel runs. Run Go `Replay` and TypeScript `replay` with the candidate workflow in separate time-limited test processes. Reject blocked, inconclusive, timed-out or missing histories. Replay checks command compatibility, not output equivalence or changes inside a callback. Compare business results separately. Route new versions to a separate queue until old work drains; roll back to the compatible worker before retrying a blocked run. Use strings for IDs outside JavaScript's safe integer range.

**Upgrade.** `serve` and `migrate` apply new migrations at start. Within a major version, old and new servers can run side by side. Upgrade to 1.1 in a quiet period: it builds indexes on `runs`, and reads and writes of runs wait for that (13 to 16 s with 1 million runs).

**Watch.** Scrape `/metrics` with the read token and start from the sample alerts. The dashboard's overview shows dead and blocked runs, and due runs that no worker serves.

When `serve` runs a gateway, `/metrics` includes spool bytes, oldest response age, unreadable state, spool errors and unknown send outcomes. Each scrape examines at most 256 directory entries; when `ripwinkle_spool_truncated` is 1, size and age are lower bounds and the backlog needs inspection. The unknown counter counts attempts seen by this process, not all unresolved calls after a crash. Monitor free volume space and failed scrapes separately; a database outage can interrupt metrics. For standalone gateways monitor their logs and spool volume directly. Assign owners to blocked and undismissed dead runs before their backlog grows.

Keep tokens separate by role and deployment. Restrict the listener to trusted networks behind TLS. Drain callers before replacing a token, restart with the replacement, check access with each role and confirm the retired token fails. Do not share a deployment between mutually untrusted teams.

Retention, tokens and the audit log are under [Configuration](#configuration). Payloads are stored readable: encrypt in the workflow what the database must not show.

## Development

```sh
docker compose up -d --wait   # Postgres and Redis for the tests
go test ./...                 # Node 24 for the tests that run TypeScript
cd sdk-ts && npm ci && npm test
```

## Licence

MIT
