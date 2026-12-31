<h1 align="center"><img src="docs/mark.svg" width="38" alt=""> clienttools</h1>

<p align="center">
  <strong>Give your server-side Go agent tools that run in the user's app.</strong><br>
  Call a client function, get its result, and keep reasoning in the same turn.
</p>

<p align="center">
  <a href="#run-the-demo">Run the demo</a> ·
  <a href="#connect-a-tool">Connect a tool</a> ·
  <a href="docs/guide.md">Guide</a> ·
  <a href="docs/protocol.md">Protocol</a> ·
  <a href="README.zh-CN.md">中文</a>
</p>

Your agent can read a saved design on the server. Only the editor knows which layer the user just selected. **clienttools** routes a tool call to the window that started the turn and returns the result to your existing agent loop.

> I like Lagoon. Can you try it on my selection? Save the closest cool stock ink that reaches 4.5:1 and tell me what you measured.

[![Pressroom showing the selected planet, two live color measurements and a confirmed edit](docs/pressroom.png)](examples/studio)

In this run, GPT-6 Luna read the selection in the browser and looked up inks on the server. The browser measured **2.17:1** for Lagoon. The agent tried Cobalt, got **6.93:1**, and saved the edit. The user can undo it.

## Run the demo

With Go 1.26+, Node.js 22+ and npm, run these commands from a terminal.

```sh
git clone https://github.com/gtoxlili/clienttools.git
cd clienttools
npm --prefix web ci
npm --prefix web run demo
```

Open [Pressroom](http://127.0.0.1:8787), select a layer and click **Run agent**. Expand a call to see its arguments and receipt. Switch layers during a preview to see how the editor handles a stale target.

The default **Local rules** mode uses a deterministic Go controller and real browser calls. It needs no API key or Redis.

<details>
<summary><strong>Run with a model</strong></summary>

After the first build, stop the demo, set `OPENAI_API_KEY` in the server environment and run

```sh
CLIENTTOOLS_MODEL=gpt-6-luna go run ./examples/studio
```

The prompt is now editable. Try the request above or ask for a different edit. The model chooses its own tools. The editor confirms what was saved.

To use a compatible Chat Completions endpoint, set `OPENAI_BASE_URL` and choose a model that supports tool calling. The demo sends the prompt, tool definitions and results to that endpoint. Charges may apply.

[Model loop](examples/studio/model.go) · [Browser handlers](examples/studio/public/app.js) · [Demo guide](examples/studio)

</details>

## Connect a tool

Pick a matching pair of [Git tags](https://github.com/gtoxlili/clienttools/tags). Run the first command in your Go module and the second in your web app.

```sh
go get github.com/gtoxlili/clienttools@v0.1.0
pnpm add 'github:gtoxlili/clienttools#web-v0.1.0'
```

The commands above install the original release. For `Drain`, `BatchFunc` and the matching browser lifecycle, use [a local checkout](docs/guide.md#use-a-local-checkout) or a later pair that includes them.

The web tag ships compiled ESM and TypeScript declarations directly from GitHub. Keep your runtime, tool registry, authentication and event stream. The examples below use your application's `canvas`, `startRun` and `stream`. See [local setup](docs/guide.md#use-a-local-checkout) for development.

### 1. Expose an existing function

Create a binding for the current turn. Keep it through stream reconnects.

```ts
import { createClient } from "@gtoxlili/clienttools"

const client = createClient({
  read_selection: () => canvas.selectedIds(),
}, { transport: "/client-tools" })

const stream = await startRun({ prompt, client: client.manifest() })
stream.on("client-tool", signal => void client.handle(signal))
stream.on("run-finished", () => client.close())
```

### 2. Define what the agent can call

The client advertises names. Your server owns descriptions, schemas and permissions. Register the broker once, with a callback that authenticates each request and derives its scope.

```go
import (
    ct "github.com/gtoxlili/clienttools"
    "github.com/gtoxlili/clienttools/cthttp"
)

broker, err := ct.New([]ct.Tool{{
    Name:        "read_selection",
    Description: "Read the IDs of layers selected in this editor.",
}})
if err != nil { return err }
mux.Handle("/client-tools", cthttp.Handler(broker, authenticatedScope))
```

Using [Fiber or another HTTP framework](docs/guide.md#other-http-frameworks)? Call `cthttp.Exchange` inside your route. The core package accepts [JSON frames and typed commands](docs/guide.md#other-transports) directly, without a `net/http` dependency.

### 3. Call it in your agent loop

Open a run with the same authenticated scope. Pass signals through your existing stream. Read `run.Tools()` on each model step to pick up capability changes.

```go
run, err := broker.Open(runCtx, scope, request.Client, func(ctx context.Context, s ct.Signal) error {
    return stream.Publish(ctx, "client-tool", s)
})
if err != nil { return err }
defer run.Close()

// When the model calls read_selection
result, err := run.Call(ctx, "read_selection", nil)
```

Return the serialized `result` to the model with its original tool-call ID. The Go error is for host diagnostics. A result can still carry evidence when `err != nil`.

## When the model calls several tools

Declare shared reads with `ct.Reads("cursor")` and exclusive writes with `ct.Writes("cursor")` on `Tool.Access`. A cursor move and a device query can overlap. A subsequent read of that cursor waits for the move. Each reply keeps its original position in `run.Batch(ctx, calls)`.

For immediate results use `run.BatchFunc(ctx, calls, finish)`. The caller receives each `finish(index, outcome)` serially in completion order. The returned slice stays in input order. `Call.Context` can narrow the time budget for an individual operation. `Outcome.ID` identifies it in local diagnostics.

The same rules apply across replicas with a shared Redis store. For dependencies hidden in tool semantics, the optional [System One adapter](systemone/systemone.go) can add ordering constraints. Choose the service URL and model independently of the main agent. [See scheduling examples and guarantees](docs/concurrency.md).

## What happens if the tab disappears?

A tool call can time out before the browser takes it, or after the browser has already changed the design. Those outcomes call for different decisions.

| Status | What the agent knows |
| --- | --- |
| `ok` | The client confirmed completion. The value passed any declared output schema. |
| `not_executed` | No grant was issued, or the client explicitly declined before acting. |
| `failed` | The client reported a failure. Partial effects are possible. |
| `unknown` | The operation may have taken effect. No definitive result is available. |

**Stopping.** Use `broker.Drain(ctx, scope, run.ID(), grace)` to block new grants while allowing existing claimants to report for a bounded interval. Keep the run open until the calls settle. `run.Close()`, `broker.Stop` and replacement revoke the binding immediately. [Run lifetime](docs/guide.md#lifetimes-and-concurrency) covers the client and server sides.

**Replay and retries.** The stream carries an opaque notification. One authenticated claimant gets the arguments. Replaying the event cannot grant the same call twice while the coordinator retains its history. A lost receipt can be retransmitted without running the handler again. A fresh invocation is a new operation.

**Deployment.** The default coordinator runs in memory. Share [Redis](docs/guide.md#multiple-replicas) across replicas using go-redis or rueidis, or implement the [two-method Store](store/store.go). Both Redis drivers can serve the same run.

**Bring your own dependencies.** Reuse an existing [JSON codec and schema compiler](docs/guide.md#application-dependencies) on the server and [request client, codec and timers](web/README.md#host-dependencies) in the browser. Each instance has its own settings.

**Boundaries.** Exactly-once external effects require application-level safeguards. Long-lived approvals and user submissions belong in a durable workflow. See [execution guarantees](docs/protocol.md) and [how this compares with other approaches](docs/design.md).

## Project

[Contributing and tests](CONTRIBUTING.md) · [TypeScript SDK](web) · [Go API](broker.go) · [MITNA-1.0 license](LICENSE)

This project is source-available under the MIT + NO ANTHROPIC License. Its exclusions, processing restrictions and redistribution terms are in the [full license](LICENSE).
