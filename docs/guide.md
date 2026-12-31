# Integrating clienttools

[Overview](../README.md) · [Protocol and semantics](protocol.md) · [Full example](../examples/studio)

A broker is shared by the server. A run belongs to one invocation of your agent loop. A web client belongs to the document and run that own the local functions. Your application already has the remaining pieces — identity, a way to send an event, and a tool dispatcher.

## Install a release

```sh
go get github.com/gtoxlili/clienttools@v0.1.0
pnpm add 'github:gtoxlili/clienttools#web-v0.1.0'
```

Use the same version on both sides. The Go tag points to the tested source. The corresponding web tag contains the ready-to-import package at the repository root. You can also pin it directly in your app's `package.json`.

```json
{
  "dependencies": {
    "@gtoxlili/clienttools": "github:gtoxlili/clienttools#web-v0.1.0"
  }
}
```

## Use a local checkout

The [demo](../examples/studio) builds directly from the checkout. To try a local change in another Go module, run the following there, substituting the absolute path to your checkout.

```sh
go mod edit -replace github.com/gtoxlili/clienttools=/path/to/clienttools
go get github.com/gtoxlili/clienttools
```

For the client, build the ESM package from the checkout and install the resulting tarball in your app. This exercises the same JS and declarations that will ship.

```sh
cd web
npm ci
npm pack
# In the consuming application
npm install /path/to/clienttools/web/gtoxlili-clienttools-0.1.0.tgz
```

## Define functions on the server

```go
import (
    "encoding/json"

    ct "github.com/gtoxlili/clienttools"
)

var catalog = []ct.Tool{
    {
        Name: "read_selection",
        Description: "Read the layer IDs selected in this editor. An empty array means no selection.",
        OutputSchema: json.RawMessage(`{"type":"array","items":{"type":"string"}}`),
    },
    {
        Name: "focus_layer",
        Description: "Center the viewport on a layer in this editor. Returns the focused layer ID.",
        Parameters: json.RawMessage(`{
            "type":"object","properties":{"id":{"type":"string","minLength":1}},
            "required":["id"],"additionalProperties":false
        }`),
        OutputSchema: json.RawMessage(`{"type":"string","minLength":1}`),
    },
}
```

Keep tool names distinct from server tools. A name describes a stable contract across your supported client versions. When semantics change incompatibly, use a distinct name until old clients retire. Catalog order determines model order. Parameters default to an object accepting no fields. Schemas use JSON Schema (default draft 2020-12) with external resource loading disabled.

### Application dependencies

`ct.New(catalog)` uses `encoding/json`, an offline JSON Schema compiler, `crypto/rand.Reader` and an in-memory store. Options apply to one broker. For example, an application using Sonic can supply its existing codec and add strict command decoding.

```go
import (
    "bytes"

    "github.com/bytedance/sonic"
    ct "github.com/gtoxlili/clienttools"
)

type appJSON struct{ sonic.API }

func (j appJSON) UnmarshalStrict(data []byte, dst any) error {
    d := j.NewDecoder(bytes.NewReader(data))
    d.DisallowUnknownFields()
    return d.Decode(dst)
}

func newBrokerWithJSON(catalog []ct.Tool) (*ct.Broker, error) {
    codec := appJSON{sonic.Config{
        CopyString: true, SortMapKeys: true, ValidateString: true,
    }.Froze()}
    return ct.New(catalog, ct.WithJSON(codec))
}
```

The [codec](../codec.go) handles arguments, schema metadata, queue and call records, incoming JSON commands and grants written by `cthttp.Handler`. A custom route can use `broker.JSON().Marshal(grant)` or its own response writer. The optional System One client accepts the same codec in `Config.JSON`. Embed `ct.StandardJSON` to override only selected methods.

Use concurrent implementations that respect JSON tags, raw values, exact integer fields and buffer ownership. `Valid` must check a single complete document. `UnmarshalStrict` must reject unknown envelope fields, including nested fields. Test malformed suffixes and missing values. A codec must never repair an invalid command. Replicas must agree on the record format. The broker keeps receipt identity on a fixed encoding so an identical retry can reach a replica with different formatting settings.

- **Schemas.** `ct.WithSchemaCompiler(compiler)` accepts a [compiler](../schema.go) with `Compile([]byte) (func([]byte) error, error)`. It runs once per input and declared output at broker construction. Return a concurrency-safe validator that reads the supplied JSON, preserves numeric precision and rejects invalid values. Disable remote references. Invalid input prevents dispatch. A rejected success value yields `unknown`.
- **Randomness.** `ct.WithRandom(reader)` accepts a concurrency-safe cryptographic `io.Reader`. Each ID and single-use grant needs 16 fresh random bytes. A failed read stops that operation. Keep the default unless your host already supplies a secure source.
- **Time.** The [store](../store/store.go) supplies the authoritative clock for lease and claim decisions. Local deadlines, cancellation and elapsed durations use Go contexts and timers.

### Authenticate both legs

For a `net/http` server, import `github.com/gtoxlili/clienttools/cthttp`. If upgrading from `broker.Handler(authenticatedScope)`, replace that call with `cthttp.Handler(broker, authenticatedScope)`. The endpoint and client stay the same.

```go
broker, err := ct.New(catalog, ct.WithAuthorize(canUse))
if err != nil { return err }
mux.Handle("POST /threads/{thread}/tools", cthttp.Handler(broker, authenticatedScope))
```

The application supplies these functions.

- `authenticatedScope(*http.Request) (string, error)` runs on each claim and report. Verify the session, membership and access to the named thread. Build the same stable string when starting the agent. Encoding a fixed tuple such as `[tenant, subject, loginEpoch, thread]` as JSON avoids ambiguous concatenation.
- `canUse(ctx context.Context, scope, name string) bool` is optional. It filters the catalog at open and checks again at claim. Provide authentication context on **both** paths. Revocation prevents new grants. The host and the local handler own resource-level authorization and approval.

The most recent successful `Open` per scope replaces the previous generation. Include a trusted pane or work ID if parallel runs must remain independent. If the host has its own single-writer session lease, enforce admission and start ordering there first. An old delayed start request can otherwise replace a newer run. Do not accept an arbitrary scope or run replacement from the model.

### Other HTTP frameworks

Keep your native router and authentication middleware. For example, in Fiber v3, `authenticatedScope` takes a `fiber.Ctx` and returns the trusted scope for this thread. The same web client works with either route.

```go
import (
    "bytes"

    "github.com/gofiber/fiber/v3"
    ct "github.com/gtoxlili/clienttools"
    "github.com/gtoxlili/clienttools/cthttp"
)

func mount(app *fiber.App, broker *ct.Broker, authenticatedScope func(fiber.Ctx) (string, error)) {
    app.Post("/threads/:thread/tools", func(c fiber.Ctx) error {
        c.Set("Cache-Control", "no-store")
        scope, err := authenticatedScope(c)
        if err != nil { return c.Status(fiber.StatusForbidden).Send(nil) }
        status, grant := cthttp.Exchange(c.Context(), broker, scope,
            c.Get("Content-Type"), bytes.NewReader(c.BodyRaw()))
        if grant == nil { return c.Status(status).Send(nil) }
        return c.JSON(grant)
    })
}
```

`cthttp.Exchange` checks the content type, rejects unknown fields, trailing data and bodies over 128 KiB, and returns the [protocol status](protocol.md#from-inventory-to-receipt). Route only POST requests. Pass your authenticated context through to the broker. Apply origin, CSRF and rate policies in your middleware. Set an ingress limit too if the framework buffers the body before calling your route.

### Other transports

Authenticate each message and keep grant replies private to the requesting client. The host owns framing. Both entry points work without importing the HTTP adapter.

- For a JSON frame, call `broker.ExchangeJSON(ctx, scope, bytes.NewReader(frame))`. Pass exactly one message. The decoder reads to EOF and applies the same strict 128 KiB limit as the HTTP adapter.
- For a typed RPC, enforce limits in your codec and pass a `ct.Command` directly to `broker.Exchange(ctx, scope, cmd)`.

Both return `(*ct.Grant, error)`. Pair either with the web SDK's [Transport](../web/src/index.ts) or a native implementation.

| Go result | Client transport |
| --- | --- |
| Non-nil grant and no error | Resolve `claim` with the grant |
| Nil grant and no error | Resolve `report` with `true` |
| `ct.ErrGone` or `ct.ErrInvalid` | Resolve `claim` with `null` or `report` with `false` |
| Coordination or delivery error | Reject the promise. The SDK may retry an identical report once |

All routes use the same claim and receipt state. Keep using the run's `notify` callback for signals, independently of how clients respond.

### Bind the current document

```ts
import { createClient, http, notExecuted } from "@gtoxlili/clienttools"

const owner = editor.document
const client = createClient({
  read_selection: () => owner.selectedIds(),
  focus_layer: ({ id }: { id: string }, { signal }) => {
    if (signal.aborted || !owner.hasLayer(id)) throw notExecuted("target_missing")
    owner.centerOn(id)
    return owner.focusedId()
  },
}, {
  transport: http(threads.toolURL, authenticatedFetch),
  available: name => editor.document === owner
    && (name === "read_selection" || owner.canNavigate()),
  onError: (error, phase) => diagnostics.capture(error, phase),
})
```

Send `client.manifest()` in the authenticated start request. Use one binding per run, keep the same object through reconnects, and call `client.close()` when the run ends, identity changes or the pane is disposed. Page reload creates a new binding. A focus change or background tab may matter to your application. Express those requirements in `available` and recheck them after asynchronous work before applying effects.

A string URL uses the built-in JSON POST adapter. A fetch wrapper can inject authorization. Preserve the supplied method, abort signal, redirect and cache settings. Avoid generic middleware that retries claims or substitutes an HTML login page. See [web dependencies](../web/README.md#host-dependencies) for codecs, timeouts and retry filtering. For a native client, implement the [wire protocol](protocol.md) directly.

### Integrate the agent loop

1. Once per accepted run, call `broker.Open(runCtx, scope, manifest, notify)`. Defer `run.Close()` in the run owner. Make `notify` enqueue the signal on your existing stream, honoring its context. On the client, route only those events to `void client.handle(signal)`. Keep reading events while a handler runs so cancellation can reach it.
2. At each model step, add `run.Tools()` to your server definitions. The returned Go structs serialize with `name`, `description` and `parameters`. Adapt them to your runtime's registry. Keep a dispatch table for this step so an unavailable client tool cannot fall through to an unrelated server action.
3. For each client call, pass the model's JSON arguments to `run.Call`. Supply its serialized result as the tool response, paired with the provider's original tool-call ID. Preserve every result in a parallel batch.

```go
result, err := run.Call(ctx, name, json.RawMessage(arguments))
if err != nil {
    // Local diagnostics. The result still carries execution evidence.
    logger.WarnContext(ctx, "client tool interrupted", "name", name,
        "status", result.Status, "error", err)
}
payload, marshalErr := json.Marshal(result)
```

The model needs the effects and result semantics of the tools. Explain the four [outcomes](protocol.md#outcomes) once in the host's tool context. Keep local diagnostics, identity and transport details outside the prompt. Model-visible data, including explicitly supplied error messages, remains untrusted. A valid receipt cannot authorize another action.

### Lifetimes and concurrency

Use a run context independent of an individual HTTP connection if your stream supports resume. A disconnected subscription need not end the run. For a user stop, first call `broker.Drain(ctx, scope, run.ID(), 2*time.Second)` and check its error. Keep the context passed to `Open` alive while already claimed calls settle. Stop dispatching new work and record the final outcomes. `run.Active(ctx)` returns `ErrGone` for a draining, closed or superseded run. Check it before the next model step. A check is a snapshot. The coordinator independently enforces every claim.

Forward `drain` signals just like `call` and `cancel`. A client that learns of the stop directly can call `client.drain()` as well. It aborts cooperative execution but keeps the report transport open. Call `run.Close()` and `client.close()` at the end.

For immediate revocation or takeover, close the run or call `broker.Stop(ctx, scope, runID)` from any replica. Cancelling the context passed to `Open` initiates this hard stop. Stopping an old generation cannot close its successor. Check errors from all coordinator operations.

Independent calls can overlap. Declare shared reads and exclusive writes on tools or use your runtime’s conflict handling. [Concurrent client tools](concurrency.md) covers ordered batches, cross-replica scheduling and optional semantic ordering. A local revision check protects against simultaneous manual edits. The [poster editor](../examples/studio/public/app.js) compares a revision before each mutation. It also makes commit available only while a preview exists.

The client refreshes its inventory on each report. During idle time the server has a snapshot. A changed condition can lead to a refusal at execution time. Capabilities added while there are no calls become visible on the next report or new run. Additional privileges denied at open require a new run.

## Multiple replicas

Pick the adapter matching your existing Redis client. Both use the same keys, scripts, server clock and Pub/Sub channel. A go-redis replica can offer a call and a rueidis replica can handle its receipt.

| Client | Import | Constructor |
| --- | --- | --- |
| go-redis v9 | `github.com/gtoxlili/clienttools/store/redisstore` | `redisstore.New(client)` |
| rueidis | `github.com/gtoxlili/clienttools/store/rueidisstore` | `rueidisstore.New(client)` |
| Other Redis driver | `github.com/gtoxlili/clienttools/store/rediscas` | `rediscas.New(driver)` |

```go
import (
    "time"

    ct "github.com/gtoxlili/clienttools"
    "github.com/gtoxlili/clienttools/store/redisstore"
    "github.com/redis/go-redis/v9"
)

// Once per process, using an existing primary-reading Go Redis client.
func newBroker(client redis.UniversalClient) (*ct.Broker, *redisstore.Store, error) {
    s := redisstore.New(client)
    b, err := ct.New(catalog,
        ct.WithStore(s),
        ct.WithTimeouts(8*time.Second, 25*time.Second),
        ct.WithRunTTL(time.Hour),
    )
    if err != nil {
        s.Close()
        return nil, nil, err
    }
    return b, s, nil
}
```

Close the store once on shutdown, before closing the Redis client. Use the same catalogs, authorization, scope derivation and timeouts on each replica. Redis coordinates tool calls only. Your stream and model state still belong to your runtime.

Use Redis 6.2+ with primary reads, finite connection and operation timeouts, and a non-evicting policy for live state. For go-redis, enable `ContextTimeoutEnabled` so network I/O observes context deadlines. Keep the database private. A key prefix is shared by all brokers in the same database, so include your application's namespace in scope when sharing.

One subscription per built-in store wakes local waiters, with a one-second recheck for missed notifications. A pending call holds no dedicated Redis connection. The scripts use TIME, GET, SET PXAT, DEL and PUBLISH with EVALSHA/EVAL. Pub/Sub carries opaque IDs. A call's input is removed on grant. Call evidence expires one minute after its current deadline. The run fence has a separate lifetime.

For another Redis client, implement [`rediscas.Driver`](../store/rediscas/redis.go). Prepare each Lua script once and return a concurrent function that executes it on the primary and reads its array of strings. Return errors for uncertain writes. Implement `rediscas.Subscriber` for wakeups. Without it, waiters poll with bounded backoff and the same atomic scripts still coordinate replicas.

## Observability

`ct.WithObserver(func(ctx context.Context, e ct.Event) { ... })` exposes offered, claimed, received and finished events. A waiting call also emits `queued`. A batch that falls back to serial ordering emits `ordering_fallback` on its first eligible call. Correlate with `e.Signal.Run` and `e.Signal.ID` in traces. Use low-cardinality phase and status labels for metrics. Elapsed on finished covers the full call. Elapsed on claimed and received is measured on the receiver. Those events may arrive out of order across processes. Received describes client evidence. Finished includes server-side output validation.

The hook is synchronous and concurrent. Keep it fast. It receives no arguments, values, keys or tokens. Tool names and client-provided codes can be untrusted. Redact the HTTP bodies and any application logs separately. The demo deliberately displays synthetic tool payloads in its private event log.
