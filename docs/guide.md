# Integrating clienttools

[Overview](../README.md) · [Protocol and semantics](protocol.md) · [Full example](../examples/studio)

A broker is shared by the server. A run belongs to one invocation of your agent loop. A web client belongs to the document and run that own the local functions. Your application already has the remaining pieces — identity, a way to send an event, and a tool dispatcher.

## Use a local checkout

The [demo](../examples/studio) builds directly from the checkout. To try the Go package in another module before a release, run the following there, substituting the absolute path to your checkout.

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

### Authenticate both legs

```go
broker, err := ct.New(catalog, ct.WithAuthorize(canUse))
if err != nil { return err }
mux.Handle("POST /threads/{thread}/tools", broker.Handler(authenticatedScope))
```

The application supplies these functions.

- `authenticatedScope(*http.Request) (string, error)` runs on each claim and report. Verify the session, membership and access to the named thread. Build the same stable string when starting the agent. Encoding a fixed tuple such as `[tenant, subject, loginEpoch, thread]` as JSON avoids ambiguous concatenation.
- `canUse(ctx context.Context, scope, name string) bool` is optional. It filters the catalog at open and checks again at claim. Provide authentication context on **both** paths. Revocation prevents new grants. The host and the local handler own resource-level authorization and approval.

The most recent successful `Open` per scope replaces the previous generation. Include a trusted pane or work ID if parallel runs must remain independent. If the host has its own single-writer session lease, enforce admission and start ordering there first. An old delayed start request can otherwise replace a newer run. Do not accept an arbitrary scope or run replacement from the model.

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

A string URL uses the built-in JSON POST adapter. A fetch wrapper can inject authorization. Preserve the supplied method, abort signal, redirect and cache settings. Avoid generic middleware that retries claims or substitutes an HTML login page. For a native client, implement the [wire protocol](protocol.md) directly.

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

Use a run context independent of an individual HTTP connection if your stream supports resume. A disconnected subscription need not end the run. On stop or takeover, cancel that context and close the run. A different replica can call `broker.Stop(ctx, scope, runID)` with the ID from `run.ID()`. Stopping an old generation cannot close its successor. Monitor errors returned by Close and Stop.

Independent calls can overlap. Declare shared reads and exclusive writes on tools or use your runtime’s conflict handling. [Concurrent client tools](concurrency.md) covers ordered batches, cross-replica scheduling and optional semantic ordering. A local revision check protects against simultaneous manual edits. The [poster editor](../examples/studio/public/app.js) compares a revision before each mutation. It also makes commit available only while a preview exists.

The client refreshes its inventory on each report. During idle time the server has a snapshot. A changed condition can lead to a refusal at execution time. Capabilities added while there are no calls become visible on the next report or new run. Additional privileges denied at open require a new run.

## Multiple replicas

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

One subscription per store wakes local waiters, with a one-second recheck for missed notifications. A pending call holds no dedicated Redis connection. The scripts use TIME, GET, SET PXAT, DEL and PUBLISH with EVALSHA/EVAL. Pub/Sub carries opaque IDs. A call's input is removed on grant. Call evidence expires one minute after its current deadline. The run fence has a separate lifetime.

## Observability

`ct.WithObserver(func(ctx context.Context, e ct.Event) { ... })` exposes offered, claimed, received and finished events. A waiting call also emits `queued`. A batch that falls back to serial ordering emits `ordering_fallback` on its first eligible call. Correlate with `e.Signal.Run` and `e.Signal.ID` in traces. Use low-cardinality phase and status labels for metrics. Elapsed on finished covers the full call. Elapsed on claimed and received is measured on the receiver. Those events may arrive out of order across processes. Received describes client evidence. Finished includes server-side output validation.

The hook is synchronous and concurrent. Keep it fast. It receives no arguments, values, keys or tokens. Tool names and client-provided codes can be untrusted. Redact the HTTP bodies and any application logs separately. The demo deliberately displays synthetic tool payloads in its private event log.
