# Concurrent client tools

[Guide](guide.md) · [Execution guarantees](protocol.md) · [Go scheduler](../schedule.go) · [System One adapter](../systemone/systemone.go)

There are two different questions. **Which operations touch the same resource?** The application knows its invariants. **Could two otherwise independent calls change each other's meaning?** The host can supply additional ordering information for a particular model step. The second answer can only add constraints.

## Independent by default

Use `Run.Call` when your runtime already dispatches concurrent functions. Use `Run.Batch` when the model emits a list and the order of conflicting calls matters. Both paths share the same scheduler. With no access declarations, limit or ordering edges, calls use the ordinary offer path without a scheduling record.

```go
tools := []ct.Tool{
    {Name: "read_position", Description: "Read the current position.", Access: ct.Reads("cursor")},
    {Name: "advance", Description: "Move the cursor forward one item.", Access: ct.Writes("cursor")},
    {Name: "read_zone", Description: "Read the device time zone."},
}
broker, err := ct.New(tools, ct.WithMaxInFlight(4))
```

After opening a run with this broker, consider one model step.

```go
out := run.Batch(ctx, []ct.Call{
    {Name: "advance"},
    {Name: "read_position"},
    {Name: "read_zone"},
})
```

The time zone can arrive first. Position waits for the cursor change. Each outcome keeps its input index. Pair `out[i].Result` with the original model call ID and keep `out[i].Err` and `out[i].Elapsed` for diagnostics. An invalid call occupies its own result slot without preventing unrelated work. `Batch` waits for every outcome.

### Streaming a batch

```go
out := run.BatchFunc(ctx, calls, func(index int, done ct.Outcome) {
    publishResult(index, done.Result)
})
```

Workers send completion indexes to a buffer sized for the batch. The caller invokes `finish` serially, in completion order, after each worker has released its slot or left a bounded reservation. A slow callback delays other notifications without holding up execution. A callback panic cancels pending work and propagates on the caller after the workers exit. `out[i]` still corresponds to `calls[i]`. Use `Outcome.ID` to correlate local events with the coordinator's call ID.

When set, `Call.Context` supplies the individual operation's values and cancellation. The earliest of its deadline, the batch deadline and the run deadline bounds a grant. Shared admission and ordering use the batch context. An individually cancelled operation can leave the queue before its predecessor finishes, so adjacent conflicts cannot substitute for a required dependency between nonadjacent calls.

Ordering controls **attempts**. A failure does not automatically suppress the next call. When B actually requires the value or confirmed success of A, give the result of A to the agent or host before constructing B.

## Declare resource access

Two readers may overlap. A writer waits for earlier readers and writers of its keys. A later reader cannot pass a waiting writer on the same key. Calls acquire all their keys together. An unrelated call can take a free slot while a conflicting call waits.

Use `ct.Reads("key")` or `ct.Writes("key")` for fixed resources. To derive keys from validated arguments or declare mixed access, supply a function on the trusted Go definition.

```go
func copyAccess(raw json.RawMessage) (ct.Access, error) {
    var in struct {
        From string `json:"from"`
        To   string `json:"to"`
    }
    if err := json.Unmarshal(raw, &in); err != nil {
        return ct.Access{}, err
    }
    if in.From == "" || in.To == "" {
        return ct.Access{}, ct.ErrInvalid
    }
    return ct.Access{
        Read:  []string{"item/" + in.From},
        Write: []string{"item/" + in.To},
    }, nil
}
```

Set `Access: copyAccess` on a tool whose parameter schema requires both IDs. Use canonical identities for the actual resources. Two aliases for the same resource need the same key. A resolver error or empty key yields `not_executed / invalid_access`. The resolver runs before admission and must be safe for concurrent use. It never appears in the model's schema.

## Choose the coordination boundary

The run scope controls identity and replacement. The resource scope controls which operations compete. By default they coincide. To let two independent sessions edit a shared document, keep the authenticated session scopes distinct and select a shared resource scope at open.

```go
broker, err := ct.New(tools,
    ct.WithStore(sharedStore),
    ct.WithResourceScope(func(ctx context.Context, runScope string) string {
        return authorizedDocumentKey(ctx) // app + tenant + document
    }),
    ct.WithMaxInFlight(4),
)
```

Derive both scopes from trusted host state. An empty resource scope is rejected. Use consistent limits, key definitions and scope derivation across producers. The optional positive limit counts simultaneous admissions in one resource scope, including unkeyed calls. Zero is unlimited. Bound the input batch size and total work separately in the host.

| Deployment | Coordination | How a waiting producer resumes |
| --- | --- | --- |
| Default memory | Runs sharing one broker in one process | Local wakeups |
| Shared `*store.Memory` | All brokers using that object | Local wakeups |
| [Redis](guide.md#multiple-replicas) | Producers and receivers on different instances sharing the same authoritative data | Pub/Sub plus a missed-notification recheck |
| Custom [Store](../store/store.go) | Every producer covered by its linearizable reads, conditional writes and shared clock | Optional `store.Watcher`, otherwise bounded polling |

Sharing notifications alone does not share state. Losing a notification can delay a waiter. Losing a committed reservation or restoring a stale snapshot can violate exclusion. Use non-evicting storage with appropriate durability. Keep resource groups narrow. The coordinator updates a single ordered list of active and waiting tickets per group, so unrelated documents should usually have different groups.

## Add semantic ordering when it helps

A function may change an implicit context that another function observes. An ordering policy can infer that relationship even when the two inputs have no matching ID. The optional [System One adapter](../systemone/systemone.go) asks one domain-independent question for each earlier/later pair in the batch. Would overlap or reversal change an observation, a precondition, the final state, or a visible effect?

```go
import (
    "os"

    ct "github.com/gtoxlili/clienttools"
    "github.com/gtoxlili/clienttools/systemone"
)

order, err := systemone.New(systemone.Config{
    BaseURL: "https://openrouter.ai/api/v1",
    Model:   os.Getenv("ORDER_MODEL"),
    APIKey:  os.Getenv("ORDER_API_KEY"),
})
if err != nil { return err }
broker, err := ct.New(tools, ct.WithOrderer(order))
```

Choose a model that accepts a structured `state` and a map of `choice` questions, with typed responses under `answers`. The adapter forwards the full model ID unchanged. The main agent can use an entirely different provider.

| Service | BaseURL | Path | Resulting POST path |
| --- | --- | --- | --- |
| [OpenRouter Decisions](https://openrouter.ai/docs/guides/features/decisions) | `https://openrouter.ai/api/v1` | omitted | `/api/v1/decisions` |
| [TypeSafe native](https://api.typesafe.ai/docs) | `https://api.typesafe.ai/v1` | `systemone` | `/v1/systemone` |
| Custom gateway | `https://gateway.example/tenant/v1` | `inference/order` | `/tenant/v1/inference/order` |

`BaseURL` and `Model` are required. Include the API version in the base. The default path is `decisions`. A leading slash in `Path` preserves the base prefix. An empty `APIKey` omits the Authorization header. Otherwise the key is sent as a bearer token. Use a trusted HTTPS endpoint for remote services. The adapter refuses redirects. Invalid configuration fails at construction, before any batch is sent.

Set `Config.Transport` to an existing `http.RoundTripper` to reuse connection pools, private certificate authorities, a proxy or tracing. For example, use `Transport: gatewayClient.Transport`. Only the transport is shared. A custom transport must honor the request context and be safe for concurrent calls. Set `Config.JSON` to reuse an [application codec](guide.md#application-dependencies) for both requests and replies. `Config.Timeout` defaults to five seconds and the caller context can shorten it.

**Data and cost.** Opting in sends the validated calls' names, descriptions and arguments to the configured endpoint. Arguments themselves may be sensitive. Use this only for permitted data. Select a specific model version where reproducibility matters. There is one request for a batch of two or more eligible calls, with n(n−1)/2 questions. Separate `Call` invocations, single eligible calls and a concurrency limit of one bypass inference.

**Judgment limits.** A model can infer an unnecessary dependency or miss a real one. Keep mandatory exclusion in the access declarations. Inference can reduce parallelism, and cannot establish that an unguarded operation is safe.

**Authority.** Independent answers add no restriction. Ordered or uncertain answers add a forward edge. Missing or malformed individual answers constrain just those pairs. A provider failure, empty answer set or invalid custom edge serializes only that batch and emits `ordering_fallback`. Hard resource access always applies. No model can change arguments, grant permissions, cancel calls or turn an unknown result into success.

**Custom policy.** Supply a `ct.Orderer` to keep judgments in your own runtime. It receives a copy of the validated operations in submission order. Return `[]ct.Dependency{{Before: 0, After: 2}}` to order just that pair. Indexes refer to this filtered slice. Edges only order calls in that batch. Use resource keys for conflicts that span separate batches or runs.

## Cancellation and uncertainty

Waiting consumes the caller's deadline, but the claim window starts only when the call is offered. Availability is checked again before publication. A cancelled or replaced waiter never receives a grant. A lost reservation fails closed with `admission_expired`. A confirmed receipt or claim timeout releases the slot. If cancellation races a grant, the reservation protects successors until the known reporting deadline, or its bounded expiry when evidence is missing.

These are guarantees about the right to dispatch work. A native operation may continue after its deadline, and a user can edit the same resource manually. The client still owns the last revision check before a mutation. The [poster example](../examples/studio/public/app.js) does this for every preview and commit.
