# Protocol and guarantees

[Integration](guide.md) · [Go exchange](../exchange.go) · [TypeScript client](../web/src/index.ts)

A host can carry the following JSON over any authenticated transport. The [HTTP adapter](../cthttp/http.go) uses one POST endpoint. See [framework integration](guide.md#other-http-frameworks) and [other transports](guide.md#other-transports). All identifiers in this example are illustrative.

## From inventory to receipt

**Start.** Attach a manifest to the host's normal run request. Generate a new 128-bit random key for this binding, encoded as 32 lowercase hex digits. Hold it in memory. Authentication and a trusted scope come from the host independently of the manifest.

```json
{"key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","tools":["read_selection"]}
```

**Offer.** The server validates a call and records it before publishing a signal. This is the only delivery envelope needed on the replayable stream.

```json
{"type":"call","run":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","id":"cccccccccccccccccccccccccccccccc"}
```

**Claim.** The originating window POSTs the two identifiers and its key with `Content-Type: application/json`. The server checks the current generation, ownership, authorization and claim deadline. Only the winning atomic transition returns the arguments.

```json
{"run":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","id":"cccccccccccccccccccccccccccccccc","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
```

```json
{"name":"read_selection","input":{},"token":"dddddddddddddddddddddddddddddddd","budgetMs":30000}
```

**Execute.** Recheck availability and the resource identity, then invoke the named handler once. The budget includes response transit and receipt submission. The SDK conservatively subtracts the elapsed claim round trip and aborts locally at expiry. The coordinator's clock is authoritative. A lost claim response is ambiguous. The grant never goes back on the queue.

**Report.** POST a result with the same binding and the grant token. Optionally include the latest tool names with a strictly increasing revision assigned at observation time. The server applies snapshots in revision order, independently of arrival order.

```json
{
  "run":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "id":"cccccccccccccccccccccccccccccccc",
  "key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "token":"dddddddddddddddddddddddddddddddd",
  "result":{"status":"ok","value":["layer-7"]},
  "inventory":{"revision":1,"tools":["read_selection","focus_layer"]}
}
```

The HTTP adapter returns 200 with a grant, or 204 when a receipt is accepted. A successful POST records client evidence. The originating broker still validates any output schema before returning a value to its caller. An identical receipt can be acknowledged again while the same run and report window are active. The first accepted result is immutable. A racing duplicate can receive a conflict.

| HTTP status | Meaning |
| --- | --- |
| 400 / 415 | Invalid envelope or content type |
| 403 | The host could not authorize a scope |
| 409 | No available claim or report for this binding, including replay, replacement and expiry |
| 503 | Coordination error. The attempted write may have taken effect |

A report may be retransmitted unchanged. By default the SDK makes one additional report attempt on a transport exception or HTTP 5xx. The HTTP adapter reuses the encoded bytes. A host can suppress the retry with `retryReport`. The SDK does not automatically retry claims. A repeated signal can attempt another claim, which only succeeds if no earlier grant was issued. No endpoint exists for handing an outstanding grant to another window.

**Drain.** A successful `Broker.Drain` transitions a running generation to draining. Offers and claims stop atomically. A pending offer settles as `not_executed / draining`. A claimant can still report before the earlier of its grant deadline and the coordinator's drain deadline. A second drain cannot extend either. With no receipt, the earlier deadline determines `unknown / receipt_timeout` or `unknown / drain_timeout`. Closing, replacing or stopping the generation revokes even that right. A receipt already accepted remains evidence.

The best-effort `"type":"drain"` signal identifies an outstanding call using its run and call IDs. It asks that binding to stop execution while preserving the report path. A client can initiate the same transition locally. Hard cancellation closes the report path too.

**Cancellation.** A signal with `"type":"cancel"` and the same run and call IDs asks the binding to abort the matching task. The server sends this best-effort when it gives up with an uncertain outstanding call. A compliant handler checks its signal and target before each effect. Once granted, an effect cannot be forcibly recalled. A client should close its binding on destruction or identity loss.

## Outcomes

| Result | Evidence | Examples |
| --- | --- | --- |
| `{"status":"ok","value":null}` | Confirmed success | Void handler, acknowledged navigation |
| `{"status":"not_executed","code":"claim_timeout"}` | No grant, or a refusal before invoking the operation | Unavailable capability, invalid arguments, authorization revoked, stale target |
| `{"status":"failed","code":"device_error"}` | Explicitly reported failure | The device returned a definitive error, possibly after partial work |
| `{"status":"unknown","code":"receipt_timeout"}` | The effect may have happened | Lost reply, unhandled exception, invalid success value, missing coordination evidence |

Non-success results have a code, optional message, and no value. A successful result must have a JSON value, including an explicit null for void. Empty, missing and zero are distinct. An explicit status from the client is a report by that client, never independent proof of the physical effect.

`Call` returns the evidence and a separate Go error. For example, publishing to the stream can fail after delivery. The broker attempts to withdraw the pending record atomically. If the claim already won, the outcome is unknown. If a receipt already won, the receipt survives alongside the delivery error. Without a reliable read or a successful withdrawal, the broker cannot assert non-execution. During a store outage, an outstanding offer could still be claimed until its deadline.

## Limits and trust

- The default claim and report windows are 10 and 30 seconds. The run fence expires after one hour. A call deadline can shorten both windows. Clock skew, network delay and non-cooperative handlers can delay local stopping. These numbers bound eligibility, not hard real-time response latency.
- Tool names and reason codes match `^[a-zA-Z0-9_-]{1,64}$`. A snapshot holds at most 256 names. Arguments must be a JSON object. Arguments and successful values are limited to 64 KiB each, error messages to 1,024 UTF-8 bytes and JSON commands read by `ExchangeJSON` (including HTTP bodies) to 128 KiB. Use opaque references for large data. Encode IDs outside the JS safe integer range as strings.
- Grant tokens and binding keys are random bearer secrets. The coordinator stores their digests. Use TLS and authenticated, same-origin requests in production. Protect against CSRF, XSS, session reuse and unauthorized stream access. Protect the store and enforce rate limits. Possession of the key by another script or a malicious client defeats window isolation.
- The tool catalog, stream publisher and coordinator are trusted. Treat client data and model inputs as untrusted. Schema checks cannot establish identity, data provenance or user consent.
- The core supports parallel invocations with independent IDs. A fresh `Call` creates a fresh operation, even with identical arguments. Do not infer business idempotence from stream deduplication. Durable effects need application-level idempotency keys or reconciliation.

## Admission before an offer

[Scheduling](concurrency.md) is server-side and leaves the wire messages unchanged. The broker registers a batch’s constrained calls in input order. Separate calls compete in successful registration order. A reservation gates publication. The existing run check still gates every offer and claim.

One record with `Key.Call == "admission"` lives at the resource scope. It contains call IDs, hashed resource keys, temporary ordering keys and coordinator deadlines. An active reservation covers at most the claim and report windows plus two seconds of delivery allowance. No offer or grant may extend beyond its reservation. A waiting producer renews its 30-second ticket while waiting. An abandoned ticket can block only until its lease or a bounded admission expires. A reporting deadline observed during cancellation shortens the hold on an outstanding grant. Each mutation prunes expired entries and promotes eligible calls atomically.

The store must retain reservations until expiry and use a consistent clock across the run and resource scopes. All producers sharing a group must use the same scheduler policy. Queueing can delay an operation, but cannot transfer ownership to another binding. Receipt processing still belongs to the original run. The queue does not retain or restart a producer’s Go stack.

## Coordinator contract

[Store](../store/store.go) has two methods. Read returns coordinator time, the current generation, `DrainUntil` (Unix milliseconds, zero while running) and an opaque call value from one consistent snapshot. Swap atomically compares the generation, drain deadline and call value and checks the write deadline. A drain preserves the original generation expiry. A host with its own lease can include the generation and drain fence in that lease and compare them in its own store. `rediscas.NewSignals` and `rueidisstore.NewSignals` provide optional wakeups for such stores. With an empty call ID it changes only the active generation. Otherwise it changes only that call. A failed comparison writes nothing. A lost connection may yield an indeterminate write. A custom implementation can optionally provide Watch for low latency. Without it the broker rechecks with bounded backoff.

Redis performs the comparison and write in [one Lua script](https://redis.io/docs/latest/interact/programmability/eval-intro/). The memory implementation uses a mutex. At most one grant per call requires a single authoritative history. [Redis failover can roll back acknowledged writes](https://redis.io/docs/latest/commands/wait/). Restoring an earlier unclaimed record can make it grantable again. Process loss destroys in-memory state. A missing call record after publication is unknown. Pub/Sub loss alone delays observation without changing the decision.

The host owns durable model state, stream cursors, supervision and crash recovery. No worker takes over a dead Go stack. An already issued grant can outlive its producer.
