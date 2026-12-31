# @gtoxlili/clienttools

Give a server-side agent access to functions in the client that started its run. Dependency-free ESM with TypeScript declarations. The [Go library and runnable editor](https://github.com/gtoxlili/clienttools) provide the other half.

Install a compiled [web tag](https://github.com/gtoxlili/clienttools/tags) directly from GitHub. Choose the version matching your Go module.

```sh
pnpm add 'github:gtoxlili/clienttools#web-v0.1.0'
```

```ts
import { createClient, notExecuted } from "@gtoxlili/clienttools"

const client = createClient({
  selection: () => editor.selectedIds(),
  focus: ({ id }: { id: string }, { signal }) => {
    if (signal.aborted || !editor.has(id)) throw notExecuted("missing_target")
    editor.focus(id)
    return { focused: editor.focusedId() }
  },
}, {
  transport: "/api/client-tools",
  available: name => name === "selection" || editor.canFocus(),
})

// Supply client.manifest() in the authenticated start request.
// Route this run's tool signals to the same binding, including on reconnect.
stream.on("client-tool", signal => void client.handle(signal))
stream.on("run-finished", () => client.close())
```

Create a fresh binding per run. Keep the manifest key and the claim token private. Availability is rechecked immediately before execution. The handler owns any further checks across asynchronous work and can use its AbortSignal for cooperative cancellation.

Return JSON data or void (encoded as null). Throw `notExecuted(code, message?)` before an effect or `failed(code, message?)` for an explicit failure. An unexpected exception yields `unknown`. Only explicit messages reach the server. Diagnostics are available through `onError(error, phase)`.

## Host dependencies

Use the URL shorthand for the default adapter. To share a request client and codec, pass them to `http`.

```ts
import { createClient, http } from "@gtoxlili/clienttools"

const client = createClient({
  selection: (_, { signal, budgetMs }) => editor.read({ signal, budgetMs }),
}, {
  transport: http("/api/client-tools", authenticatedFetch, appJSON),
  claimTimeoutMs: 10_000,
})
```

The request function receives a URL and `RequestInit`. Preserve the signal, POST body, redirect and cache options. Return a response with `status` and `text()`, including for HTTP errors. If your API throws for HTTP statuses or wraps responses in its own envelope, implement [Transport](https://github.com/gtoxlili/clienttools/blob/main/web/src/index.ts). Resolve stale claims with `null` and rejected reports with `false`.

The default HTTP adapter retries a report once on a network error or 5xx response using the same bytes. Return `false` from `retryReport(error)` to suppress the retry, for example after a permanent authorization error. The SDK never retries a claim automatically or reruns a handler to reconstruct the result.

| Option | Contract |
| --- | --- |
| `json` | Codec for tool output snapshots and URL transports. Defaults to the transport's codec or native JSON. Implement `parse` and `stringify` with JSON semantics, including the replacer. |
| `clock` | Supply `now()` in milliseconds and `after(ms, callback)` returning a cancellation function. |
| `randomBytes` | Supply 16 fresh cryptographically secure bytes per binding. Defaults to Web Crypto. |
| `claimTimeoutMs` | Local claim timeout, default 30 seconds. The server can expire the offer earlier. |

`budgetMs` is the remaining time at dispatch after subtracting the claim round trip. Reserve time for the receipt. Honor `signal` throughout asynchronous work.

[MITNA-1.0](LICENSE) · Source-available. The exclusion and redistribution terms in the license apply.
