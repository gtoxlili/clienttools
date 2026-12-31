# @gtoxlili/clienttools

Give a server-side agent access to functions in the client that started its run. Dependency-free ESM with TypeScript declarations. The [Go library and runnable editor](https://github.com/gtoxlili/clienttools) provide the other half.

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

Use `http(url, authenticatedFetch)` for custom authentication, or implement the two methods of [Transport](https://github.com/gtoxlili/clienttools/blob/main/web/src/index.ts). The default HTTP adapter retries a failed report once on a network error or 5xx response. It never re-invokes the handler to reconstruct the result.

[MITNA-1.0](LICENSE) · Source-available. The exclusion and redistribution terms in the license apply.
