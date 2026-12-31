# Where clienttools fits

Client-side tools are an established pattern. The question that shapes this library is narrower. Can a Go function in an existing agent loop wait for an authenticated, replay-safe reply from one particular window, even if a different replica receives it?

## What to reuse

| Starting point | Existing mechanism | Where the integration differs |
| --- | --- | --- |
| [AI SDK UI](https://ai-sdk.dev/docs/ai-sdk-ui/chatbot-tool-usage) | A browser handler supplies tool output to the chat. The [chat implementation](https://github.com/vercel/ai/blob/main/packages/ai/src/ui/chat.ts) can start a follow-up request. | Here, a Go caller stays live across the round trip. The browser sends one bounded receipt. |
| [AG-UI frontend calls](https://github.com/ag-ui-protocol/ag-ui/blob/main/docs/spec/1.0/events/tool-calls.mdx) and [CopilotKit](https://docs.copilotkit.ai/langgraph-typescript/frontend-tools) | The application can answer outstanding calls across a run boundary. The [ADK integration](https://github.com/ag-ui-protocol/ag-ui/blob/main/integrations/adk-middleware/python/src/ag_ui_adk/adk_agent.py) also handles persistence and ordering. | The clienttools signal and response are a host side channel. When used within an AG-UI producer, present the completed operation as a producer-owned tool. An ordinary AG-UI frontend call has its own continuation semantics. |
| [LiveKit frontend RPC](https://docs.livekit.io/agents/logic/tools/forwarding/) | An agent can already wait for a participant to fulfill a call. | This is a close fit when a room transport exists. clienttools needs only a host event and a path back to any broker. |
| [MCP tools](https://modelcontextprotocol.io/specification/2026-07-28/server/tools) and [WebMCP](https://developer.chrome.com/docs/modern-web-guidance/guides/webmcp/webmcp) | A server or page can expose discoverable, structured capabilities. | Those definitions can inform a trusted catalog. The window binding, grant and return path are separate concerns. No MCP server or browser extension is required. |
| [LangGraph interrupts](https://docs.langchain.com/oss/javascript/langgraph/interrupts) | A workflow can suspend durably, accept new input and resume. | Use that model when humans need time. A short tool call is a poor place to hold a long-lived approval. |

## Decisions that matter in production

**Identify an invocation independently of its name and model ID.** A [report about repeated actions](https://github.com/ag-ui-protocol/ag-ui/issues/3271) describes a previous success being reused for a new UI action. [Response-scoped IDs can repeat](https://github.com/vercel/ai/issues/17347) across model steps. Every Go invocation gets its own random ID. Only the host's model adapter needs to know the provider's ID.

**Replay the notification, keep the grant private.** Sending the arguments on a broadcast stream is convenient until a second tab, a replay or a late subscriber can act on them. A separate claim adds one round trip. In exchange it checks the active generation, exact binding and current permission at the last server-controlled point.

**Keep evidence per call.** A [parallel frontend tool discussion](https://github.com/ag-ui-protocol/ag-ui/issues/1346) illustrates the cost of placeholders and partial batches. A receipt can arrive before the publisher returns. Reading persistent state after a wakeup handles both early and late receipts. Concurrent snapshot updates are ordered by the client's observation counter.

**Let the host decide what a tool means.** The server controls descriptions, schemas and policy. The client knows whether the local target still exists. It can decline before acting or report uncertainty after dispatch. The broker never selects a fallback tool, infers success from a stream write or instructs a model to repeat a side effect.

**Keep human decisions durable.** A native action with an immediate acknowledgement can use this protocol. A person choosing materials, approving terms or composing an answer may be away when the call expires. Store that request in the application's workflow and give the submitted answer its own authenticated entry.
