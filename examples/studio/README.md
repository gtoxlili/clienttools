# Pressroom

A small poster editor with a Go agent and a browser that owns the artwork. Run from the **repository root** with Go 1.26+, Node.js 22+ and npm.

```sh
npm --prefix web ci
npm --prefix web run demo
```

Open [127.0.0.1:8787](http://127.0.0.1:8787). Select Planet, Sun, Type or Rings. Run a proof and expand the tool rows. Switch layers during a preview to see a conflict. Undo restores the previous ink. Changes live in this page until reload.

## Two ways to run

**Local rules** is a deterministic controller. It reads the selection, queries the server's ink library and asks the browser to preview candidates. It commits the first different ink in the chosen family that the editor measures at 4.5:1 or better. The measurement compares solid ink to paper using relative luminance, rounded down to two decimals. It does not analyze overlapping artwork.

**Model mode** replaces that controller with a tool-calling Chat Completions loop. After the first build, supply `OPENAI_API_KEY` to the server and run

```sh
CLIENTTOOLS_MODEL=gpt-6-luna go run ./examples/studio
```

The prompt is editable in model mode. One request to try is

> I like Lagoon. Can you try it on my selection? Save the closest cool stock ink that reaches 4.5:1 and tell me what you measured.

The [captured run](../../docs/pressroom.png) tried two inks. The model chooses its own actions and may behave differently. The saved indicator reflects an actual local commit. A model's text alone cannot confirm the edit.

Use `PORT` to change the loopback port. Set `OPENAI_BASE_URL` to a trusted compatible base URL including its version path. The server appends `/chat/completions`. The model receives the prompt and tool inputs and results, including layer names, ink values and revisions. Calls may be billable. The default mode never contacts a model.

## Source map

| File | Responsibility |
| --- | --- |
| [main.go](main.go) | Session cookie, detached run, SSE replay, stop and exchange routes |
| [agent.go](agent.go) | Server catalog, ink library and deterministic controller |
| [model.go](model.go) | Real model loop with fresh definitions on each step |
| [public/app.js](public/app.js) | Local state, measurements, editor handlers, revision checks and trace |

The example deliberately binds to loopback, shares one active run per cookie, and displays synthetic arguments and receipts on a private stream. A production host should supply its own authentication, admission limits, redaction and storage. A tab closing can leave the run alive until a receipt timeout or the two-minute run limit.
