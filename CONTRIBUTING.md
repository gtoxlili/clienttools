# Contributing

Read the [license](LICENSE) before contributing or processing this project. Include the same license header as neighboring source files. Keep the public protocol consistent across Go, TypeScript and [the wire reference](docs/protocol.md).

Use Go 1.26 or newer and Node.js 22 or newer. From the repository root, run

```sh
go mod tidy -diff
go test -race -vet=all ./...
npm --prefix web ci
npm --prefix web test
```

The Go suite skips Redis unless `CLIENTTOOLS_REDIS` is set. To run both backends against an ephemeral loopback container on a random port, use

```sh
(
  set -eu
  id=$(docker run -d --rm -p 127.0.0.1::6379 redis:8-alpine redis-server --save "" --appendonly no)
  trap 'docker stop "$id" >/dev/null' EXIT
  export CLIENTTOOLS_REDIS=$(docker port "$id" 6379)
  go test -race -vet=all -count=1 ./...
)
```

The browser suite builds a temporary example binary and starts isolated headless Chromium. It uses the local controller even if model credentials exist. It interrupts the response stream, replays earlier events, races another tab, drops real receipt requests and checks undo history.

```sh
cd web
npx playwright install chromium --only-shell
npm run browser
```

Before publishing the SDK, compare the license copies and review the package contents from `web/`.

```sh
cmp ../LICENSE LICENSE
npm pack --dry-run
```

The Go round-trip benchmark uses a synchronous in-process client. It includes schema validation, offer, claim, receipt and result processing. It excludes the network and model.

```sh
go test -run '^$' -bench RoundTrip -benchmem
```

When changing coordination, exercise the same failure on both backends. A test for a missing receipt should observe both the reported status and any actual side effect.
