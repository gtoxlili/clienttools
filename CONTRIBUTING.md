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

To check the local SDK package, compare the license copies and review the package contents from `web/`.

```sh
cmp ../LICENSE LICENSE
npm pack --dry-run
```

The Go round-trip benchmark uses a synchronous in-process client. It includes schema validation, offer, claim, receipt and result processing. It excludes the network and model.

```sh
go test -run '^$' -bench RoundTrip -benchmem
```

When changing coordination, exercise the same failure on both backends. A test for a missing receipt should observe both the reported status and any actual side effect.

## Version tags

After verification on `main`, [CI/CD](.github/workflows/ci.yml) pushes two immutable tags in one atomic operation. `vX.Y.Z` points to the tested Go source. `web-vX.Y.Z` points to a separate Git history containing only the compiled SDK, declarations, manifest, README and license. Its manifest records the source commit in `gitHead`. No registry credentials or generated commits on `main` are needed.

The [version script](.github/release.mjs) uses the development manifest's version for the first pair. Subsequent versions come from Git tags. It considers all library changes since the last release. A `feat:` commit bumps the minor version. A breaking change marked with `!` or a `BREAKING CHANGE:` footer bumps the minor version during 0.x and the major version thereafter. Other library changes bump the patch version. Documentation, examples, tests and CI-only changes skip versioning.

To retry a failed release, rerun CI/CD on `main`. An already released commit or an older run produces no new version. Never move a published tag.
