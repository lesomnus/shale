# Working on shale

A [payday](https://github.com/lesomnus/payday) app. Most of it is **generated
from `proto/`**, so the usual shape of a change is: edit the schema, regenerate,
then write the part no schema can state.

`README.md` is the long version of everything below.

## Regenerate after touching the schema

```sh
go tool pd gen .          # messages, ent schema, servers, layers
go tool pd gen --ts .     # and the TypeScript half
go tool pd gen --check .  # what CI runs: fails if anything moved
```

A generated file that was not regenerated **compiles perfectly and is wrong**.
If you edited anything under `proto/`, you are not done until `pd gen --check`
exits 0.

```sh
go tool pd doctor .       # what would go wrong, before it does
```

## Upgrading payday

```sh
go get github.com/lesomnus/roster@<the roster generated with that payday>
go tool pd upgrade --payday <that payday's commit> .   # go get, tidy, its floors, and its pd gen --ts
buf dep update                                         # when pd gen says the payday options are older
go tool pd gen --check --ts . && go tool pd doctor .
```

roster first: Shale links the roster generated with the payday it links, and
a generated stamp from another payday is refused when it runs (`pd.Check`).
`pd upgrade` commits nothing, and payday's `docs/migrating.md` says what else
each entry since the last pin asks. Renovate leaves payday, protobuf-orm and
roster alone (`renovate.json`, payday's `renovate/app` preset): only this
moves them.

## Do not edit — regenerate

| | |
| --- | --- |
| `*.g.go`, `*.pb.go` | wherever `go_package` puts them |
| `server/bare/`, `server/pd/`, `internal/ent/` | in whole |
| `proto/payday/` | in whole — payday's entities, **copied** in |
| `proto/**/*_svc.g.proto` | the generated contract of an entity |
| `ts/gen/` | in whole |

**`.g` means a generator wrote it.** Everything else is yours — including
`proto/app/*.proto`, `proto/ext/**` (overlays), `cmd/`, and `ts/src/`.

To add a field to one of payday's entities, write an **overlay** in
`proto/ext/payday/`. Editing `proto/payday/` directly is undone by the next
generation.

## Adding an entity

```sh
go tool pd entity add --tenanted --watch Widget .
```

Use this rather than writing the file. It picks a free domain number and writes
the tenancy out — the two things that are cheap to get wrong and expensive to
find later.

Field numbers are read by name across every entity:

- **1** key · **2** tenant · **3** *yours, a set smaller than a tenant* ·
  **4** `alias` · **5** `name` · **6** `desc` · **7** `labels` ·
  **13/14/15** the timestamps
- **8–12 and 16+** are yours. An entity that does not want 4–7 **leaves those
  numbers empty** rather than spending them on something else.

## Writing a layer

A layer embeds `Overlay` — and must also write `WithDriver`, which nothing
inherits:

```go
func (s Core) WithDriver(drv dialect.Driver) (api.Server, error) {
	next, err := enttx.Rebind(s.Next(), drv)
	if err != nil {
		return nil, err
	}

	return New(next), nil
}

var (
	_ api.Server               = Core{}
	_ enttx.Binder[api.Server] = Core{}
)
```

Leave it out and **nothing fails until a transaction is opened** — a batch, or a
multi-write RPC — because `enttx.Rebind` asks at run time. `pd doctor` finds it.

Note it is `enttx.Rebind(s.Next(), ...)` and not `s.Next().WithDriver(...)`:
`Next()` answers the generated `Server` interface, which deliberately has no
such method.

**Do not edit the generated `Gate`.** Your authorization goes in your own layer
in front of it, or into the `gate.Policy` you inject.

## Two servers, and one of them has no wall

`cmd/serve.go` builds `Walled` and `Ungated`. `Ungated` is not a privilege — it
is an instance the wall was never installed on, for work that cannot be done
from inside a tenant (`init`, resolving who is calling).

**Never hand `Ungated` to anything a caller can reach.** There is no superuser
flag to check; the wiring is the whole of the control.

## The wall is a predicate, so it only applies to reads

`Add` has no row to narrow, so it is gated in the generated `Gate` layer
instead. If you are reasoning about who may create something, that is where it
is decided.

## Running

```sh
export SHALE_AUTH_ROSTER_ADDR=127.0.0.1:50051 SHALE_AUTH_ROSTER_INSECURE=true SHALE_AUTH_ROSTER_KEY=file:<shale.key>
go run ./cmd/shale init          # CA and keys; people are roster's (README, Quick start)
go run ./cmd/shale serve
go run ./cmd/shale config env    # every variable this can be told through

cd ts && npm install && npm run dev
```

## Testing

`go test ./...` is everything on SQLite, and most of its half hour is
`internal/e2e`: over two hundred tests one after another, which wait more
than they compute. So that package is run in shards, by CI and here. Each
test starts its own deployment on ports the system picks, so four processes
do not meet:

```sh
go test -c -o /tmp/e2e.test ./internal/e2e    # or with -race
for k in 1 2 3 4; do
  run=$(python3 .github/scripts/e2e_shard.py $k/4 /tmp/e2e.test) &&
    (cd internal/e2e && exec /tmp/e2e.test -test.timeout 45m -test.run "$run") > /tmp/e2e-$k.log 2>&1 &
done; wait
tail -qn 1 /tmp/e2e-?.log                     # four times PASS, or read the log
go test $(go list ./... | grep -v '/internal/e2e$')
```

CI (`.github/workflows/ci.yml`) runs all of it three times, side by side:
`test` on SQLite, `race` on SQLite under the race detector and `postgres`,
each as a job for the other packages and four or six for the shards of
`internal/e2e`. `TestLiveFanOut` is not run with `-race`, which it is too slow
for (`-test.skip '^TestLiveFanOut$'`). `checks` has what needs no test (`pd gen --check`, the console, the builds, vet). It does
not run for a change to `docs/` or `*.md` alone.

### On PostgreSQL

CI's `postgres` job runs `cli`, `server/core` and `internal/e2e` on
PostgreSQL 17. A change that touches a query, a lock, a migration or the
scopes passes it too; the same here, on databases that hold nothing else.
**One process to a database**: each control plane the harness starts empties
it first, so the packages go one at a time and each shard has its own. The
server's default hundred connections are enough for the four together, and
are meant to be: a server a test builds gives back its pool and its watch
broker's connections when it is closed, and "too many clients" part way
through means one does not.

```sh
docker run -d --rm --name shale-e2e-pg -p 5432:5432 -e POSTGRES_USER=shale \
  -e POSTGRES_PASSWORD=shale -e POSTGRES_DB=shale_e2e \
  postgres:17-alpine
SHALE_E2E_DB_DSN='postgres://shale:shale@localhost:5432/shale_e2e?sslmode=disable' \
  go test -p 1 -count=1 ./cli ./server/core

go test -c -o /tmp/e2e.test ./internal/e2e
for k in 1 2 3 4; do
  docker exec shale-e2e-pg createdb -U shale shale_e2e_$k
  run=$(python3 .github/scripts/e2e_shard.py $k/4 /tmp/e2e.test) &&
    (cd internal/e2e && SHALE_E2E_DB_DSN="postgres://shale:shale@localhost:5432/shale_e2e_$k?sslmode=disable" \
      exec /tmp/e2e.test -test.timeout 45m -test.run "$run") > /tmp/e2e-$k.log 2>&1 &
done; wait
tail -qn 1 /tmp/e2e-?.log
```

## `auth.Plain` is not for production

It believes what the caller writes. It is right for tests and a sandbox, and
`serve.go` wires it in development mode because the alternative is an app that
cannot be run until there is a certificate authority. For a browser there is
`auth/authsession`, which serves the sign-in endpoint and mints the cookie;
what it takes from this app is a `Verify`, and here that is a question to
roster.

## People are roster's

Who somebody is lives in [roster](https://github.com/lesomnus/roster), in the
control plane's process by default (`internal/identity`) or elsewhere
(`auth.roster.addr`). Shale's `Tenant` and `Holder` rows are anchored on
roster's identifiers and made on demand (`cmd/identity.go`); nothing here
holds a password. Two consequences for a change:

- **payday's version is roster's.** Shale links roster, and a payday app
  refuses to run on a payday it was not generated by, so `go.mod` pins the
  payday roster pins: move roster first, then payday with `pd upgrade`
  (above).
- **Two apps in one process** means two schemas' domain numbers and words in
  one `pdid` registry: a word both write (`site`) answers nobody, and only
  the full name (`shale.Site`) resolves. Do not write `#site:` slugs in
  anything the control plane runs.

## Reference

- `README.md` — the same ground at length
- <https://github.com/lesomnus/payday/tree/main/docs> — the guides and the
  references behind them

## Shale specifics

- `internal/relay` is the live path (§39): `RelayIngest` from producers,
  WHEP to viewers through pion. `internal/fmp4` reads fragmented MP4, the
  one container laminae are (§38.1): the producer cuts by its fragments and
  writes the index a lamina ends with, the relay takes the samples out of
  them. The producer's tee is `internal/producer/relay.go`, fed from a
  capture's live output (`split.go`, §38.7) beside the recording; the CP's
  assignment and tokens are `server/core/live.go`.

- `server/core` is the hand-written layer: every custom RPC of §35.4 and
  §35.5, plus rules on a few generated verbs (a Source's ordinal, a
  SiteMember's one-of). `cmd/serve.go` stacks it and decides the two API
  surfaces; `server/core/gatepolicy.go` says who may call what on each.
- Hosts are `internal/storage` (the node), and later `internal/producer`,
  `internal/reader`, `internal/relay`, `internal/satellite` (the upload
  proxy producers go through, §41; the CP's side is
  `server/core/satellite.go`); `internal/hostagent` is what they share
  (key, join, certificate, dialing). `internal/upload` is the upload
  client, resume and failover across candidates (§12.2, §13), which a
  producer runs for its segments and a satellite for those it took under
  `retain: accepted` (§41.9). `internal/token` is the access
  token; `internal/placement` the HRW scheduler; `internal/pki` the CA.
- Development mode (`--dev <dir>`) is plaintext with the plain header; the
  e2e harness in `internal/e2e` starts `serve all --dev` in-process: both
  APIs, a node, a relay and a satellite (§41.10), each on a port the
  system picks, the node and the satellite in `cli.Running`. Shale runs no
  roster, in development or in tests: each test reaches a real roster on
  loopback, `internal/testroster`, which makes `acme` (its `admin`) and
  `cluster` (`ops`), Shale's deployment key and the people a test adds
  (`c.roster`); `alsoServes` adds tenants before the deployment starts. A test that
  starts satellites of its own leaves that one out (`noBuiltInSatellite`).
- `ts/` is the console (§40): Vite + React over payday's client layer,
  `ts/gen` from `pd gen --ts`, payday's TypeScript package from npm, at
  or above the floor the payday `go.mod` pins holds it to (`pd versions`).
  `wasm/main.go` is the sandbox,
  the control plane compiled into the page, and `internal/sandbox` the
  hosts it plays; `npm run sandbox:build`, `npm run dev`, then `?sandbox`.
  Node lives in `~/sdk/node` here, beside Go.
- The design documents in `docs/` are the specification; a `§` in a comment
  points at them. Keep them in step when behavior changes.
- Korean in chat, English in code and documents.
