# Shale

Shale is a distributed object store for **continuous CCTV recordings** and
similar large, immutable, loss-tolerant data. It keeps exactly one copy of each
lamina: no replicas, no erasure coding, no RAID. It spends nearly all raw HDD
capacity on data, keeps HDD I/O sequential, and treats a lost lamina as a gap
in the recording rather than a failure. Shale does not repair failures. It
isolates them, and it uses source, set, and time information to shape what a
failure takes away.

Around the store, Shale ships the two ends a CCTV deployment needs: a
**producer** that turns cameras into laminae, and a **relay** that shows a
camera live to viewers over WebRTC without touching the store.

This file is the entry point to the design. The design itself lives in
[`docs/`](docs/).

## Quick start

One machine, no camera and no spare disk: the store is a directory on this
filesystem, and the three cameras are patterns ffmpeg draws for itself. It
needs Go, ffmpeg, and Node for the console
([§40.4](docs/17-console.md#404-serving-it)); a binary built without the
console is the same deployment with that one page missing.

People and tenants are [roster](https://github.com/lesomnus/roster)'s, which
Shale reaches and does not run
([§33.1](docs/10-security.md#331-trust-model)). In a checkout of roster
beside this one (`../roster`), roster's own quick start, then two tenants
with Shale installed in each -- `acme`, a customer, and `cluster`, whose
people operate the cluster -- and the key Shale acts with there. The roster
to build is the one `go.mod` pins, whose API is what this Shale was written
against. Its API is plaintext here, so it listens on loopback, and the
`umask` keeps the key and roster's database to you:

```sh
git checkout "$(cd ../shale && go list -m -f '{{.Version}}' github.com/lesomnus/roster | sed 's/.*-//')"
umask 077
export ROSTER_SERVER_ADDR=127.0.0.1:50051 ROSTER_SERVER_HTTP_ADDR=127.0.0.1:8080
go build -o roster ./cmd/roster
./roster init                                    # roster's operator, admin
./roster serve &                                 # its data plane
./roster --as admin tenant add @acme             # each arrives with its admin
./roster --as admin tenant add @cluster
./roster --as admin control key add --allow /roster.NominationService/List,/roster.SyncService/Watch shale > shale.key
for t in acme cluster; do
  ./roster --as admin app install --tenant $t --serves '/shale.*/*' --administer admin \
    --allow /roster.HolderService/Get,/roster.HolderService/Reaches,/roster.HolderService/Add,/roster.TenantService/Get,/roster.VouchService/Verify,/payday.TokenService/Introspect,/roster.EmailService/List,/roster.MailDomainService/List \
    shale
done
./roster --as admin vouch reset @acme/admin      # a password for the console, printed once
./roster --as admin vouch reset @cluster/admin
```

Then Shale, here:

```sh
export SHALE_AUTH_ROSTER_ADDR=127.0.0.1:50051 SHALE_AUTH_ROSTER_INSECURE=true SHALE_AUTH_ROSTER_KEY=file:../roster/shale.key
cd ts && npm install && npm run build && cd ..   # the console, into web/console/dist
go build ./cmd/shale                             # which the binary embeds
./shale init --dev ./dev                         # CA, keys; the tenants roster serves
./shale serve all --dev ./dev                    # both APIs, a Storage Node, a Relay, a Satellite
```

`--dev <dir>` is [§34.7](docs/11-deployment.md#347-single-machine)'s single
machine: SQLite, plaintext on loopback, everything under `./dev`, and the
node's one sink is `./dev/sink`. A directory is a sink like any other
([§22.2](docs/07-storage-node.md#222-sinks-and-devices)); to keep the
recordings somewhere larger, say where and how much of it is Shale's, in a
`shale.yaml` in the directory you run it from (or wherever `--config` says;
[§34.1](docs/11-deployment.md#341-one-binary-one-command-per-role)):

```yaml
storage:
  sinks:
    - path: /srv/shale
      capacity: 200GiB   # what Shale may fill; required when anything else shares the filesystem
```

Then a set to record into, and a smaller segment so they land while you are
watching — the default 64 MB target is four minutes of a 2 Mbps camera,
where 4 MiB is seventeen seconds ([§25](docs/07-storage-node.md#25-lamina-size)):

```sh
./shale --dev ./dev --as @acme/admin set add @acme/cam-set
./shale --dev ./dev --as @cluster/admin upload-policy add @quick '{"version":1,"bounds":{"min_lamina":1048576,"target_lamina":4194304,"max_lamina":16777216}}'
./shale --dev ./dev --as @cluster/admin upload-policy activate @quick
./shale serve producer --demo 3 --dev ./dev      # a second terminal; the rest go in a third
```

`--demo 3` is a producer with nothing attached
([§38.1](docs/15-producer.md#381-inputs)): ffmpeg draws `testsrc2`,
`cellauto` and Conway's `life` at 1280×720 30 fps and plays a 440, 554 or
659 Hz tone under each, so the three are told apart on sight and by ear.
Nothing is read from a file, and every pattern moves — a still image encodes
to under a tenth of the bitrate, which would fill a segment in a day and
teach the wrong numbers. Everything downstream is what a camera gets:
registration, a negotiated ceiling, cutting on the phase, the upload, the
relay.

It joins and waits to be adopted, as every host does outside development
mode ([§33.4](docs/10-security.md#334-joining-and-adoption)); `--dev` adopts
the node, the relay and the satellite by itself (`control.auto_adopt`, off
everywhere else), a producer never. Adopt it for the set
from the console's Hosts page, or here:

```sh
./shale --dev ./dev --as @acme/admin producer pending
./shale --dev ./dev --as @acme/admin producer adopt @acme/<alias> '{"set":{"slug":{"alias":"cam-set","tenant":{"alias":"acme"}}}}'
```

The console is <http://127.0.0.1:7402/>, served by the control plane itself.
Sign in to the tenant surface as `acme` / `admin` with the password roster
printed; **Hosts** and **Devices** ask for the cluster one as well, `cluster`
/ `admin` ([§40.1](docs/17-console.md#401-two-surfaces-two-sign-ins)). Within a
minute there is something on every page:

- **Cameras** — three cards, each recording at 2.0 Mbps of its 2.0 Mbps
  ceiling, 30 fps, a keyframe every 2 s, under the producer's last heartbeat.
- **Segments** — laminae as they are cut and committed, about 4 MB every
  seventeen seconds, and the last hour of each camera as a strip of what is
  stored and what is missing.
- **Live** — the three patterns playing over WebRTC through the relay, which
  never touches the store ([§39](docs/16-relay.md#39-relay)).
- **Playback** — any camera at any moment: pick a time on the axis and the
  recording plays from there, "10 s ago" comes from the relay's window, and
  two marks download as one MP4 ([§40.5](docs/17-console.md#405-playback)).
  That download, and `shale lamina export`, are off until the control plane is
  started with `export.enabled: true` (`SHALE_EXPORT_ENABLED=true`;
  [MP4 downloads](docs/mp4-export.md)).
- **Hosts**, **Devices** — the node, the relay and the producer, and the one
  sink with its free space and health.

`./dev` holds all of it, recordings included: stop both processes and delete
it to start over.

## Reading order

Read top to bottom for the full picture. Each document stands on its own once
you know the overview and data model.

| # | Document | Sections | What it covers |
|---|---|---|---|
| 1 | [Overview](docs/01-overview.md) | §1–§6 | Target workload (CCTV), design principles, architecture, the roles of Control Plane, Storage Node, Producer, and Reader, and the project's philosophy. **Start here.** |
| 2 | [Data Model](docs/02-data-model.md) | §7–§10 | Tenants, sites, sources, sets, producers, readers, zones, and epochs; lamina and write-attempt state machines; host/node/device/sink identity; time semantics. |
| 3 | [Placement](docs/03-placement.md) | §11 | How a new lamina is assigned to a sink: weighted rendezvous hashing over all nodes with eligibility as fallback, set spread across nodes and devices, and `epoch` as the loss-shape knob. |
| 4 | [Write Path](docs/04-write-path.md) | §12–§16 | Allocation and pre-allocation horizon, live and buffered resumable uploads, commit semantics, retries, duplicates and orphans, partial laminae, and producer backpressure. |
| 5 | [Read Path](docs/05-read-path.md) | §17–§19 | Paged set and time-range queries, read chunks and prefetch, reading while GC deletes, and the states and gap reasons readers see. |
| 6 | [Retention and GC](docs/06-retention-gc.md) | §20–§21 | `date_expired` and `date_deleted` (read like a certificate expiry), rescheduling instead of holds, the daily sweep, row retention; watermark-driven lazy GC with node-proposed, CP-approved deletions and tenant fair share. |
| 7 | [Storage Node](docs/07-storage-node.md) | §22–§25 | HDD layout and filesystem requirements, sinks and devices, no SSD in the data path, `O_DIRECT`, self-describing storage format, the starvation-free Device Queue, and lamina size. |
| 8 | [Sizing and Hardware](docs/08-sizing.md) | §26 | NIC, HDD-bandwidth, capacity × retention, and RAM ceilings per node, and which hardware to add when each one binds. |
| 9 | [Operations](docs/09-operations.md) | §27–§32 | Health and quarantine, failure semantics and sink adoption, metadata index rebuild, integrity, observability, and CLI. |
| 10 | [Security](docs/10-security.md) | §33 | People and hosts, the tenant wall, CP-signed access tokens, key storage and rotation, joining and adoption of hosts, the built-in CA and its rollover, and what each compromise costs. |
| 11 | [Deployment](docs/11-deployment.md) | §34 | One binary, one command per role; Kubernetes, Ubuntu with systemd, a single machine, and containers; events from nodes and directives to nodes without a queue; node addressing. |
| 12 | [API](docs/12-api.md) | §35 | payday conventions, the two gRPC surfaces, entities and their custom RPCs, the HTTP/QUIC data plane, and the node control API. |
| 13 | [Configuration](docs/13-configuration.md) | §36 | Every tunable with its default, bounds, and who sets it; open decisions; rejected alternatives; running a Reader. |
| 14 | [Glossary](docs/14-glossary.md) | §37 | Definitions of all terms. |
| 15 | [Producer](docs/15-producer.md) | §38 | The producer program: inputs and the fragmented MP4 contract, cutting at keyframes, managed capture with ffmpeg and its three tiers of tuning, camera discovery and registration, choosing the bitrate ceiling as a feedback loop, heartbeats, live output. The client side Shale ships; the storage design does not depend on it. |
| 16 | [Relay](docs/16-relay.md) | §39 | Live viewing: a stateless host that takes a producer's streams on demand and serves viewers over WebRTC (WHEP); assignment of producers to relays, tokens, instant start, capacity, failures. Never touches storage. |
| 17 | [Console](docs/17-console.md) | §40 | The operator's page: adoption, the quarantine queue, cameras and their state, segments arriving, live view; how it stays current; the sandbox it is developed against, the control plane compiled into the page with simulated hosts. |
| 18 | [Satellite](docs/18-satellite.md) | §41 | A host producers upload through: the Storage Node's upload protocol, forwarded to the node each token names; who may use it and how it is assigned, the memory budget, `upload_via`, failures, `retain: accepted` (store and forward, its pool and its losses), the one `serve all` runs, and what it is to do next. |
| — | [Placement Decisions](docs/placement-decisions.md) | D1–D9 | Decision report behind §11: scenario, requirements, the options considered, and why each one was chosen or rejected. |
| — | [Kubernetes Tutorial](docs/tutorial-k8s.md) | — | A walk-through of §34.5 and §28.4: standing a deployment up on storage borrowed from a file server, recording into it, and changing the disk under it when the one you ordered arrives. |
| — | [Producer Bench](docs/producer-bench.md) | — | Measurements of a Raspberry Pi 400 recording one camera: encoder quality and bitrate, audio in the same segment, CPU load and temperature. Reference for producer hardware; not part of the storage design. |

## Reading paths by role

| If you are… | Read |
|---|---|
| Evaluating whether Shale fits | Overview → Sizing → Configuration |
| Implementing the Control Plane | Overview → Data Model → Placement (+ decision report) → Write Path → Retention and GC → Security → Deployment → API |
| Implementing the Storage Node | Overview → Data Model → Write Path → Read Path → Storage Node → Retention and GC → Operations → Security → API (§35.6, §35.7) |
| Building or running a producer | Overview → Data Model → Write Path → Security (§33.2, §33.4) → API → Producer → Satellite |
| Building a media server or a viewer (reader) | Overview → Data Model → Read Path → Security (§33.2, §33.4) → Running a Reader (§36.4) → API |
| Building a live viewer or a monitoring wall | Overview → Security (§33.1, §33.2) → Relay → API (§35.4, §35.8) |
| Operating a cluster | Overview → Sizing → Deployment → Security (§33.4) → Storage Node (sinks, §22.2) → Operations → Retention and GC |

## Conventions

- **Section numbers are global** across `docs/`, so a reference such as
  §12.2 is unambiguous in every document, and all references are links.
- **Terms.** Laminae live in **sinks**. A sink sits on a **device**, the
  physical unit that fails and that serializes I/O. **HDD** is used only for
  hardware and media behavior (sizing, seeks, sequential throughput). "Disk"
  is not used as a term. In production each HDD is one device holding one
  sink ([§22.2](docs/07-storage-node.md#222-sinks-and-devices)). A machine
  running Shale is a **host**, never a device: a Storage Node, a Producer, or
  a Reader ([§9](docs/02-data-model.md#9-identity)). A camera is a
  **source**; the host that uploads a set of sources is its **producer**.
- Defaults quoted in the text (lamina size, epoch, timeouts, watermarks) are
  decided values. [§36.1](docs/13-configuration.md#361-configuration-reference)
  lists every one of them with its scope and bounds, and
  [§36.2](docs/13-configuration.md#362-open-decisions) lists what is still open.

## Running it

Every push to `main` publishes the binary as the
[`edge` release](https://github.com/lesomnus/shale/releases/tag/edge)
(`shale-linux-amd64`, `shale-linux-arm64`, `SHA256SUMS`) and as the image
`ghcr.io/lesomnus/shale:edge` (and `:<commit>`), the same bytes in both.
A version is on [its own release](https://github.com/lesomnus/shale/releases),
with a Debian package per architecture beside the binaries, and is the image
`ghcr.io/lesomnus/shale:X.Y.Z`; a deployment that is to stay put takes that
one. `:latest` is the highest version that is not a pre-release.

The binary is `cmd/shale` and the design's commands are its subcommands
([§34.1](docs/11-deployment.md#341-one-binary-one-command-per-role)); the
quick start above is all of them on one machine, and `./shale config env`
prints every variable a deployment can be told through.

Without a browser, `./shale --dev ./dev --as @acme/admin live --for 8s
@acme/cam-set` watches a set through the relay that `shale serve all` runs
(§39) and reports what arrived, and `web/live.html` plays one source in a
browser from what `Live` answers.
`deploy/compose/` is the same single machine as containers beside
PostgreSQL, with TLS on; `deploy/systemd/` is several machines under
systemd; `deploy/k8s/` is the Kubernetes deployment of §34.5, walked
through in [the Kubernetes tutorial](docs/tutorial-k8s.md). `go test ./...`
runs the end-to-end harness (`internal/e2e`), which allocates, uploads, and
reads back through `Timeline`, on SQLite, or on PostgreSQL with
`SHALE_E2E_DB_DSN` set. CI runs both, in shards side by side: the `test` job
everything on SQLite, `race` the same under the race detector, and the
`postgres` job `cli`, `server/core` and `internal/e2e` on a PostgreSQL 17, a
database to each shard, since every control plane the harness starts empties
the database first. `CLAUDE.md`, "Testing", has the commands that run the
shards here, in a quarter of the time `go test` takes, on SQLite and on
PostgreSQL.
`CLAUDE.md` says how the generated code and
the hand-written layers fit.

## Releasing

A pushed tag `vX.Y.Z`, or `vX.Y.Z-rc.1` for a pre-release, is a release;
`.github/workflows/image.yml` does the rest.

1. Check that the commit is on `main` and that its CI is green: the tag's run
   builds and publishes, and tests nothing.

   ```sh
   git fetch origin
   gh run list --branch main --commit "$(git rev-parse origin/main)"
   ```

2. Tag it and push the tag:

   ```sh
   git tag v0.1.0 origin/main
   git push origin v0.1.0
   ```

3. Watch the `image` run (`gh run watch`). It leaves:

   - the image `ghcr.io/lesomnus/shale:0.1.0` for amd64 and arm64, and
     `:latest` on it unless this is a pre-release or a higher version is out;
   - the GitHub release `v0.1.0`: `shale-linux-amd64`, `shale-linux-arm64`,
     `shale_0.1.0_amd64.deb`, `shale_0.1.0_arm64.deb`, `SHA256SUMS`, and
     notes that name the image's digest and list what was merged since the
     version before. The first version, and its candidates, have none before
     them: write what they are with `gh release edit v0.1.0 --notes-file`,
     keeping the line with the digest.

   `shale version` says `0.1.0` in all of them. `edge` stays `main`'s.

The run refuses a tag that is not such a version, one whose commit is not on
`main`, and one that has a release already. A refused tag is deleted
(`git push --delete origin v0.1.0`, `git tag -d v0.1.0`); a run that failed
for another reason before the release was out is run again. Once it is out, a
mistake is corrected by the next version: do not move a released tag, and do
not make the release by hand first, which the run would take for one already
out. The Debian package of `0.1.0-rc.1` has the version `0.1.0~rc.1`, so that
`0.1.0` upgrades it.

## License

Apache License 2.0. See [LICENSE](LICENSE).
