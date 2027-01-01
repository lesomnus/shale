# Shale — Deployment

## 34. Deployment

### 34.1 One binary, one command per role

```text
shale init                        # create the cluster: CA, signing key, KEK; nobody,
                                  # since people are roster's (§33.1)
shale serve control               # Control Plane, tenant API (producers, readers, tenant admins)
shale serve cluster               # Control Plane, cluster API (Storage Nodes, cluster operators)
shale serve storage  --cp <url>   # Storage Node
shale serve producer --cp <url>   # Producer: records the cameras of one set and uploads them
shale serve reader   --cp <url>   # Reader agent beside a media server (§33.4)
shale serve relay    --cp <url>   # Relay: live streams to viewers over WebRTC (§39)
shale serve satellite --cp <url>  # Satellite: producers upload through it (§41)
shale serve all [--dev <dir>]     # control, cluster, one Storage Node, one Relay, and one Satellite in one process
```

- `control` and `cluster` are **separate entry points**, not one server with a
  flag. The cluster API spans tenants, and no configuration of `shale serve
  control` can mount it, so a configuration mistake cannot expose it
  ([§35.2](12-api.md#352-two-api-surfaces)). Both are stateless and share the
  metadata DB.
- `shale serve all` serves both APIs on **separate listeners**. The cluster
  listener binds to localhost by default, under `serve all` and `serve
  cluster` alike ([§33.7](10-security.md#337-what-a-compromise-costs)); a
  deployment whose nodes are on other machines names an internal
  interface in `cluster.addr`, and nothing else opens it.
- A host needs one setting, the Control Plane's address. Everything else about
  its identity is done by joining and adoption
  ([§33.4](10-security.md#334-joining-and-adoption)).
- The binary knows nothing about Kubernetes. Configuration comes from a file
  (`/etc/shale/shale.yaml`), then environment variables (`SHALE_*`) over
  it, then the flags that stand for one of its values over both: `--addr`,
  `--cluster-addr` and `--as` (`client.*`), `--cp` and `--state` of
  `serve`, `--demo` of `serve producer`, and `--to` of `producer push`
  (`producer.push`). A flag counts only when it is given, and given empty
  (`--cp=`) it clears the value, as `SHALE_CP=` does. Help names the
  variable beside each of these flags, and `shale config` prints where
  every value came from. `--dev` is not one of them: development mode is
  applied over what was read ([§34.7](#347-single-machine)).
- The same binary is also the CLI. payday generates `get`, `ls`, `watch`,
  `add`, `patch`, and `erase` for every entity that declares them
  ([§32](09-operations.md#32-cli--processes)).
- Kubernetes manifests, systemd units, and container images only wrap this
  binary. Every deployment runs the same code paths, including authentication
  ([§33](10-security.md#33-authentication-and-authorization)).

### 34.2 External dependencies

| Dependency | Needed | Notes |
|---|---|---|
| Metadata DB | yes | **PostgreSQL** whenever more than one CP process runs; **SQLite** for `shale serve all` on a single machine |
| Watch broker | yes, built in | Watch streams must see writes from every CP process. With PostgreSQL the broker runs on the DB itself (LISTEN/NOTIFY), so there is no extra component. `shale serve all` uses an in-memory broker |
| Message queue | **no** | events are pushed from nodes to the cluster API, and directives from the CP to nodes ([§34.9](#349-events-and-directives)) |
| PKI | no | built-in CA ([§33.5](10-security.md#335-tls)); external certificates optional |
| Clock sync | yes | NTP on every machine ([§10](02-data-model.md#10-time-semantics)) |

`control` and `cluster` are always at least two processes, except in
`shale serve all`. That is why a shared broker is required rather than
optional.

**PostgreSQL requirements.**

- The connection used for `PushEvents` runs with `synchronous_commit = on`
  (the default). With asynchronous replication a failover can lose an
  acknowledged batch of commit events, and the node has already dropped it
  from its outbox. Periodic reconciliation ([§34.9](#349-events-and-directives))
  would repair that within a day, but the events path should not rely on it.
- `LISTEN` is not available on a hot standby and `NOTIFY` is not written to
  the WAL. After a failover the broker reconnects and every open `Watch`
  stream **re-sends its snapshot**, so a client never misses a change
  silently.
- Connection poolers in transaction mode (pgbouncer's default) do not carry
  `LISTEN`. Use session mode, or connect the broker directly.
- One CP replica at a time runs the background jobs, under a PostgreSQL
  advisory lock ([§34.9](#349-events-and-directives)).

**SQLite.** Time values must compare as times there, so a SQLite DSN
that names no time format is opened with the integer one: nanoseconds
since the epoch, which compare numerically, keep every digit and carry no
zone. payday's driver packages register the spelling each driver knows
(`_timefmt=unixepoch_nano` for `sqlite3`), and this deployment names none
in its own database, so it gets it. The
driver's text default trims the fractional seconds, which puts `…:42Z`
after `…:42.093Z`, and a row dated on the second slipped out of any
window ending a few milliseconds later in that same second. A database
written in text does not read under this format: recreate it, or rewrite
its datetime columns as integers first.

SQLite takes one writer at a time and does not queue the others, so the
control plane has its own writes take turns, in the order they came: one that
waits is not passed over by those that come after it.

### 34.3 State on disk

Everything except lamina data lives on the OS disk. None of it is lamina
data, so the "no SSD in the data path" rule
([§22.3](07-storage-node.md#223-no-ssd-in-the-data-path)) is not affected.

| Role | Path | Contents |
|---|---|---|
| CP | `/var/lib/shale/control` | KEK, CA key and certificate (or mounted Secrets), SQLite DB for `shale serve all`. The CA files are the first CA: once a rollover began, the CA set is in the database ([§33.5](10-security.md#335-tls)) |
| Storage Node | `/var/lib/shale/storage` | host key and certificate, CA bundle, cached key set |
| Storage Node | each sink path | lamina data, sink label |
| Producer | `/var/lib/shale/producer` | host key and certificate, CA bundle. Segments are held in RAM only ([§16](04-write-path.md#16-producer-backpressure)) |
| Reader | `/var/lib/shale/reader` | host key and certificate, CA bundle (`host.key`, `host.crt`, `ca.crt`), which the software beside it reads with ([§36.4](13-configuration.md#364-running-a-reader)) |
| Relay | `/var/lib/shale/relay` | host key and certificate, CA bundle, cached key set. No stream state: everything it carries is in RAM ([§39](16-relay.md#39-relay)) |
| Satellite | `/var/lib/shale/satellite` | host key and certificate, CA bundle, cached key set, the producers it serves (`producers.json`). No lamina data: what passes through is in RAM ([§41](18-satellite.md#41-satellite)) |

A host that loses its state directory has lost its key. It joins again on its
next start and is recognized by its hardware identity
([§33.4](10-security.md#334-joining-and-adoption)).

### 34.4 Environments

| | Kubernetes | Ubuntu (systemd) | Single machine | Docker |
|---|---|---|---|---|
| Tenant API | Deployment, ≥ 2 replicas, public Service/Ingress | `shale@control` | `shale serve all` | container |
| Cluster API | Deployment, ≥ 2 replicas, **internal** Service only | `shale@cluster`, internal interface | `shale serve all` (localhost) | container, internal network |
| Storage Node | DaemonSet on nodes labeled for storage | `shale@storage` | same process | container per host |
| Producer | — (an edge host) | `shale@producer` on the gateway | `shale@producer` | container on the gateway |
| Reader | `shale-reader` sidecar or host service beside the media server | `shale@reader` | same host | sidecar container |
| Relay | Deployment with hostNetwork or a LoadBalancer with UDP, one per site | `shale@relay` | same process | container, `--network host` |
| Satellite | — (beside the producers it serves) | `shale@satellite` | same process | container |
| DB | PostgreSQL | PostgreSQL | SQLite | PostgreSQL or SQLite |
| Sinks | hostPath | mount points | mount points or directories | bind mounts |
| Node network | **hostNetwork** | host | host | `--network host` |
| Secrets | Kubernetes Secrets | files, mode 0600 | files | mounted files |

### 34.5 Kubernetes

- **Tenant API**: a Deployment behind a Service that may be exposed through an
  Ingress or LoadBalancer. It speaks gRPC, so the Ingress must support HTTP/2,
  and it must pass client certificates through (TLS passthrough, or
  termination that forwards the verified client certificate), because
  producers and readers authenticate with them.
- **Cluster API**: a separate Deployment with a ClusterIP Service, or an
  internal LoadBalancer when Storage Nodes run outside the cluster. It is never
  exposed publicly.
- Both share the PostgreSQL DB, the KEK, and the CA through Secrets. A Job
  runs `shale init --k8s-secret` once: it initializes the database and puts
  the KEK, the CA, and the CP certificate into the Secret through its
  service account, so every CP pod mounts the same state directory. It
  makes nobody: people are roster's. Exactly
  one CP process runs the jobs and the directives, elected through an
  advisory lock on the database ([§34.9](#349-events-and-directives)).
- **Storage Nodes**: a DaemonSet restricted by a node selector to machines with
  storage HDDs.
  - **hostNetwork.** Producers connect to the one node that placement chose,
    so every Storage Node needs a stable, directly reachable address. The data
    path should also avoid the overlay network and kube-proxy. HTTP/3, when
    an operator turns it on (`storage.http3: on`,
    [§35.6](12-api.md#356-storage-node-http-data-plane)), needs UDP on the
    same port: the DaemonSet lists it beside TCP, and a firewall on the
    host lets both in. A node that cannot have the UDP port serves TCP
    alone and says so in its log. The CP reaches the node's control API on
    the same host address ([§35.7](12-api.md#357-storage-node-control-api)).
  - How clients reach the node, by host IP or by a DNS name, is set by the
    address resolver ([§34.10](#3410-node-addresses)). The DaemonSet hands
    the node its host address (the downward API's `status.hostIP`) for the
    data plane and the control API, so the CP dials it there. Behind an
    Ingress the tenant API does not see the caller's address, so use
    `template` or `dns` there, or configure `trusted_proxies` with the
    PROXY protocol.
  - Without an Ingress or a LoadBalancer, a NodePort on the tenant API is
    how the outside reaches it; the sign-in listener is the API port plus
    two, on a NodePort too, and it serves the console
    ([§40.4](17-console.md#404-serving-it)). The cluster API stays a
    ClusterIP Service; only its sign-in listener has a NodePort beside the
    tenant one (30403), for the console's operator half.
  - Sinks are hostPath mounts of the HDD mount points, listed in the node's
    configuration. Kubernetes has no idea of a disk, so a particular disk on
    a particular machine is said in three places that have to agree: the
    **node label** the DaemonSet selects on, the **hostPath** of the disk's
    mount point on that machine, and the **path in the node's configuration**
    where the volume is mounted in the pod. A hostPath is `type: Directory`
    for a real disk — `DirectoryOrCreate` would make an empty directory on
    the OS disk when the mount is missing, and the node would register it as
    a new, empty sink. Two disks are two hostPaths and two sinks, on two
    devices ([§22.2](07-storage-node.md#222-sinks-and-devices)); the
    `two-disks` component of [`deploy/k8s`](../deploy/k8s/README.md#two-disks-on-a-machine)
    is that. One DaemonSet and one ConfigMap describe one layout,
    so machines whose disks are laid out differently get a DaemonSet, a
    ConfigMap and a label of their own. Finding and formatting unused disks
    on labeled nodes is an idea, not a plan
    ([§36.2](13-configuration.md#362-open-decisions)).
  - Changing the disk under a node is
    [§28.4](09-operations.md#284-changing-the-disk-under-a-node): edit the
    ConfigMap and the DaemonSet, `kubectl rollout restart` it, and the
    rolling update takes the nodes one at a time.
  - The pod needs the devices behind its sinks and `CAP_SYS_RAWIO`, for SMART
    and bay LEDs ([§34.8](#348-containers)). A privileged pod also works.
  - Each new machine joins on its first start and appears in
    `shale node pending`; an operator adopts it once. The node's state
    directory is a hostPath, so it keeps its key and identity across pod
    restarts, and its hardware identity across reinstalls
    ([§33.4](10-security.md#334-joining-and-adoption)).
- **Relays** need to be reachable by producers and viewers directly, with
  UDP for ICE: hostNetwork on a labeled node, or a Service of type
  LoadBalancer that carries UDP. Viewers outside the cluster network need
  a public address or a TURN server (`ice`,
  [§36.1](13-configuration.md#361-configuration-reference)). A relay is
  stateless, so replicas are simply more relays for the CP to assign.
- **roster** is a deployment of its own, and Shale runs none
  ([§33.1](10-security.md#331-trust-model)): `auth.roster.addr` is
  roster's data plane in the cluster, with the deployment key roster's
  operator minted for Shale in a Secret mounted as a file. The key serves
  the tenants that nominated it, each set up with `roster app install` at
  roster ([`deploy/k8s`](../deploy/k8s/README.md#roster)).
- **A company's issuer.** A deployment whose people sign in through their
  company's roster and Hydra ([§33.1](10-security.md#331-trust-model)):
  what people may change is what roster grants them, and the cluster's
  operators are the people of one tenant (`auth.operators`); and both HTTP
  listeners are relying parties of the issuer (`auth.oidc`), each behind
  an Ingress under a name of its own -- the tenant listener (7402, the
  console) and the cluster listener (7403, the console's operator half) --
  with `cluster.http.origins` naming the console's origin.
  People's keys for Shale, for their scripts, are made on the console's
  *Tokens* page through roster's account app, the front door: roster's
  operator turns the terminal's sign-in on there (`account.terminal`, off
  unless said), and `auth.roster.account` is the account app's address as
  the control plane reaches it, at a name roster serves the tenant at --
  the account app tells whose front door a request is by that name -- and
  the person is sent to the address the account app answers to say yes.
  Listing and ending them is Shale's own at roster, through the
  `app-administrator` `app install --serves` binds it, and needs neither
  ([§33.1](10-security.md#331-trust-model)).
  For the wed cluster:

  ```yaml
  auth:
    roster:
      addr: roster-data.app-roster.svc.cluster.local:8080
      insecure: true                 # in-cluster; TLS ends at the ingress
      # An rk_ on roster's control plane, minted with
      #   roster --as <operator> control key add --allow /roster.NominationService/List shale
      # and answered in each tenant that nominated it (roster app install, §33.1).
      key: file:/run/shale/roster/key
      # roster's account app, where a person's key for Shale is made from
      # the console's Tokens page: a terminal's sign-in for one key, which
      # roster's operator turns on there (account.terminal: true), at a name
      # roster serves the tenant at. Without it the page says to make one on
      # the account page; listing and ending need none (§33.1).
      # account: https://<the account app's name>
    operators:
      tenant: acme                   # whose people operate the cluster
    oidc:
      issuer: https://sso.example.com
      client_id: shale
      client_secret: file:/run/shale/oidc/client-secret
      tenant_origin: https://shale.example.com
      cluster_origin: https://ops.shale.example.com
    terminal:                        # shale auth login
      client_id: shale-cli
      audience: urn:example:api:shale   # Shale's API at the issuer
      scopes: [openid, offline_access]
    sso_only: true
  server:
    http: { addr: ":7402", allow_web: true }
  cluster:
    http:
      addr: ":7403"
      allow_web: true
      origins: [https://shale.example.com]
  ```

  and for an operator's CLI, `client.addr: cp.shale.example.com:443`,
  `client.web: https://shale.example.com`, `client.cluster_web:
  https://ops.shale.example.com`, then `shale auth login` (`--device` over
  SSH). The issuer's two clients: the console's, confidential
  (`client_secret_basic`, the authorization code grant), with
  `https://shale.example.com/oidc/callback` and
  `https://ops.shale.example.com/oidc/callback` as redirects and both origins'
  `/` as where a sign-out comes back to; and the command line's, public, as
  `deploy/k8s/issuer-cli.json` registers it at Ory Hydra: the authorization
  code grant on `http://127.0.0.1/callback` and `http://[::1]/callback`
  (any port), the device grant and refresh, the scopes `openid` and
  `offline_access`, and `urn:example:api:shale` among its audiences, its access
  tokens JWTs.
- **Upgrades** roll one Storage Node at a time. While a node is down, its
  laminae are UNAVAILABLE and placement skips it through missed heartbeats.
  No data moves, so no disruption budget beyond "one at a time" is needed.
  "At a time" is the readiness probe's to say, and it asks `/readyz`
  ([§35.6](12-api.md#356-storage-node-http-data-plane)), whether the CP has
  answered the node since it started: the port is open before that, and an
  update that went by it could stop the next node while the CP still gives
  no URL for this one's laminae. A node told to stop answers no new
  request, gives those in hand 5 s with its devices still there for them,
  then cuts them off and puts what a cut upload holds on the device; the
  producer goes on from that offset. The sinks come back by their labels,
  attached as they were. `deploy/k8s/test/two-disks.sh` proves it on kind,
  two nodes of two disks, in the `k8s` workflow.
  A relay restart drops its sessions for a few seconds and nothing else.
  The Control Plane and the relays go before the hosts: a host pings its
  connections every 10 s ([§38.6](15-producer.md#386-health-and-heartbeats)),
  and a server from before the keepalive answers that with `GOAWAY
  ENHANCE_YOUR_CALM` and a reconnect every half minute, harmless for
  recording and a hiccup for a live stream. A person's session is read
  under the cookie's name, and the name is the surface's since the console
  ([§40.1](17-console.md#401-two-surfaces-two-sign-ins)): a session minted
  before that is not read after the upgrade, so people — the CLI included —
  sign in again once. Recovering a camera's credential is an operator's
  act now ([§33.1](10-security.md#331-trust-model)). Without
  `auth.operators`, nobody may recover a credential after the upgrade, so a
  deployment that used recovery names operators first and grants
  `/shale.CameraCredentialService/Resolve` at roster. Camera workers and
  producers are not affected.

### 34.6 Ubuntu with systemd

- A Debian package per architecture is on each
  [release](https://github.com/lesomnus/shale/releases) (`shale_X.Y.Z_arm64.deb`).
- Packages install `/usr/bin/shale` and one template unit, `shale@.service`,
  whose instance is the role: `shale@control`, `shale@cluster`,
  `shale@storage`, `shale@producer`, `shale@reader`, `shale@relay`,
  `shale@satellite`, `shale@edge`, `shale@camera-worker`, or `shale@all`
  ([§34.1](#341-one-binary-one-command-per-role)). Enable the ones a machine
  plays: `systemctl enable --now shale@storage`.
- Configuration lives in `/etc/shale/shale.yaml` and state in `/var/lib/shale`.
- Bind the cluster API to an internal interface only.
- Services run as a dedicated `shale` user that owns the sink directories.
  What is run by hand and writes the state directory runs as that user too,
  `shale init` above all: `sudo -u shale shale --config
  /etc/shale/shale.yaml init`. As root it leaves keys and a database the
  service cannot open.
- The unit's first step runs as root: it copies the machine's DMI UUID, which
  only root reads, to `/run/shale-host/product_uuid`, readable by `shale`,
  for the hardware identity ([§33.4](10-security.md#334-joining-and-adoption)).
  A board without DMI has none to copy. A host logs which it fell back to
  when it could read none.
- Host settings: swap off ([§22.4](07-storage-node.md#224-bypass-the-page-cache)),
  NTP on, and a raised `LimitNOFILE` for many concurrent uploads.
- A stop is sent to shale alone (`KillMode=mixed`, 30 s before the rest is
  killed). shale ends on SIGTERM as on Ctrl-C, and a producer interrupts its
  capture processes itself ([§38.3](15-producer.md#383-managed-capture)),
  since a GStreamer pipeline killed with the group can wedge a Raspberry
  Pi's codec.

### 34.7 Single machine

`shale serve all` runs the tenant API, the cluster API, one Storage Node, one
Relay, and one Satellite in one process, with SQLite and an in-memory watch
broker.

- A single organization is one tenant at roster and never has to think
  about tenants: slugs omit them, and every producer, reader, and person
  belongs to that one tenant.
- Sinks can be whole HDDs or directories
  ([§22.2](07-storage-node.md#222-sinks-and-devices)).
- The node, the relay and the satellite of the process join its cluster
  listener over loopback, each with its state beside the others', and are
  adopted at once under `control.auto_adopt`, which `--dev` turns on;
  otherwise each waits for its `adopt`, as any host. Producers and readers
  still join and are adopted, and still use CP-signed tokens, so moving to a
  multi-node cluster later changes no client.
- The satellite serves only the producers that ask for one
  (`producer.upload_via`); `satellite.in_process: false` leaves it out
  ([§41.10](18-satellite.md#4110-in-serve-all)).
- With one node, set spread falls back to spreading across devices
  ([§11](03-placement.md#11-placement)).
- roster, where people and tenants are ([§33.1](10-security.md#331-trust-model)),
  is a deployment of its own even here: the process reaches it at
  `auth.roster.addr` with the key its operator minted for Shale, and runs
  none. People are made at roster, and given their passwords there; `shale
  holder add` makes one through Shale where roster allows Shale
  `/roster.HolderService/Add`.
- `shale serve all --dev <dir>` is development mode: one directory sink,
  plaintext allowed, the multi-sink warning suppressed, the console's
  origins written down for it ([§40.4](17-console.md#404-serving-it)), and
  the satellite on a port of loopback the system picks. It reaches a
  roster as any deployment does.

### 34.8 Containers

The image contains the static binary only (distroless), for amd64 and arm64.
`ghcr.io/lesomnus/shale:X.Y.Z` is a release and does not move; `:latest` is
the highest one that is not a pre-release. `:edge` is the tip of `main` and
`:<commit>` one commit of it. A deployment names a version or a commit, or
better the digest; a version's is in its release notes. Requirements:

- **Sinks must be bind mounts or hostPath volumes**, never the container's own
  overlay filesystem. Overlay filesystems do not provide `O_DIRECT` or
  `fallocate` reliably ([§22.2](07-storage-node.md#222-sinks-and-devices)).
- `--network host` (or hostNetwork), for the reasons in
  [§34.5](#345-kubernetes). A data port published instead is published for
  UDP as well, on the same number (`-p 7410:7410 -p 7410:7410/udp`), where
  `storage.http3` is on ([§35.6](12-api.md#356-storage-node-http-data-plane)).
- **Device access.** Device identity comes from `st_dev` →
  `/sys/dev/block/MAJ:MIN` → WWN/serial, which the default read-only `/sys`
  provides. SMART ([§27](09-operations.md#27-node--device--sink-health-and-quarantine))
  and bay LEDs (`shale device locate`) need more: the block devices behind the
  sinks and the enclosure's `/dev/sg*` devices, plus **`CAP_SYS_RAWIO`**. Grant
  exactly that (`--device … --cap-add SYS_RAWIO`, or the Kubernetes
  equivalent), or run the container privileged. Without it, the node still
  stores and serves data, but health scoring loses SMART and `locate` does
  not work.
- **Hardware identity** comes from `/sys/class/dmi/id/product_uuid` or
  `/sys/firmware/devicetree/base/serial-number`, which the default `/sys`
  provides. A container that is not root reads no UUID, which is root's: run
  it as root, or mount a copy it can read at `/run/shale-host/product_uuid`.
- The state directory is a volume, so the node keeps its key when the
  container is replaced.

### 34.9 Events and directives

Nothing between the CP and a node needs an external queue. Both directions
are direct, idempotent, and repeat until acknowledged.

**Events: node → CP.** Nodes push what happened on their sinks:

| Event | When | Deduplicated by |
|---|---|---|
| `LaminaStored` | an upload committed, or was finalized incomplete ([§12.4](04-write-path.md#124-commit-semantics)) | `attempt_id` |
| `LaminaDeleted` | a file the CP approved or ordered deleted is gone ([§21.2](06-retention-gc.md#212-protocol)) | `(sink_id, lamina_key)` |
| `LaminaMissing` | a valid token named a key the node does not have, or the node removed a damaged or abandoned file itself ([§14](04-write-path.md#14-duplicates-and-orphans)) | `(sink_id, lamina_key, reason)` |

- Each node keeps an outbox of unsent events in RAM and sends them in batches
  with `NodeService.PushEvents`.
- On failure it retries with backoff. The outbox holds hours of events at
  ~200 B each ([§12.1](04-write-path.md#121-flow)).
- The CP applies events idempotently, so redelivery is harmless and the result
  is at-least-once. An event about a sink that is no longer attached to the
  sending node is still applied when the attempt it names was allocated to
  that sink on that node ([§28.3](09-operations.md#283-node-failure-and-device-re-homing)).
- An event refused for what it says (another node's sink, a lamina it
  cannot be applied to) is logged and left out of `applied`, and the rest of
  the batch is applied. An event the store could not apply just then (a
  deadlock or serialization abort, a connection lost, a database busy, its
  disk full, read-only or failing) is tried again in the CP, three times in
  all; if it still does not go through, `PushEvents` fails with `Unavailable`
  and the node sends the batch again, the events already applied included. A
  control plane whose own disk is full therefore loses no event as long as
  the nodes' outboxes hold them, and reconciliation has the rest.
- Events lost in a node crash are covered by reconciliation below.

**Directives: CP → node.** The CP calls the node's control API
([§35.7](12-api.md#357-storage-node-control-api)). A directive is never a
message that can be lost, because each one is **derived from state the CP
holds**:

| State on the CP | Directive it implies | Cleared by |
|---|---|---|
| lamina `DELETING` on sink S | `Delete` | `LaminaDeleted`, or `Delete` answering `absent` |
| lamina with `dates_synced = false` | `SetDates` | the node's acknowledgement |
| device `QUARANTINED` or retired; sink retired | `SetSinkState(accept_writes: false)` | acknowledgement |
| device released | `SetSinkState(accept_writes: true)` | acknowledgement |
| node certificate without a name the active `AddressPolicy` hands out ([§34.10](#3410-node-addresses)) | none: the heartbeat answer asks for a renewal | the renewal |
| operator asked for `locate` or `gc run` | `Locate`, `Gc` | acknowledgement (not retried) |

The CP sends a directive when the state changes, retries with backoff while
the node is unreachable, and re-sends everything still implied for a node when
its heartbeats resume. A node that was down therefore catches up within
seconds of coming back, and nothing the CP decided while it was down is lost.
The leader compares the state with what every live node was told every
`directives_every` (5 s); it dials a node's control API on the address the
node's heartbeats come from, with the port the node reports, and checks the
node's certificate by the ID it names rather than by that address.

Each node is told by a worker of its own, one at a time to a node and up to
32 nodes at once, and the comparison goes on beside them: a `Gc` or a
`Reconcile` that takes long holds up the directives of its own node and of no
other. A worker is ended when its node stops heartbeating or the process stops
leading, and the node is told everything again on the next success. `Delete`
goes out in pages of 500 laminae and 500 duplicates per sink, each pass from
where the last one stopped, so files a node fails to delete do not keep the
rest from being asked for.

**Not yet.** A node answers `UNAVAILABLE` to a `Reconcile` before its startup
scan has seen the whole sink, to a `SetDates` naming a file that has had a
writer for more than 5 s, and to either or a `Gc` for a sink whose disk is not
there. That is no failure of the node: the directive is still owed, and is sent
for that sink again after a pause (2 s, doubling up to 64 s), and the node's
other directives go on meanwhile. `SetDates` answered so leaves
`dates_synced = false`. Any other error ends the pass, and the node is told
everything again.

**Reconciliation.** `NodeControl.Reconcile {sink, date_since, deleting}` makes the
node stream the records of every complete file on the sink newer than
`date_since`, and say which of the `deleting` keys are already absent. The CP runs
it, with `date_since` = the start of the sink's last reconciliation
(`date_reconciled`) minus a margin of an hour, and with none, which is
everything, for a sink that has not been reconciled on the node it is on:

- when a node is adopted or re-joins, for each of its sinks,
- when a sink is adopted by another node ([§28.3](09-operations.md#283-node-failure-and-device-re-homing)),
- when a node's heartbeats resume after it was down,
- every `reconcile_interval` (default 24 hours), for every sink,
- when an operator asks (`shale sink reconcile`), and from the beginning, for
  a full index rebuild, with `full` ([§29](09-operations.md#29-metadata-index)).

It begins at the last reconciliation and not at the newest commit the CP knows,
because a commit after a lost one says nothing of it. Only a reconciliation that
was done whole moves `date_reconciled`: not one a node answered `UNAVAILABLE`,
one that broke off, or one with a record the CP's store could not take. It is
owed until it is done.

Commits whose events were lost become known this way instead of staying
orphans, and laminae stuck in `DELETING` because a node died between the
unlink and its event are confirmed gone.

**One leader.** Rotation waits, the steps of a CA rollover
([§33.5](10-security.md#335-tls)), policy activation, directive delivery,
reconciliation, DNS maintenance, the row-retention sweeps, and the trail's
retention ([§26.5](08-sizing.md#265-the-control-planes-database)) are
multi-step jobs. Exactly one CP replica runs them, elected by a PostgreSQL advisory
lock, so two replicas never race on the same job.

### 34.10 Node addresses

Producers and Readers connect directly to the node that placement chose.
**How that node is named to a client is a replaceable policy**, kept apart
from the node itself. What a node or a relay reports about where it
listens is checked for shape when it arrives, an address being a host and
a port and a host an IP or a name, and the URLs clients are handed are
assembled by the URL package, never by pasting strings
([§33.7](10-security.md#337-what-a-compromise-costs)).

```text
Node       reports facts:     node_id, alias, interfaces and IPs it listens on
Resolver   decides policy:    (node, caller, protocol) → endpoint(s)
Token      stays address-free: aud = node_id, never a host name (§33.2)
```

The CP runs the active resolver whenever it hands out an endpoint: in
allocations, reallocations, read tokens, and the relay endpoints of
`Live` and of a producer's assignment ([§39](16-relay.md#39-relay)).
Nothing else in the system depends on how hosts are addressed. Placement,
tokens, and the index all speak host IDs. The CP itself dials a node's
control API on the cluster-facing IP the node reported, and never through
the resolver.

**Resolvers.** The resolver and its parameters form an `AddressPolicy`, a
global, versioned entity that operators activate through the cluster API
([§35.5](12-api.md#355-cluster-api-custom-rpcs)).

| Resolver | Endpoint handed out | Use |
|---|---|---|
| `advertised` (default) | one of the IPs the node reports, chosen by rules on the caller's network (e.g. internal CIDRs get the internal interface, others the external one; IPv4 or IPv6) | no DNS at all |
| `template` | a name built from the node, e.g. `{alias}.nodes.example.com` | DNS records managed outside Shale |
| `dns` | the same template names, and the CP **maintains the records itself** in a DNS server it is given (RFC 2136 dynamic updates, signed with TSIG) | DNS that follows the cluster: records appear when a node is adopted, change when its IPs change, and disappear when it is removed |

**A name the host reports is handed out as it is.** A node whose data
address is a name and a port (`storage.advertise:
storage.example.com:7410`), like a relay's WHEP address
([§39.4](16-relay.md#394-viewers)), is given to every caller by that
name, ahead of the active resolver, template included: only an operator
writes one, for a certificate that names it and no IP, the one a browser
trusts for Playback ([§40.5](17-console.md#405-playback),
[§33.5](10-security.md#335-tls)). Producers, readers and `Timeline` alike
get it, so it must resolve for all of them, split-horizon where they sit
on different networks; the caller's network rules no longer choose an
interface for that node. An IP, or an address with no host (`:7410`),
goes through the resolver as before. The node's host certificate carries
the name as well, so a client that trusts only the shale CA still
verifies it.

**The `dns` resolver's records.** The leader
([§34.9](#349-events-and-directives)) keeps them in the zone `dns_zone`
on `dns_server`, through RFC 2136 updates over TCP, each signed with the
policy's TSIG key. Setting it up is in
[§36.1](13-configuration.md#361-configuration-reference).

- **Which names.** One per adopted node and relay: the template's name for
  it, as the resolver hands out. A host waiting for adoption has none yet;
  an erased host's name goes. Hosts the template gives one name (a node and
  a relay on one machine, under `{alias}`) share it, with both's
  addresses.
- **Which addresses**, as A and AAAA records with `dns_ttl` (60 s): the IP
  the host's data plane listens on (a relay's ingest) when it reports one;
  otherwise the addresses it reports inside `dns_networks`; with none
  listed, its first IPv4 and first IPv6 address that are neither loopback
  nor link-local, the one `advertised` hands a caller no rule matches. A
  machine's other interfaces (a container bridge, a VPN) are left out
  unless `dns_networks` names them. The CP sends one set of records; what
  internal and external clients are answered differently is the server's
  doing (views), as for `template`.
- **Which names are Shale's.** Every name Shale writes carries a TXT record,
  `heritage=shale,shale/owner=<the cluster tenant's ID>`, the marker. Shale
  creates a name only where nothing is (the update's prerequisite: the name
  is not in use); it replaces or removes a name only while it carries the
  marker, on the condition that its TXT records are still the ones read; and
  within a name it touches A, AAAA and its marker alone. The server checks
  each condition in the same transaction as the update, so a record
  somebody writes in the meantime is not overwritten. A name the template
  gives a host but somebody else holds is left alone and listed in the
  policy's `dns_sync.conflicts`; a name whose marker an operator deletes is
  theirs from then on. Two clusters sharing a zone tell their names apart
  by the owner.
- **When.** Every `directives_every` (5 s) the leader compares the hosts
  with what it last wrote, asks the server about each name whose host
  changed, and updates it: a node adopted, re-addressed, renamed or erased
  is in the zone within seconds, whichever CP replica heard of it. Every
  `control.dns_sync_every` (10 min), on becoming the leader, and when the
  policy changes, it reads the whole zone (AXFR, signed) and repairs every
  name it owns that differs, a record deleted behind its back among them,
  and removes the names no host wants any more. A server that refuses the
  transfer leaves that last part undone; the names hosts want are still
  kept, and the refusal shows.
- **What it did** shows in three places: the log (`dns: name created`,
  `... update failed`), `shale.cp.dns_updates{op,result}` and
  `shale.cp.dns_sync_lag_s` ([§31](09-operations.md#31-observability)),
  and the policy's `dns_sync`: when the zone was last read whole, the
  names Shale holds, the conflicts, and the last error and when, which
  stays until a whole read goes through without one. A failure is retried
  with backoff, up to five minutes apart.
- **Activation checks the policy**: the template carries `{alias}` (or
  `{id}`) and its names end in `dns_zone`, the server address parses, the
  key has a name, a known algorithm and a secret; then the CP asks the
  server for the zone's SOA with the key, and a server that does not answer
  it, or refuses the key, refuses the activation. An active policy patched
  is held to the same, bar the question.
- **The TSIG secret** is `dns_tsig_secret` on the policy, not in its
  parameters. It is sealed with a key derived from the KEK
  ([§33.3](10-security.md#333-signing-keys-and-rotation)) when written, and
  never answered with: no `Get`, `List`, `Add`, `Patch` or `Activate`
  carries it, the trail keeps no value of it
  ([§26.5](08-sizing.md#265-the-control-planes-database)), and no log
  line names it. The entity has no `Apply`, since a patch document
  would store it unsealed, and `params.dns_tsig_secret`, where it was
  declared before, is refused. Rotating it is writing it again.
- A policy that stops being `dns` removes nothing: its records stay until
  an operator deletes them, by their marker.

Further resolvers (per-site or per-region names, a load-aware name, a
service-mesh address) implement the same interface: given a node, the caller
(its network, tenant, and site), and the protocol (HTTP/1.1, HTTP/2, or HTTP/3),
return one or more endpoints with scheme, host, and port.

**The protocol.** A node serves every protocol on one host and port, HTTP/3
on the UDP port of the TCP one ([§35.6](12-api.md#356-storage-node-http-data-plane)),
so the resolvers above name it alike for each, and nothing hands out an
endpoint for HTTP/3 apart: a client learns of it from the node's
`Alt-Svc`, and whether UDP gets through from where the client sits is the
client's to find out, not the CP's. An endpoint's `protocol` says `h2`
with `https`, `h1` with development mode's `http`; `NodeService.Resolve`
answers the protocol a caller asks for (`h1`, `h2`, `h3`) on the same
endpoints. A resolver that names a node differently by protocol, a load
balancer in front of the nodes that carries no UDP for one, is where the
protocol would first decide something.

**The caller's network** is the source address of the call, unless the
`AddressPolicy` lists `trusted_proxies`: calls from those addresses carry the
real client address in the PROXY protocol header, and the resolver uses that.
A connection from a trusted address without a header is closed: a proxy's
host sends nothing else, and its probes and scans end at the listener.
Behind an Ingress or LoadBalancer without it, every caller looks internal, so
`advertised` would hand remote producers unreachable addresses. Such
deployments use `template` or `dns`, where the IP is chosen by DNS on the
client's side (split-horizon DNS gives internal and external clients
different answers), and the CP never needs the caller's network at all.

On Kubernetes the proxy is an ingress controller passing the API's TCP
port through with the PROXY protocol (ingress-nginx: a `tcp-services`
entry `7400: shale/shale-control:7400::PROXY`). Run it on the host network
of nodes set aside for it and trust those hosts' addresses, never the pod
CIDR: as a pod it reaches the CP from a pod address, and a pod CIDR that is
trusted makes the CP expect a header from every pod and every kubelet
probe. Verified on the lab cluster (#70): the tenant API logs a producer's
calls from its own address through the ingress, and `advertised` hands it
node endpoints it can reach.

**TLS follows the resolver.** A client verifies the node certificate against
whatever host it was given, so the node certificate must cover every name and
IP the active resolver can hand out:

- The CP computes the SANs from the resolver: the IPs for `advertised`, the
  generated names for `template` and `dns`.
- When the `AddressPolicy` changes, a node or relay whose certificate lacks
  a name the active policy hands out for it (the template's, `extra_names`)
  is asked to renew in its next heartbeat answer, and the renewal carries
  them ([§33.5](10-security.md#335-tls)). Activation does not wait for it
  yet: until a host has renewed, a heartbeat or two, a client handed its
  new name fails the handshake and moves to the next candidate. Issuing the
  certificates for the hosts' existing keys, installing them through the
  control API, and activating only once every live node has one, as
  signing keys rotate ([§33.3](10-security.md#333-signing-keys-and-rotation)),
  is the design that would close that window.
- With external certificates, a wildcard such as `*.nodes.example.com` covers
  a template in one certificate.

**Stale endpoints.** An allocation can be up to one `allocation_horizon` old.
If a node's address changed in the meantime:

- Names from `template` or `dns` keep working, because DNS carries the change
  and its TTL bounds the staleness.
- An IP from `advertised` may no longer answer. The upload then fails like any
  unreachable target, and the producer moves to the next candidate
  ([§13](04-write-path.md#13-retry-and-reallocation)).

Changing a node's addresses never touches laminae. Their location is
`(sink_id, lamina_key)` ([§23.3](07-storage-node.md#233-index-metadata-control-plane)).

**Where to reach a host.** An operator who has to get to a machine, a
Raspberry Pi beside its cameras say, reads its address off its row: every
kind of host reports its interfaces, and the CP notes beside them where the
host's calls come from. None of it but the interfaces of a node, a relay and
a satellite is what endpoints are chosen from.

- **What a host reports** (`interfaces`): each interface that is up with an
  address that is not link-local (169.254/16, fe80::/10), with its name, its
  hardware address, its addresses and their prefix lengths, whether it has
  the machine's default route, and its **kind**:

  | kind | what it is |
  |---|---|
  | `LAN` | a port of the machine, or a bond, a VLAN or a bridge that stands on one; and whatever carries the default route, a container's own `eth0` among it |
  | `VPN` | a tunnel: WireGuard, Tailscale, OpenVPN, PPP, GRE |
  | `CONTAINER` | the plumbing of the machine's containers and virtual machines: `docker0`, `br-…`, `veth…`, `cni0`, `flannel.1`, `cali…`, `virbr0`, `podman0`, `kube-ipvs0`, a virtual machine's tap |
  | `LOOPBACK` | loopback |

  The kind is what the kernel says of the interface under `/sys/class/net`,
  not its name: a bridge the machine's port is in is a LAN whatever it is
  called, and one over nothing but containers' veths is plumbing. A name
  decides only where there is no `/sys` (macOS), and between tunnels, where
  Calico's and Cilium's own are plumbing.

  A producer, a reader and a camera worker report the kinds `LAN` and `VPN`
  alone. A node, a relay and a satellite report every kind, since the
  resolver chooses from their list and an `AddressPolicy` may name any
  network in it: what the resolver sees is what it saw before there were
  kinds, and it does not read them.
- **When.** A waiting host says it with every `Join`, so that whoever is to
  adopt it can go and look. An adopted node, relay and satellite say it with
  every heartbeat; the others with the first after they started or joined,
  with the next after it changed, and every ten minutes in any case, for a
  CP that was upgraded meanwhile.
- **What the CP makes of it** (`network`): `address`, the one to try first
  -- of the interface with the default route, else of another LAN, else of a
  VPN, and IPv4 before IPv6 -- and `addresses`, all of them as
  `interface=address` in that order, with no container's and no loopback
  among them.
- **What the CP saw** (`network.observed_address`, and `date_observed`, since
  when it has been that one): the address the host's last heartbeat came
  from, which is the connection's, or the one a proxy in `trusted_proxies`
  names, exactly as a join's is
  ([§33.4](10-security.md#334-joining-and-adoption)). Behind a NAT it is the
  NAT's, and behind a proxy that names nobody the proxy's: it says which
  site a host is at when the reported address, `192.168.0.20`, is one every
  site has. The reported address is the one to use on the host's own
  network or VPN. Loopback is a host in the CP's own machine. A `Join` is
  not counted, since anybody can make one; its address is in the request
  (`join.source_address`).

Both are written with the heartbeat that finds them changed, and not again.
Neither is a line on the trail, which keeps what people decide
([§26.5](08-sizing.md#265-the-control-planes-database)). `shale producer ls
-o table`, and every other kind's, shows `ADDRESS`, `-o wide` every address
and the observed one, `get` the interfaces, and the console's *Hosts* page
the same. A host built before
this reports nothing (a node, a relay and a satellite, no kinds): its
address is `-`, *address not reported* in the console, and the observed one
is there all the same. A newer host's report is ignored by an older CP.

### 34.11 Running a satellite

A satellite ([§41](18-satellite.md#41-satellite)) stands where producers can
reach it and it can reach the nodes: on the site's LAN, or at the edge of
the network the nodes are on. `shale serve all` runs one of its own
([§41.10](18-satellite.md#4110-in-serve-all)); one on another machine
joins the cluster API like a relay:

```yaml
# /etc/shale/shale.yaml, shale@satellite
state: /var/lib/shale
cp: https://cp.example.com:7401          # the cluster API
ca_hash: sha256:...                      # printed by `shale init`
satellite:
  addr: ":7460"                          # producers dial this
  # advertise: 192.0.2.10                # the address producers are handed
  # memory_budget: 256MiB                # what passes through, at most (§41.4)
```

```sh
systemctl enable --now shale@satellite
shale satellite pending                  # waiting for adoption
shale satellite adopt @<alias>
shale satellite patch @<alias> '{"labels":{"site":"lobby"},"date_updated":"..."}'
shale site patch @acme/lobby '{"satellite_selector":{"site":"lobby"},"date_updated":"..."}'
```

Then the producers that are to go through it say so, and restart:

```yaml
producer:
  upload_via: auto      # or satellite; direct, the default, as before (§41.5)
```

A producer of an earlier release, or one that says nothing, uploads as it
always has, and the satellite refuses it. Nothing needs to change on a node:
it sees each producer's token as it always did. Producers dial the
satellite's upload listener on TCP; the satellite dials the nodes' data
planes, so a site whose producers could not reach the nodes needs only the
satellite to. `shale satellite ls` shows each one's last heartbeat: its
in-flight pool, the requests passing through, and the producers it serves.

**Several relays, not all of which the satellite reaches.** The satellite
feeds each producer's live to the producer's relay, so tell the CP which
relays it can reach: label the relays, and name the labels on the satellite
([§41.2](18-satellite.md#412-assignment)). Without a `relay_selector` the CP
takes every relay to be reachable.

```sh
shale relay patch @<relay> '{"labels":{"net":"lobby"},"date_updated":"..."}'
shale satellite patch @<alias> '{"relay_selector":{"net":"lobby"},"date_updated":"..."}'
shale satellite get -o json @<alias> | jq .status.unfed          # producers it does not feed, and why
shale producer get -o json @acme/<producer> | jq '{satellite, relay, unfed}'
```

A satellite that does not feed a producer's relay costs that producer's
uplink its live a second time and nothing else, so look for it after a
change: `unfed`, on both rows, says whether no relay matches or the stream
does not connect ([§41.8](18-satellite.md#418-live-fan-out)).
