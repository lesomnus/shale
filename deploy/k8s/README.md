# Shale on Kubernetes

The deployment of [§34.5](../../docs/11-deployment.md#345-kubernetes):
PostgreSQL, the tenant API and the cluster API as Deployments, and the
Storage Nodes as a DaemonSet on the host network of the nodes labeled for
storage. Applied with kustomize:

```sh
kubectl apply -k deploy/k8s
```

This file is the reference for these manifests. For a walk-through —
storage borrowed from a file server, cameras recording into it, and the
disk changed under the node when the real one arrives — see [the
tutorial](../../docs/tutorial-k8s.md).

## Before applying

1. **The image.** `deploy/k8s/kustomization.yaml` names
   `ghcr.io/lesomnus/shale:dev`. Every push to `main` publishes
   `ghcr.io/lesomnus/shale:edge` and `:<commit>` for amd64 and arm64; point
   the kustomization at one of those (a digest, preferably), or build it
   from the repository root and load it into each node's containerd:

   ```sh
   docker buildx bake build                         # ./output/{amd64,arm64}
   TAG=dev docker buildx bake package --load --set package.platform=linux/amd64
   docker save ghcr.io/lesomnus/shale:dev | ssh node 'sudo k3s ctr -n k8s.io images import -'
   ```

2. **Names.** `control-config.yaml` lists every name the APIs are dialed
   by: the CP certificate names them, and a producer outside the cluster
   verifies the one it dials. With no Ingress or LoadBalancer, the tenant
   API is a NodePort (30400, sign-in HTTP and the console on 30402, the
   operator's sign-in on 30403), so list the node IPs — and, under
   `cluster.http.origins`, every `https://<node IP>:30402` the console is
   opened by (§40.4).

3. **Sinks.** `storage-config.yaml` and `storage.yaml` describe one sink
   per node at `/srv/shale/k8s/sinks/0`, a directory on the OS disk with a
   declared capacity, which is a lab. A real node mounts each HDD at a path
   and lists it with no capacity; the device is detected (§22.2). See
   [Which disk, on which machine](#which-disk-on-which-machine) below.

4. **The database password** in `postgres.yaml`, twice.

5. **Label the storage nodes:**

   ```sh
   kubectl label node <node> shale.io/storage=true
   ```

## What happens

- The `shale-init` Job runs `shale init` against PostgreSQL once it
  answers, and puts the KEK, the CA, and the CP certificate into the
  `shale-control` Secret through its service account. The passwords of the
  first cluster operator and the first tenant admin are not in its log:
  a log collector would keep them for as long as it keeps logs, and a job
  that is recreated takes its log with it. They are in a Secret of their
  own, `shale-control-passwords`, one key per person (`<tenant>.<alias>`;
  the annotation `shale.io/holders` says who each is), made once and never
  overwritten. The log says where they are:

  ```sh
  kubectl -n shale get secret shale-control-passwords -o jsonpath='{.data.cluster\.ops}' | base64 -d
  kubectl -n shale get secret shale-control-passwords -o jsonpath='{.data.acme\.admin}' | base64 -d
  kubectl -n shale delete secret shale-control-passwords   # once they are kept
  kubectl -n shale delete job shale-init                   # afterwards
  ```

  Nothing reads that Secret; `shale holder issue-password` gives somebody
  a new password and leaves it as it is. Should the init job fail to make
  it after the people were made, it prints the passwords in its log after
  all, under a `WARNING`, since a rerun cannot make them again: read them
  there, then give both people new ones. A `shale-control-passwords` left
  from an earlier deployment stops the job before it makes anything; keep
  what is in it and delete it.

- roster, where people and tenants are (§33.1), runs inside the init job
  and every API pod, on the `roster` database the PostgreSQL manifest makes
  beside `shale`; nothing else reaches it. New people come from `shale
  holder add` and get a password from `shale holder issue-password`. A
  deployment that runs roster of its own sets `auth.roster.addr` and the
  key roster's operator minted for Shale in `control-config.yaml` instead.

- Both API Deployments mount that Secret as their state directory and
  come up once it exists. Several CP processes share the database: one of
  them, elected through an advisory lock, runs the jobs and the directives
  (§34.9); the LISTEN/NOTIFY broker carries watch events between them.

- Each Storage Node joins through the cluster API's Service, is adopted at
  once (`auto_adopt: true` in `control-config.yaml`; set it to `false` and
  `shale node adopt` each one to keep the operator in the loop), and
  reports its sinks. Its state lives in `/var/lib/shale-k8s` on the host.

## Which disk, on which machine

Kubernetes has no idea of a disk, so "this disk on that machine" is said in
three places that have to agree:

| | where | what it says |
|---|---|---|
| 1 | `kubectl label node <node> shale.io/storage=true` | which machines run a Storage Node — the DaemonSet's `nodeSelector` |
| 2 | `storage.yaml`, the `hostPath` volume | where the disk is mounted **on that machine** |
| 3 | `storage-config.yaml`, `storage.sinks[].path` | where that volume is mounted **in the pod**, which is what Shale calls the sink |

Mount the disk on the machine first, in `/etc/fstab` or as the ZFS dataset's
`mountpoint`; Shale never mounts anything. Then:

```yaml
# storage.yaml
volumeMounts:
  - { name: sink-0, mountPath: /srv/shale/sinks/0 }
volumes:
  - name: sink-0
    hostPath:
      path: /mnt/hdd01      # the mount point on the machine
      type: Directory       # not DirectoryOrCreate: see below
```

```yaml
# storage-config.yaml
storage:
  sinks:
    - path: /srv/shale/sinks/0     # a whole disk: capacity and device detected
```

Three things are worth knowing before the first apply:

- **`type: Directory`, not `DirectoryOrCreate`, for a real disk.** With
  `DirectoryOrCreate` a missing mount is created as an empty directory on the
  OS disk, and the node registers it as a new, empty sink and starts filling
  the system's own filesystem. With `Directory` the pod refuses to start,
  which is the answer you want. The manifests here ship
  `DirectoryOrCreate` because their sink is a lab directory.
- **One DaemonSet describes one layout.** The DaemonSet and the ConfigMap are
  shared by every node that matches the label, so every one of them must have
  the disk at the same path. Machines whose disks differ get their own label,
  DaemonSet and ConfigMap (`shale.io/storage: ssd-box`, and so on).
- **A shared filesystem needs `capacity`** — a directory on a volume Shale
  does not own, an NFS or iSCSI mount, a ZFS dataset without a quota
  ([§22.2](../../docs/07-storage-node.md#222-sinks-and-devices)). Whatever the
  filesystem, it must support **user xattrs**: the node refuses a sink
  without them, because a lamina's record lives there. `setfattr -n user.x -v
  1 <dir>` on the machine answers that in one line. NFS carries them only
  from NFSv4.2, and an export that does not is a sink that never registers;
  a zvol over iSCSI formatted ext4 or XFS behaves like a local disk.

### A disk that is not on a Kubernetes node

Storage that lives on a machine of its own — a NAS, a file server with a ZFS
pool — has three shapes, in the order they are worth trying:

1. **Make that machine a node of the cluster** and label it: the disk is then
   a hostPath like any other, the filesystem is local, and the device is the
   pool or the disk itself.
2. **Run `shale serve storage` on it outside Kubernetes**, from the deb
   package (§34.6), with the control plane in the cluster. A Storage Node
   speaks to the cluster API and the cluster API's gRPC port is a ClusterIP
   here, so it needs a NodePort or an internal LoadBalancer of its own, and
   the address the node dials has to be a name the CP certificate carries
   (`control-config.yaml`). The CP dials back to the node's control API
   (7421), so that has to be reachable from the CP pods.
3. **Attach the volume to a Kubernetes node** and treat it as a disk there —
   a zvol over iSCSI formatted ext4 or XFS behaves like one. An NFS export is
   the weakest of the three: user xattrs need NFSv4.2, `O_DIRECT` and
   `fallocate` mean nothing over it, and every lamina's bytes cross the
   network twice.

### Changing the disk under a node

[§28.4](../../docs/09-operations.md#284-changing-the-disk-under-a-node) in
Kubernetes terms. Nothing moves: the new sink is added, the old one is
retired and then taken away.

```sh
# 1. mount the new disk on each storage node, then add the volume and the
#    path to storage.yaml and storage-config.yaml, and roll.
kubectl apply -k deploy/k8s
kubectl -n shale rollout restart daemonset/shale-storage   # one node at a time
shale sink ls                                             # both sinks, both attached

# 2. stop writing to the old one; what is on it stays readable.
shale sink retire @sink-<old>

# 3. when the recordings on it are not being kept: their rows go too, and
#    readers see gaps rather than laminae that never arrive.
shale device declare-dead @dev-<old> '{"reason":"the volume goes back"}'

# 4. take it out of both files and roll again; then unmount it.
kubectl apply -k deploy/k8s && kubectl -n shale rollout restart daemonset/shale-storage
```

The old sink's row stays, retired, and nothing asks for it again. A sink
that is taken away **without** being retired first is "pending adoption"
instead ([§28.3](../../docs/09-operations.md#283-node-failure-and-device-re-homing)),
which is the right answer for a disk that was pulled and the wrong one for a
disk that was given back.

## Behind an Ingress

A producer outside the cluster can reach the tenant API through an
ingress controller that passes the port through and says who is calling
with the PROXY protocol ([§34.10](../../docs/11-deployment.md#3410-node-addresses)).
With ingress-nginx:

```sh
kubectl apply -f https://raw.githubusercontent.com/kubernetes/ingress-nginx/controller-v1.13.3/deploy/static/provider/baremetal/deploy.yaml
kubectl -n ingress-nginx create configmap tcp-services --from-literal=7400=shale/shale-control:7400::PROXY
kubectl -n ingress-nginx patch deploy ingress-nginx-controller --type=json \
  -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--tcp-services-configmap=$(POD_NAMESPACE)/tcp-services"}]'
kubectl -n ingress-nginx patch svc ingress-nginx-controller --type=json \
  -p '[{"op":"add","path":"/spec/ports/-","value":{"name":"shale-control","port":7400,"targetPort":7400,"nodePort":30740}}]'
```

Run the controller on the host network of the nodes set aside for it
(`hostNetwork: true`, a `nodeSelector`), and activate an `AddressPolicy`
whose `trusted_proxies` are those hosts' addresses, node IP and pod-CIDR
host address alike, and nothing wider: a trusted pod CIDR makes the CP
expect a header from every pod and every kubelet probe. Producers then
dial the NodePort (30740 above) on any node the CP certificate names.

## Using it

Sign in from a machine that reaches a node IP, with the CA the init job
made:

```sh
kubectl -n shale get secret shale-control -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.crt
shale --addr https://10.1.2.74:30400 --cluster-addr https://10.1.2.74:30400 \
      --config /dev/null login --password @acme/admin
```

The cluster API's gRPC is not exposed: operate it from inside the cluster,
or port-forward `svc/shale-cluster` 7401 and dial `https://127.0.0.1:7401`
(its certificate does not name `127.0.0.1`; add a name to
`control-config.yaml` or use `client.ca_file` with a name that resolves).
Its sign-in listener is (`shale-cluster-web`, NodePort 30403), for the
console.

The console (§40) is at `https://10.1.2.74:30402/` — any node, with the CA
above imported or its warning clicked through: the tenant half signs in as
`@acme/admin`, the cluster half (hosts to adopt, devices) as `@cluster/ops`,
both with the passwords in `shale-control-passwords`.

A producer outside the cluster:

```yaml
cp: https://10.1.2.74:30400
ca_hash: <the CA fingerprint the init job printed>
producer:
  sources:
    - alias: door
      input: v4l2:/dev/video0
```

It appears in `shale producer pending`, and `shale producer adopt`
binds it to a set. Its uploads go straight to the Storage Nodes on the
host network (port 7420), never through the cluster's Services. With
`storage.http3: on` (storage-config.yaml) the nodes serve HTTP/3 on UDP
7420 as well (§35.6), so a firewall on those hosts lets both in; browsers
then take the console's Playback and Export to it by themselves, and a
producer with `producer.http3: auto` its uploads, on a WiFi link above all.

## Known wrinkles

- A Storage Node pod that starts before the `shale-cluster` Service exists
  (the first apply) may resolve a stale address and keep retrying against
  it. Restart the pod: `kubectl -n shale delete pod <pod>`.
- A sink that is a directory on the OS disk reports the disk's free space;
  declare its `capacity` (as `storage-config.yaml` does), or a nearly full
  disk puts it at CRITICAL pressure and placement skips it.
- The tenant API's readiness probe is a TCP connect; the node's data plane
  drops the resulting handshake noise from its log.

## Applying again with a new image

`shale-init` is a Job, and a Job's template is immutable: delete it before
applying a kustomization that names a new image tag (`kubectl -n shale
delete job shale-init`). It does nothing on the next run while the Secret
exists.

## Rolling upgrades

`storage.yaml` rolls one node at a time (`maxUnavailable: 1`). While a
node restarts its laminae are UNAVAILABLE and placement skips it through
missed heartbeats; nothing moves. The API Deployments roll normally.

The relay (`relay.yaml`) runs on the host network of one amd64 node;
`shale live @acme/<set>` from a machine that reaches it is the quickest
check that a set plays.

A browser does not trust the shale CA, so the console's Live and the
last minutes of Playback need the WHEP listener to serve a certificate
from a public CA (§39.4). With cert-manager, issue one for a name that
resolves to the relay's node, mount its Secret, and point
`relay.whep_cert_file`, `relay.whep_key_file` and `relay.whep_advertise`
at it; the commented lines in `relay.yaml` are that. A renewal is picked
up without a restart. Ingest keeps the host certificate, which producers
verify against the shale CA.

Playback and Export read laminae straight from the Storage Nodes (§40.5),
so the data plane needs a certificate from a public CA as well. Issue
one that covers a name per node (a wildcard such as
`*.storage.example.com`, each `<node>.storage.example.com` resolving to
that node's address), mount its Secret, set `storage.cert_file` and
`storage.key_file`, and advertise the node by that name
(`SHALE_STORAGE_ADVERTISE`); the commented lines in `storage.yaml` and
`storage-config.yaml` are that. The CP hands the name out as it is, to
producers too, which upload to the same listener and trust the public
CAs as well as the shale CA (§33.5). A client that dials the node by IP
still gets the host certificate, and so does the CP on the control API.
Upgrade producers before switching a node to a name: an older producer
trusts the shale CA alone.

## Not here yet

- The reader agent: no manifests until it exists.
- A Helm chart: none, on purpose. The kustomization is the deliverable;
  a deployment overlays it (`kustomize edit`, a patch for its names,
  storage class and node selector) rather than templating it.
- An Ingress with TLS passthrough: this cluster has no ingress controller;
  the NodePort stands in for it.

## Signing in through a company's issuer

Where people already sign in through their company's roster with Ory Hydra
in front (§33.1), Shale runs no roster of its own and takes no password:

1. **At roster**, the company's operator mints Shale a deployment key and
   installs Shale in each tenant it serves:

   ```sh
   roster --as <operator> control key add --allow /roster.NominationService/List shale
   roster --as <operator> app install --tenant <tenant> \
     --allow /roster.HolderService/Get,/roster.HolderService/Reaches,/roster.TenantService/Get,/payday.TokenService/Introspect,/roster.EmailService/List,/roster.MailDomainService/List \
     --serves '/shale.*/*' --administer <people> \
     shale
   ```

   The last two tell who is of the company, whom a site said `COMPANY`
   shows its cameras: a proved address at a mail domain the tenant names
   at roster, so the tenant names its mail domains there too (a
   `MailDomain`, by name, with the connection it routes to). Without them
   nobody is ([§33.1](../../docs/10-security.md#331-trust-model)).

   The key holds one method as itself -- listing the tenants that
   nominated it, and `/roster.SyncService/Watch` beside it where apps view
   on people's behalf, or where a person's keys for Shale are to stop the
   moment they are suspended rather than within `auth.operators.ttl` -- and
   is answered in each of them as
   the holder that tenant nominated (roster's `docs/apps.md`). Then a role
   **of Shale's** (`"app"` the holder `shale` of the tenant) naming
   `/shale.*/*` (all of Shale) or the services somebody looks after, bound
   to the operators or to a group of Shale's
   ([§33.1](../../docs/10-security.md#331-trust-model)); `Host` rows for the two
   names below; and two OAuth clients -- the console's (confidential,
   `client_secret_basic`, authorization code; redirects
   `<both origins>/oidc/callback`, sign-outs back to `<both origins>/`)
   and the CLI's (public; authorization code on `http://127.0.0.1/callback`
   and `http://[::1]/callback`, device grant, refresh, `offline_access`;
   Shale's API among its audiences, `auth.oidc.audience`, with JWT access
   tokens of type `at+jwt` -- or, from Ory Hydra, which types them `JWT`,
   `auth.oidc.untyped_access_token: true`, with the API named something no
   client is called). People's keys for Shale, for their scripts
   ([§33.1](../../docs/10-security.md#331-trust-model)), need nothing more
   to be taken, listed and ended: `/payday.TokenService/Introspect` in
   `--allow` is how Shale checks one, and `--serves` binds Shale's holder
   `app-administrator` for itself, which lists and ends the keys that are
   for Shale (a tenant installed before `ApiKeyService`'s `Get`, `List`
   and `Erase` were among that role's has it widened to them). **To make
   one from the console's *Tokens* page**, roster's operator turns
   `account.terminal: true` on in roster's file -- the terminal's sign-in
   at the account app, off unless a deployment says so -- and Shale is told
   where the account app is, `auth.roster.account`: its base URL as the
   control plane reaches it, at a name roster serves the tenant at (a
   `Host` of the tenant's at roster: the account app tells whose front
   door a request is by that name). The person is sent to the address the
   account app answers -- its own `account.base`, or the one Shale asked
   at -- to say yes, signed in there; nothing is minted without it. With
   neither, the page says a key is made on the identity service's account
   page instead.

   **What everybody holds, so that anybody can make a token.** Where
   `auth.operators` is set and its `reads` are `everybody`, Shale makes
   once in each tenant, as its holder there, its role `shale-basics` (the
   reads and views of cameras and sites), its group `shale-people` and the
   one bound to the other, which are the operator's to change after, and
   puts each person it sees into the group
   ([§33.1](../../docs/10-security.md#331-trust-model)). That needs nothing
   more of the installation above: `--serves '/shale.*/*'` binds Shale's
   holder `app-administrator` for itself, whose `ForAnApp` names the
   `RoleService`, `GroupService`, `BindingService` and
   `GroupMembershipService` verbs it uses, held to Shale's own rows, and
   nothing is added to `--allow`. Installed without `--serves`, Shale says
   so in its log once, and a token offers only what roles are bound by
   hand. The hosts' reads (`ProducerService`, `ReaderService`) are not
   among the basics: whoever looks after the hosts is given a role naming
   them.
2. **Two Secrets** in the `shale` namespace: the key, and the console
   client's secret, each mounted as a file in both API Deployments
   (`/run/shale/roster/key`, `/run/shale/oidc/client-secret`).
3. **`control-config.yaml`**: the commented `auth` block in place of the
   embedded roster, `cluster.http.origins` naming the console's origin, and
   an Ingress per HTTP listener: the tenant one (7402) at the console's
   name, the cluster one (7403) at the operators' name.
4. **`shale init --k8s-secret shale-control`** as before: it makes the CA,
   the KEK, the CP certificate and the signing key, and nobody at roster;
   it says whether roster answered for the operators' tenant, and which
   tenants the key serves.

Then `https://<console>/` offers *Sign in with SSO*, and an operator's CLI
signs in with `shale login --sso`, signs out with `shale logout` (with `client.web` and
`client.cluster_web` naming the two listeners).

