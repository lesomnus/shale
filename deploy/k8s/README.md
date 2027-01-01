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
   `ghcr.io/lesomnus/shale:dev`. Every release publishes
   `ghcr.io/lesomnus/shale:X.Y.Z` and every push to `main` `:edge` and
   `:<commit>`, for amd64 and arm64; point the kustomization at a version or
   a commit (`newTag`, or `digest`, preferably), or build it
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

5. **roster**, which Shale reaches and does not run: its address in
   `control-config.yaml` (`auth.roster.addr`), and the deployment key its
   operator minted for Shale in the `shale-roster` Secret. See
   [roster](#roster) below.

6. **Label the storage nodes:**

   ```sh
   kubectl label node <node> shale.io/storage=true
   ```

## What happens

- The `shale-init` Job runs `shale init` against PostgreSQL once it
  answers, and puts the KEK, the CA, and the CP certificate into the
  `shale-control` Secret through its service account. It makes nobody:
  people are roster's. Its log says which tenants the key serves and
  whether roster answered for the operators' tenant; delete the job
  afterwards (`kubectl -n shale delete job shale-init`). Run again with the
  Secret there, it makes only the signing key, and only when the database has
  none; it never writes the Secret over.

- People and tenants are roster's (§33.1), a deployment of its own that
  the init job and every API pod reach at `auth.roster.addr` with the key
  in `shale-roster`; Shale keeps a row of each tenant and person it has
  seen, and nothing of their passwords.

- Both API Deployments mount that Secret as their state directory and
  come up once it exists. Several CP processes share the database: one of
  them, elected through an advisory lock, runs the jobs and the directives
  (§34.9); the LISTEN/NOTIFY broker carries watch events between them.

- Each Storage Node and the relay joins through the cluster API's Service
  and waits for an operator to adopt it ([below](#adopting-the-hosts)); a
  node then reports its sinks. Its state lives in `/var/lib/shale-k8s` on
  the host, so it is adopted once. Neither's pod is ready until it is
  adopted, and one storage node left waiting holds up a rolling upgrade of
  the others.

## Adopting the hosts

A host joins with a key it made and prints its fingerprint; an operator
adopts it for that key (§33.4). As a person of the `cluster` tenant, or of
`auth.operators.tenant`, from where the cluster API is reached
(`cli.yaml` has `client: { ca_file: ca.crt }`, the CA of the `shale-control`
Secret):

```sh
kubectl -n shale get secret shale-control -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.crt
kubectl -n shale port-forward svc/shale-cluster 7401:7401 7403:7403 &
echo "127.0.0.1 shale-cluster.shale.svc" | sudo tee -a /etc/hosts
cluster() { shale --config cli.yaml --cluster-addr https://shale-cluster.shale.svc:7401 "$@"; }
cluster auth login                              # as an operator ("From a command line", below)

kubectl -n shale logs -l app=shale-storage | grep 'waiting for adoption'   # each node's key
kubectl -n shale logs deploy/shale-relay | grep 'waiting for adoption'
cluster node pending
cluster node adopt @<alias> '{"key_fingerprint":"sha256:<as its log prints>"}'
cluster relay pending
cluster relay adopt @<alias> '{"key_fingerprint":"sha256:<as its log prints>"}'
```

or on the console's *Hosts* page, signed in to the cluster half, which
shows the same fingerprints. A node added later waits in the same way, and
so does one that lost its state directory or whose certificate expired:
"known host, new key", which goes on as the node it was.

`control.auto_adopt: true` in `control-config.yaml` skips this for nodes,
relays and satellites the cluster does not know yet: **anyone who reaches
`Join` on the cluster API becomes a host of the cluster**, and is handed video to
store and relay. It is for a network where everything that reaches port 7401
is yours. A known host with a new key waits all the same.

`Join` is limited per source address, and through a Service that address may
be the cluster's own for every host alike (kind shows `10.244.0.1`), so they
share one allowance: a hundred new hosts waiting, five joins a second.
`control.join_pending_per_address` and `control.join_limit` raise it.

## roster

roster (§33.1) -- the tenants, their people, their passwords and what
each may call -- is a deployment of its own, and Shale is only its
client: `auth.roster.addr` names roster's data plane, and
`auth.roster.key` the deployment key its operator minted for Shale, a
file from the `shale-roster` Secret the init job and both API
Deployments mount at `/run/shale/roster`. Without the two Shale does not
start. At roster, its operator:

1. **mints Shale a deployment key.** As itself the key lists the tenants
   that nominated it and, with `/roster.SyncService/Watch` beside it,
   hears who stops being in good standing, so that a suspended person's
   keys for Shale stop at once rather than within `auth.operators.ttl`;
   in each tenant it is answered as the holder that tenant nominated
   (roster's `docs/apps.md`):

   ```sh
   roster --as <operator> control key add \
     --allow /roster.NominationService/List,/roster.SyncService/Watch shale
   ```

2. **installs Shale in each tenant it serves**, which nominates the key
   there and says what Shale may call as that tenant's holder:

   ```sh
   roster --as <operator> app install --tenant <tenant> \
     --allow /roster.HolderService/Get,/roster.HolderService/Reaches,/roster.TenantService/Get,/payday.TokenService/Introspect,/roster.EmailService/List,/roster.MailDomainService/List,/roster.VouchService/Verify \
     --serves '/shale.*/*' --administer <people> \
     shale
   ```

   `/roster.VouchService/Verify` is what checks a password
   (the console's sign-in), and
   `/roster.HolderService/Add`, added where wanted, lets `shale holder add`
   make people there; a deployment that signs everybody in through a
   company's issuer needs neither ([below](#signing-in-through-a-companys-issuer)).

3. **makes the people** and gives them passwords, at roster.

Then, before applying, the key goes into the Secret:

```sh
kubectl apply -f deploy/k8s/namespace.yaml     # the Secret's namespace, which nothing has made yet
kubectl -n shale create secret generic shale-roster --from-file=key=./shale.key
```

A tenant that installs Shale later is served once Shale next asks roster
which tenants nominated it, within a minute.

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
  the system's own filesystem. That is so only where there never was a sink at
  the path: the node remembers, in its state directory, and refuses to start
  on a path that had one and has none
  ([§28.4](../../docs/09-operations.md#284-changing-the-disk-under-a-node)).
  With `Directory` the pod refuses to start, which is the answer you want. The manifests here ship
  `DirectoryOrCreate` because their sink is a lab directory. The mount point
  is itself a directory, and is still there when the disk did not mount:
  `chattr +i /mnt/hdd01` on it **before** the disk is mounted, and the node
  cannot make a sink there either.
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

### Two disks on a machine

One sink to a disk ([§22.2](../../docs/07-storage-node.md#222-sinks-and-devices)):
a volume, a mount and a path in `storage.sinks` for each. The
[`two-disks`](two-disks/kustomization.yaml) component is that for machines
whose disks are at `/mnt/hdd01` and `/mnt/hdd02`; turn it on in
`kustomization.yaml`, or copy it for another number of disks:

```yaml
components:
  - two-disks
```

```sh
kubectl label node <node> shale.io/storage=true
kubectl apply -k deploy/k8s
shale sink ls -o wide       # two sinks to a node, both attached
shale device ls             # and two devices
```

Placement spreads over devices, not paths, so the two have to be two
devices. The node logs what it took each for (`sink … device=`): the disk's
WWN or serial (`hw:`), or the filesystem's own id (`fs:`) where no serial is
to be seen, and it warns of two sinks that share one. A sink's identity is
in its label file, on the disk: the disk may come back at another path, or
on another node, and is the same sink.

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
export SHALE_CLIENT_CA_FILE=$PWD/ca.crt SHALE_CLIENT_ADDR=https://10.1.2.74:30400
shale auth login                               # asks how, and who
shale set ls
```

Who signs in is a person of a tenant that installed Shale at roster
([roster](#roster)), where [From a command line](#from-a-command-line)
says; the cluster's
operators are people of `auth.operators.tenant`, or of the `cluster`
tenant where that is not set.

The cluster API's gRPC is not exposed: operate it from inside the cluster,
or port-forward `svc/shale-cluster` 7401 and dial `https://127.0.0.1:7401`
(its certificate does not name `127.0.0.1`; add a name to
`control-config.yaml` or use `client.ca_file` with a name that resolves).
Its sign-in listener is (`shale-cluster-web`, NodePort 30403), for the
console.

The console (§40) is at `https://10.1.2.74:30402/` — any node, with the CA
above imported or its warning clicked through: the tenant half signs in as
a person of a tenant Shale serves, the cluster half (hosts to adopt,
devices) as one of its operators, both with the passwords roster has for
them.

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
node restarts its laminae are UNAVAILABLE and uploads go to the next
candidate; nothing moves. The API Deployments roll normally. A new version
is `newTag` in `kustomization.yaml`, the control plane first
([§34.5](../../docs/11-deployment.md#345-kubernetes)):

```sh
kubectl -n shale delete job shale-init                   # above
kubectl apply -k deploy/k8s
kubectl -n shale rollout status deploy/shale-cluster
kubectl -n shale rollout status daemonset/shale-storage  # node after node
shale sink ls -o wide                                    # as before: attached, none new
```

To hold the nodes back until the control plane is through, set the
DaemonSet's `updateStrategy` to `OnDelete`, and delete its pods one by one.

- **What the update waits for.** A node is ready once the control plane has
  answered it since its restart (`/readyz`, §35.6), and the next one is
  stopped only then: its laminae have a URL again before the other's lose
  theirs. With the cluster API away the update stops at the first node,
  which goes on serving who holds a URL. `/readyz` came with these
  manifests: an image from before it never gets ready under them, so going
  back to one takes the manifests of its version.
- **What a stop does.** The node takes no new request and gives those in
  hand five seconds, so a read or a buffered upload ends as it would have. A
  live upload lasts as long as its segment and is cut: what it holds goes to
  the disk, and the producer goes on from there. Then the pod ends, well
  within `terminationGracePeriodSeconds`.
- **What a start does.** The sinks are who their labels say, so they come
  back attached, with nothing to adopt; the scan of what is on them runs
  while the node serves, and logs `scan done` with how much it found.
- **One node** is a deployment that is unreadable while it restarts, and
  producers keep what they record meanwhile
  ([§12.1](../../docs/04-write-path.md#121-flow)). "One at a time" takes two.

`test/two-disks.sh` does all of this on a kind cluster of two such nodes,
each with two filesystems on loop devices, and CI does it on every change:
laminae on all four disks, an upgrade to another image under reads and
uploads, a restart, and a restart with no control plane. It needs docker,
Go and `sudo`, takes a few minutes, and cleans up after itself.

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

Where people sign in through their company's roster with Ory Hydra in
front (§33.1), Shale takes no password:

1. **At roster**, beside the key and the installation of
   [roster](#roster) (`/roster.VouchService/Verify` left out of `--allow`):
   `/roster.EmailService/List` and `/roster.MailDomainService/List` tell
   who is of the company, whom a site said `COMPANY` shows its cameras: a
   proved address at a mail domain the tenant names at roster, so the
   tenant names its mail domains there too (a `MailDomain`, by name, with
   the connection it routes to). Without them nobody is
   ([§33.1](../../docs/10-security.md#331-trust-model)).

   Then a role
   **of Shale's** (`"app"` the holder `shale` of the tenant) naming
   `/shale.*/*` (all of Shale) or the services somebody looks after, bound
   to the operators or to a group of Shale's
   ([§33.1](../../docs/10-security.md#331-trust-model)); `Host` rows for the two
   names below; and two OAuth clients -- the console's (confidential,
   `client_secret_basic`, authorization code; redirects
   `<both origins>/oidc/callback`, sign-outs back to `<both origins>/`)
   and the CLI's (public; authorization code on `http://127.0.0.1/callback`
   and `http://[::1]/callback`, device grant, refresh, `offline_access`;
   Shale's API among its audiences, `auth.terminal.audience`, named
   something no client is called, with JWT access tokens;
   [From a command line](#from-a-command-line)). People's keys for Shale, for their scripts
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
2. **A Secret** in the `shale` namespace beside `shale-roster`: the
   console client's secret, mounted as a file in both API Deployments
   (`/run/shale/oidc/client-secret`).
3. **`control-config.yaml`**: the commented `auth` block beside `roster`,
   `cluster.http.origins` naming the console's origin, and an Ingress per
   HTTP listener: the tenant one (7402) at the console's name, the cluster
   one (7403) at the operators' name.
4. **`shale init --k8s-secret shale-control`** as before.

Then `https://<console>/` offers *Sign in with SSO*, and a command line
signs in as below.

### From a command line

`shale auth login` asks the deployment where a person signs in, and
`control-config.yaml` says it, in `auth.terminal`
([§33.1](../../docs/10-security.md#331-trust-model)). Nobody signs in from a
command line until it does. Either, or both:

- **At the issuer.** Register the command line's client there, public, and
  name it and Shale's API:

  ```sh
  hydra import client --endpoint <Hydra's admin API> deploy/k8s/issuer-cli.json
  ```

  ```yaml
  auth:
    terminal:
      client_id: shale-cli
      audience: urn:example:api:shale
      scopes: [openid, offline_access]
  ```

  The file's `https://shale.example.com/callback` is an address of the
  tenant's own at roster, which is how roster's sign-in page knows whose
  people a client without a page signs in: put the console's name there.
  Nothing is served at it.
- **At roster's account app**, with no issuer, or for a sign-in narrowed to
  some methods (`--allow`): roster's operator turns `account.terminal: true`
  on, and `auth.terminal.account` is the account app's address as a person's
  machine reaches it, at a name roster serves the tenant at. It is one
  tenant's, and signs in that tenant's people: for operators to sign in
  there too, they are people of it (`auth.operators.tenant`), and otherwise
  they have the console.

Shale asks roster about what it is then sent with
`/payday.TokenService/Introspect` and `/roster.HolderService/Get`, both in
`--allow` [above](#roster). Where an Ingress is in front, the CLI is told
the two listeners: `client.web` and `client.cluster_web`.

