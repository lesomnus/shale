# Single machine with Docker Compose

`shale serve all` (§34.7) beside PostgreSQL. The state directory is a named
volume, the sink a named volume by default or a bind mount of a whole HDD
with `SHALE_SINK=/mnt/hdd01`, and TLS is on: the container is not
development mode, so `init` creates the CA and the process serves the
tenant API on 7400 and the data plane on 7410 with certificates from it.
The configuration is inline in the compose file (`configs:`).

People and tenants are roster's (§33.1), which runs elsewhere: Shale is
only its client. Its operator mints Shale a deployment key and installs
Shale in each tenant it serves ([the k8s README's
"roster"](../k8s/README.md#roster)); the key goes next to the compose file
as `roster.key` (or `SHALE_ROSTER_KEY_FILE` names it), and
`SHALE_ROSTER_ADDR` names roster's data plane:

```sh
cd deploy/compose
cp /path/to/shale.key roster.key
export SHALE_ROSTER_ADDR=roster.example.com:443
docker compose up -d
docker compose logs init          # the CA, and the tenants roster serves
docker compose logs shale         # its hosts joining, and waiting to be adopted
```

roster is dialed over TLS. One that serves plaintext, as the one of the
[quick start](../../README.md#quick-start) does, takes
`SHALE_ROSTER_INSECURE=true` as well, on a network that is yours alone, and
an address the containers reach: `127.0.0.1` in a container is the container,
so roster listens on an address of the host's and `SHALE_ROSTER_ADDR` names
that one.

## Adopt its hosts

The Storage Node, the relay and the satellite in the process join it as any
host does, and wait, once, for an operator to adopt each for the key its log
line prints (§33.4). Nothing records before the node is adopted. As a
person of the `cluster` tenant, or of `auth.operators.tenant`:

```sh
docker compose logs shale | grep 'waiting for adoption'     # alias and key of each
cluster() { docker compose exec shale shale --config /etc/shale/shale.yaml \
    --cluster-addr https://127.0.0.1:7401 "$@"; }
cluster auth login --device                     # as an operator ("Using it", below)
cluster node pending
cluster node adopt @<alias> '{"key_fingerprint":"sha256:<as the log prints>"}'
cluster relay adopt @<alias> '{"key_fingerprint":"sha256:<...>"}'
cluster satellite adopt @<alias> '{"key_fingerprint":"sha256:<...>"}'
```

or on the console's *Hosts* page, where the operator signs in with a password.
The account app a command line signs in at is one tenant's, so this way in is
for operators of that tenant (`auth.operators.tenant`). Their state is in the
volume, so this is done again only if the volume is lost. `auto_adopt: true`
under `control:` skips it, and adopts whatever else joins too: anyone who
reaches `Join` on the cluster API becomes a host of the cluster, which here
listens on the container's loopback alone.

## Using it

The image is the latest release's, `ghcr.io/lesomnus/shale:latest`;
`SHALE_IMAGE=ghcr.io/lesomnus/shale:X.Y.Z` stays on one version. Or build the
image yourself at the repository root — `docker buildx bake
build`, then `REPO=shale TAG=dev docker buildx bake package --load --set
package.platform=linux/amd64` — and `SHALE_IMAGE=shale:dev docker compose
up -d`.

Producers on the network dial `https://<host>:7400`; set `SHALE_ADVERTISE`
to `<host>:7410` so the node hands out the host's address rather than the
container's. Live ([§39](../../docs/16-relay.md#39-relay)) takes
`SHALE_LIVE_IP=<the host's IP address>`: producers dial the relay at 7430,
viewers at 7431 and the media is UDP on 7500-7563, all published, and without
it the relay hands out the container's address, which only this machine
reaches. A browser plays live from a certificate it trusts, which the relay's
own is not
([§39.4](../../docs/16-relay.md#394-viewers)). The CA is `state/control/ca.crt` in the volume:

```sh
docker compose cp shale:/var/lib/shale/control/ca.crt ./ca.crt
```

The CLI from the same image, signed in as a person of a tenant that installed
Shale, at roster's account app (§33.1). Its operator turns `account.terminal:
true` on, and `SHALE_ACCOUNT`, set before `up`, is its address as the
container and a browser both reach it, `https://account.example.com`:

```sh
docker compose exec shale shale --config /etc/shale/shale.yaml \
    --addr https://127.0.0.1:7400 --cluster-addr https://127.0.0.1:7401 \
    auth login --device               # prints the address and the code
docker compose exec shale shale --config /etc/shale/shale.yaml \
    --addr https://127.0.0.1:7400 set ls
```

The console (§40) is at `https://<host>:7402/`, with the same sign-in for
the tenant half and an operator's (a person of the `cluster` tenant, or
of `auth.operators.tenant`) for the cluster half. Set
`SHALE_CONSOLE_HOST=<host>` before the first `up`: the CP certificate
names it, and the cluster listener names the page's origin as one it
answers ([§40.4](../../docs/17-console.md#404-serving-it)).
