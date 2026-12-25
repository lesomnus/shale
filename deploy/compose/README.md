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
docker compose logs shale         # the node joining and serving
```

roster is dialed over TLS. One that serves plaintext, as the one of the
[quick start](../../README.md#quick-start) does, takes
`SHALE_ROSTER_INSECURE=true` as well, on a network that is yours alone, and
an address the containers reach: `127.0.0.1` in a container is the container,
so roster listens on an address of the host's and `SHALE_ROSTER_ADDR` names
that one.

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

The CLI from the same image, signed in as a person of a tenant that
installed Shale, with the password roster has for them (§33.1):

```sh
docker compose exec shale shale --config /etc/shale/shale.yaml \
    --addr https://127.0.0.1:7400 --cluster-addr https://127.0.0.1:7401 \
    login @acme/admin                 # asks for the password
docker compose exec shale shale --config /etc/shale/shale.yaml \
    --addr https://127.0.0.1:7400 set ls
```

The console (§40) is at `https://<host>:7402/`, with the same sign-in for
the tenant half and an operator's (a person of the `cluster` tenant, or
of `auth.operators.tenant`) for the cluster half. Set
`SHALE_CONSOLE_HOST=<host>` before the first `up`: the CP certificate
names it, and the cluster listener names the page's origin as one it
answers ([§40.4](../../docs/17-console.md#404-serving-it)).
