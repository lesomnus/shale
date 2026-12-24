#!/usr/bin/env bash
# A roster for a cluster under test: the one go.mod links, on this machine,
# where the pods reach it at the kind network's gateway (Shale runs none,
# §33.1). Two tenants with Shale installed, the deployment key it acts with,
# and each tenant admin's password, as deploy/k8s/README.md, "roster", says.
#
#   roster.sh DIR     # an empty directory of its own
#
# DIR has shale.key, acme.pw and cluster.pw after, serve.log, and serve.pid,
# the process to stop. It listens on 50051 and 8080.
set -euo pipefail
[ "$#" -eq 1 ] || { echo 'usage: roster.sh DIR' >&2; exit 2; }
cd "$(dirname "$0")/../../.."
mkdir -p "$1"
dir=$(cd "$1" && pwd)
go build -o "$dir/roster" github.com/lesomnus/roster/cmd/roster
conf=$(go list -m -f '{{.Dir}}' github.com/lesomnus/roster)/roster.yaml
cd "$dir"
cp "$conf" roster.yaml
chmod u+w roster.yaml

./roster init >/dev/null
nohup ./roster serve > serve.log 2>&1 &
echo $! > serve.pid
for _ in $(seq 1 30); do
  kill -0 "$(cat serve.pid)" 2>/dev/null || break
  if (exec 3<>/dev/tcp/127.0.0.1/50051) 2>/dev/null; then break; fi
  sleep 1
done
sleep 1
# Gone where the port, or 8080, is somebody else's.
kill -0 "$(cat serve.pid)" 2>/dev/null || { cat serve.log >&2; exit 1; }
./roster --as admin tenant add @acme
./roster --as admin tenant add @cluster
./roster --as admin control key add --allow /roster.NominationService/List,/roster.SyncService/Watch shale > shale.key
for t in acme cluster; do
  ./roster --as admin app install --tenant "$t" --serves '/shale.*/*' --administer admin \
    --allow /roster.HolderService/Get,/roster.HolderService/Reaches,/roster.TenantService/Get,/roster.VouchService/Verify,/payday.TokenService/Introspect,/roster.EmailService/List,/roster.MailDomainService/List \
    shale
  ./roster --as admin vouch reset "@$t/admin" > "$t.pw"
done
