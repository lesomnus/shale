#!/usr/bin/env bash
# A roster for a cluster under test: the one go.mod links, on this machine,
# where the pods reach it at the kind network's gateway (Shale runs none,
# §33.1). Two tenants with Shale installed, the deployment key it acts with,
# each tenant admin's password, and roster's account app, where acme's people
# sign in from a command line on this machine, as deploy/k8s/README.md,
# "roster" and "From a command line", say.
#
#   roster.sh DIR     # an empty directory of its own
#
# DIR has shale.key, acme.pw and cluster.pw after, serve.log, and serve.pid,
# the process to stop. It listens on 50051, 8080, and 8083 for the account app.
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
cat >> roster.yaml <<'EOF'

account:
  addr: "127.0.0.1:8083"
  base: http://127.0.0.1:8083
  insecure: true # the roster beside it, on loopback
  terminal: true
EOF

./roster init >/dev/null
./roster --as admin tenant add @acme
./roster --as admin tenant add @cluster
./roster --as admin host add '{"tenant":{"alias":"acme"},"name":"127.0.0.1"}'
./roster --as admin control key add --allow /roster.NominationService/List,/roster.SyncService/Watch shale > shale.key
for t in acme cluster; do
  ./roster --as admin app install --tenant "$t" --serves '/shale.*/*' --administer admin \
    --allow /roster.HolderService/Get,/roster.HolderService/Reaches,/roster.TenantService/Get,/roster.VouchService/Verify,/payday.TokenService/Introspect,/roster.EmailService/List,/roster.MailDomainService/List \
    shale
  ./roster --as admin vouch reset "@$t/admin" > "$t.pw"
done

# Last, since the account app fronts the tenants it finds as it starts.
nohup ./roster serve > serve.log 2>&1 &
echo $! > serve.pid
for _ in $(seq 1 30); do
  kill -0 "$(cat serve.pid)" 2>/dev/null || break
  if (exec 3<>/dev/tcp/127.0.0.1/50051) 2>/dev/null; then break; fi
  sleep 1
done
sleep 1
# Gone where a port is somebody else's.
kill -0 "$(cat serve.pid)" 2>/dev/null || { cat serve.log >&2; exit 1; }
