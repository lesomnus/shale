#!/usr/bin/env bash
# Two disks as two sinks, and a rolling upgrade that keeps objects readable
# (§34.5, #129), on a kind cluster made for it: two labeled Storage Nodes,
# each with two ext4 filesystems of its own on loop devices, the manifests of
# deploy/k8s with the two-disks component, and rolling_test.go against them.
#
#   deploy/k8s/test/two-disks.sh
#
# It needs Linux on amd64, docker, Go, and sudo for the mounts; kind and
# kubectl are fetched, pinned. Where docker wants sudo, it is asked that way.
# Everything is in a directory of its own, KUBECONFIG too, and is taken away
# at the end.
#
#   IMAGE_TAG=x   test ghcr.io/lesomnus/shale:x, already in the local docker,
#                 instead of building one from this tree
#   TOOLS=dir     keep kind and kubectl there between runs
#   KEEP=1        leave the cluster and the disks, and say how to reach them
set -euo pipefail
repo=$(cd "$(dirname "$0")/../../.." && pwd)
cluster=shale-two-disks
image=ghcr.io/lesomnus/shale
work=$(mktemp -d "${TMPDIR:-/tmp}/shale-two-disks.XXXXXX")
tools=${TOOLS:-$work/tools}
mkdir -p "$tools" "$work/shim"
export PATH="$work/shim:$tools:$PATH"
export KUBECONFIG="$work/kubeconfig"
export BUILDX_BAKE_ENTITLEMENTS_FS=0

step() { printf '\n== %s (%ss)\n' "$*" "$SECONDS"; }

made=
finish() {
  code=$?
  set +e
  if [ "$code" -ne 0 ] && [ -n "$made" ]; then
    step "diagnostics"
    kubectl -n shale get all -o wide
    kubectl -n shale describe pods | tail -120
    kubectl -n shale logs job/shale-init --tail=50
    kubectl -n shale logs deploy/shale-cluster --tail=50
    for p in $(kubectl -n shale get pods -l app=shale-storage -o name); do
      kubectl -n shale logs "$p" --previous --tail=50 2>/dev/null
      kubectl -n shale logs "$p" --tail=100
    done
    tail -50 "$work/roster/serve.log"
  fi
  if [ -n "${KEEP:-}" ]; then
    echo "kept: KUBECONFIG=$KUBECONFIG, cluster $cluster, disks under $work/disks"
    exit "$code"
  fi
  [ -z "$made" ] || kind delete cluster --name "$cluster"
  [ ! -f "$work/roster/serve.pid" ] || kill "$(cat "$work/roster/serve.pid")"
  # The loop devices go with their mounts.
  for m in "$work"/disks/*/*/; do
    ! mountpoint -q "$m" || sudo umount "$m"
  done
  # What docker wrote as root goes with the rest, but never a mounted disk.
  sudo rm -rf --one-file-system "$work"
  exit "$code"
}
trap finish EXIT

step "tools"
sh "$repo/.github/scripts/fetch-tool.sh" \
  https://api.github.com/repos/kubernetes-sigs/kind/releases/assets/330009836 \
  eb244cbafcc157dff60cf68693c14c9a75c4e6e6fedaf9cd71c58117cb93e3fa "$tools/kind"
sh "$repo/.github/scripts/fetch-tool.sh" \
  https://dl.k8s.io/release/v1.35.0/bin/linux/amd64/kubectl \
  a2e984a18a0c063279d692533031c1eff93a262afcc0afdc517375432d060989 "$tools/kubectl"
if ! docker info >/dev/null 2>&1; then
  printf '#!/bin/sh\nexec sudo -n --preserve-env=TAG,ALSO_TAG,BUILDX_BAKE_ENTITLEMENTS_FS %s "$@"\n' "$(command -v docker)" > "$work/shim/docker"
  chmod +x "$work/shim/docker"
  hash -r
  docker info >/dev/null
fi
if kind get clusters 2>/dev/null | grep -qx "$cluster"; then
  echo "a cluster $cluster is there already: kind delete cluster --name $cluster" >&2
  exit 1
fi

tag=${IMAGE_TAG:-}
if [ -z "$tag" ]; then
  step "image"
  tag=two-disks
  cd "$repo"
  docker buildx bake build --set "build.output=type=local,dest=$work/output"
  TAG=$tag ALSO_TAG='' docker buildx bake package --load \
    --set package.platform=linux/amd64 --set "package.context=$work/output"
fi
# What the nodes are upgraded to: the same program in another image, which to
# the DaemonSet is a release as any other.
printf 'FROM %s:%s\nLABEL shale.test=next\n' "$image" "$tag" | docker build -q -t "$image:$tag-next" - >/dev/null

step "disks"
# A filesystem each, so each has a device identity of its own (§22.2): the
# filesystem's id, since a loop device has no serial. 512-byte inodes keep
# the record inline.
for node in 1 2; do
  for disk in hdd01 hdd02; do
    mkdir -p "$work/disks/$node/$disk"
    truncate -s 1G "$work/disks/$node/$disk.img"
    mkfs.ext4 -q -F -I 512 "$work/disks/$node/$disk.img"
    sudo mount -o loop "$work/disks/$node/$disk.img" "$work/disks/$node/$disk"
  done
done

step "cluster"
{
  printf 'kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n  - role: control-plane\n'
  for node in 1 2; do
    printf '  - role: worker\n    extraMounts:\n'
    for disk in hdd01 hdd02; do
      printf '      - { hostPath: "%s", containerPath: "/mnt/%s" }\n' "$work/disks/$node/$disk" "$disk"
    done
  done
} > "$work/kind.yaml"
made=1
kind create cluster --name "$cluster" --config "$work/kind.yaml" --wait 120s
docker save "$image:$tag" "$image:$tag-next" > "$work/images.tar"
kind load image-archive "$work/images.tar" --name "$cluster"
rm "$work/images.tar"

step "roster"
"$repo/deploy/k8s/test/roster.sh" "$work/roster"
gw=$(docker exec "$cluster-control-plane" ip -4 route show default | awk '{print $3}')
test -n "$gw"

step "apply"
# What an operator does (README): the manifests with their own address of
# roster, image and component, and the label on the machines with the disks.
cp -r "$repo/deploy/k8s" "$work/k8s"
sed -i "s/newTag: dev/newTag: $tag/" "$work/k8s/kustomization.yaml"
printf 'components:\n  - two-disks\n' >> "$work/k8s/kustomization.yaml"
sed -i "s|addr: roster-data.roster.svc.cluster.local:8080|addr: $gw:50051|" "$work/k8s/control-config.yaml"
grep -qF "addr: $gw:50051" "$work/k8s/control-config.yaml"
# The nodes are adopted as they join: this network is closed, and adopting by
# hand is the k8s workflow's `kind` job (README, "Adopting the hosts").
sed -i 's/auto_adopt: false/auto_adopt: true/' "$work/k8s/control-config.yaml"
grep -qF "auto_adopt: true" "$work/k8s/control-config.yaml"
kubectl create namespace shale
kubectl -n shale create secret generic shale-roster --from-file=key="$work/roster/shale.key"
kubectl label node "$cluster-worker" "$cluster-worker2" shale.io/storage=true
kubectl apply -k "$work/k8s"
kubectl -n shale wait --for=condition=complete job/shale-init --timeout=300s
kubectl -n shale rollout status deploy/shale-control --timeout=300s
kubectl -n shale rollout status deploy/shale-cluster --timeout=300s
kubectl -n shale rollout status ds/shale-storage --timeout=300s
kubectl -n shale get pods -o wide

step "test"
cd "$repo"
SHALE_K8S_ROSTER="$work/roster" SHALE_K8S_NEXT_IMAGE="$image:$tag-next" \
  go test -count=1 -v -timeout 15m -run '^TestTwoDisksRollingUpgrade$' ./deploy/k8s/test
step "done"
