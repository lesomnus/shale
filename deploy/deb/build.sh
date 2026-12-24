#!/bin/sh
# Builds a Debian package of Shale (§34.6, §52): the static binary, the
# systemd template unit, configuration examples, camera LAN renderer/docs,
# and a postinst that
# makes the service user and the directories. No build dependencies beyond
# Go and dpkg-deb.
#
#   deploy/deb/build.sh [version] [arch]      # e.g. 0.1.0 amd64
#
# The version is SemVer, and so are the binary's and the file's name. The
# package's own writes a pre-release with a tilde, 0.1.0-rc.1 as 0.1.0~rc.1:
# dpkg would take what follows a hyphen for a Debian revision, and rank the
# candidate above the release it precedes.
#
# SHALE_BIN names a binary built already with that version, for that
# architecture (image.yml's release); without it, one is built here.
#
# Every role is an instance of the one unit: shale@control, shale@cluster,
# shale@storage, shale@producer, shale@reader, shale@relay, shale@edge,
# shale@camera-worker, or shale@all.
set -eu
cd "$(dirname "$0")/../.."
VERSION=${1:-0.0.0+$(git rev-parse --short HEAD)}
case "$VERSION" in
  *-*) DEB_VERSION="${VERSION%%-*}~${VERSION#*-}" ;;
  *) DEB_VERSION=$VERSION ;;
esac
ARCH=${2:-amd64}
case "$ARCH" in
  amd64) GOARCH=amd64 ;;
  arm64) GOARCH=arm64 ;;
  *) echo "arch: amd64 or arm64" >&2; exit 2 ;;
esac
OUT=${OUT:-dist}
PKG="$OUT/shale_${VERSION}_${ARCH}"
rm -rf "$PKG"
mkdir -p "$PKG/DEBIAN" "$PKG/usr/bin" "$PKG/lib/systemd/system" "$PKG/etc/shale" \
  "$PKG/usr/share/shale/edge" "$PKG/usr/share/doc/shale/docs" \
  "$PKG/usr/share/doc/shale/deploy/edge"

if [ -n "${SHALE_BIN:-}" ]; then
  install -m 0755 "$SHALE_BIN" "$PKG/usr/bin/shale"
else
  # The console (§40.4) goes into the binary, so it is built first -- once per
  # invocation, not per architecture, since it is the same page for both.
  # Without npm the package still works; the control plane then answers with
  # a line saying the console was not built in, where the console would be.
  if [ "${SHALE_NO_CONSOLE:-}" != 1 ]; then
    if command -v npm >/dev/null 2>&1; then
      [ -d ts/node_modules ] || (cd ts && npm ci --no-audit --no-fund >/dev/null)
      (cd ts && npm run build >/dev/null)
    else
      echo "npm not found: building without the console (§40.4)" >&2
    fi
  fi

  CGO_ENABLED=0 GOOS=linux GOARCH=$GOARCH go build -tags grpcnotrace -trimpath \
    -ldflags="-s -w -X github.com/lesomnus/shale/internal/hostagent.Version=$VERSION -X github.com/lesomnus/payday/version.version=$VERSION" \
    -o "$PKG/usr/bin/shale" ./cmd/shale
fi
install -m 0644 deploy/systemd/shale@.service "$PKG/lib/systemd/system/shale@.service"
install -m 0644 deploy/deb/shale.yaml.example "$PKG/etc/shale/shale.yaml.example"
install -m 0644 deploy/deb/shale-edge.yaml.example "$PKG/etc/shale/shale-edge.yaml.example"
install -m 0644 deploy/systemd/README.md "$PKG/usr/share/doc/shale/README.systemd.md"
install -m 0644 README.md "$PKG/usr/share/doc/shale/README.md"
install -m 0755 deploy/edge/camera_lan.py "$PKG/usr/share/shale/edge/camera_lan.py"
# Keep the source layout so the two guides' relative links also work installed.
install -m 0644 deploy/edge/README.md "$PKG/usr/share/doc/shale/deploy/edge/README.md"
for guide in managed-edge camera-policy camera-first-enrollment-trust camera-credentials camera-worker-drivers camera-tls-identity camera-provisioner camera-worker; do
  install -m 0644 "docs/$guide.md" "$PKG/usr/share/doc/shale/docs/$guide.md"
done

SIZE=$(du -sk "$PKG" | cut -f1)
cat > "$PKG/DEBIAN/control" <<CONTROL
Package: shale
Version: $DEB_VERSION
Section: net
Priority: optional
Architecture: $ARCH
Maintainer: lesomnus <lesomnus@gmail.com>
Installed-Size: $SIZE
Depends: adduser
Recommends: ffmpeg
Suggests: python3, iproute2, dnsmasq-base, network-manager
Description: loss-tolerant object store for CCTV
 Shale records camera streams as laminae on plain HDDs and plays them
 live. One binary serves every role: the control plane, a storage node,
 a producer beside the cameras, a managed camera edge host, a relay for
 live viewing, a reader. The optional camera LAN renderer is review-only.
 Each role is an instance of the shale@ systemd unit.
CONTROL
install -m 0755 deploy/deb/postinst "$PKG/DEBIAN/postinst"
install -m 0755 deploy/deb/prerm "$PKG/DEBIAN/prerm"
printf '%s\n' /etc/shale/shale.yaml.example /etc/shale/shale-edge.yaml.example > "$PKG/DEBIAN/conffiles"

dpkg-deb --build --root-owner-group "$PKG" "$PKG.deb" >/dev/null
rm -rf "$PKG"
echo "$PKG.deb"
