#!/bin/sh
# What a version tag releases, as NAME=value lines for $GITHUB_ENV or
# $GITHUB_OUTPUT; refuses a tag that must not be released. Run in a checkout
# of the tag that has origin/main and every tag.
#
#   sh .github/scripts/release-version.sh v0.1.0
#
#   VERSION     the tag without its v: what the binary and the image tag say
#   PRERELEASE  true for vX.Y.Z-rc.1
#   LATEST      true for the highest version without a suffix, so a fix to an
#               older version does not take `latest` back
#   PREVIOUS    the tag the release notes start from: the version without a
#               suffix before this one, empty for the first
set -eu
tag=${1:?usage: release-version.sh vX.Y.Z[-suffix]}

# SemVer, less what a name here cannot carry: `+build` is not allowed in an
# image tag, and a second hyphen would split a Debian version elsewhere.
number='(0|[1-9][0-9]*)'
word='(0|[1-9][0-9]*|[0-9]*[A-Za-z][0-9A-Za-z]*)'
final="v$number\.$number\.$number"
if ! printf '%s\n' "$tag" | grep -Exq "$final(-$word(\.$word)*)?"; then
  echo "$tag: not vX.Y.Z or vX.Y.Z-rc.1" >&2
  exit 1
fi
commit=$(git rev-parse --verify "refs/tags/$tag^{commit}")
if ! git merge-base --is-ancestor "$commit" refs/remotes/origin/main; then
  echo "$tag is at $commit, which is not on main" >&2
  exit 1
fi

base=${tag%%-*}
finals=$(git tag -l 'v*' | grep -Ex "$final" || true)
prerelease=false
latest=false
if [ "$tag" != "$base" ]; then
  prerelease=true
elif [ "$(printf '%s\n' "$finals" | sort -V | tail -n 1)" = "$tag" ]; then
  latest=true
fi
previous=$(printf '%s\n' "$finals" "$base" | sed '/^$/d' | sort -Vu |
  awk -v base="$base" '$0 == base { print last } { last = $0 }')

echo "VERSION=${tag#v}"
echo "PRERELEASE=$prerelease"
echo "LATEST=$latest"
echo "PREVIOUS=$previous"
